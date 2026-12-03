package timers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// SQS is the part of the SQS client the shim sends with.
type SQS interface {
	GetQueueUrl(ctx context.Context, in *sqs.GetQueueUrlInput, opts ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error)
	SendMessage(ctx context.Context, in *sqs.SendMessageInput, opts ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
}

// Shim holds the schedules and fires them.
type Shim struct {
	cfg  Config
	sqs  SQS
	log  *slog.Logger
	wake chan struct{}

	mu        sync.Mutex
	schedules map[string]*Schedule
	// retry holds when a schedule whose send failed is next tried.
	retry map[string]time.Time
}

// New returns a shim, with the schedules cfg.StateFile holds when it
// names one.
func New(cfg Config, client SQS, log *slog.Logger) (*Shim, error) {
	s := &Shim{
		cfg: cfg, sqs: client, log: log, wake: make(chan struct{}, 1),
		schedules: map[string]*Schedule{}, retry: map[string]time.Time{},
	}
	if cfg.StateFile == "" {
		return s, nil
	}
	data, err := os.ReadFile(cfg.StateFile)
	if errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	var list []*Schedule
	if err := json.Unmarshal(data, &list); err != nil {
		return nil, fmt.Errorf("timers: read %s: %w", cfg.StateFile, err)
	}
	for _, sc := range list {
		s.schedules[sc.Name] = sc
	}
	log.Info("loaded schedules", "count", len(list), "file", cfg.StateFile)
	return s, nil
}

// change applies f to the schedules under the lock, saves them when f
// succeeds, and wakes the firing loop.
func (s *Shim) change(f func(map[string]*Schedule) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := f(s.schedules); err != nil {
		return err
	}
	if err := s.save(); err != nil {
		return err
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
	return nil
}

// save writes the schedules to the state file, through a rename so a
// crash leaves the old file or the new one. The caller holds the lock.
func (s *Shim) save() error {
	if s.cfg.StateFile == "" {
		return nil
	}
	list := make([]*Schedule, 0, len(s.schedules))
	for _, sc := range s.schedules {
		list = append(list, sc)
	}
	data, err := json.Marshal(list)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.cfg.StateFile), ".schedules-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), s.cfg.StateFile)
}

// Run fires schedules as they come due until ctx ends.
func (s *Shim) Run(ctx context.Context) error {
	for {
		name, at, ok := s.next()
		var timer <-chan time.Time
		var t *time.Timer
		if ok {
			t = time.NewTimer(time.Until(at))
			timer = t.C
		}
		select {
		case <-ctx.Done():
			return nil
		case <-s.wake:
		case <-timer:
			s.fire(ctx, name)
		}
		if t != nil {
			t.Stop()
		}
	}
}

// next returns the enabled schedule that fires first and when, with the
// firing delay added, or false when none is waiting.
func (s *Shim) next() (string, time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var name string
	var first time.Time
	for n, sc := range s.schedules {
		if sc.State != "ENABLED" || sc.Fired {
			continue
		}
		at := sc.Due.Add(s.cfg.FiringDelay)
		if r, ok := s.retry[n]; ok {
			at = r
		}
		if name == "" || at.Before(first) {
			name, first = n, at
		}
	}
	return name, first, name != ""
}

// fire sends a due schedule's input to its queue, then deletes the
// schedule or marks it fired. A send that fails is tried again later.
func (s *Shim) fire(ctx context.Context, name string) {
	s.mu.Lock()
	sc, ok := s.schedules[name]
	var snapshot Schedule
	if ok {
		snapshot = *sc
	}
	s.mu.Unlock()
	if !ok {
		return
	}
	if err := s.send(ctx, &snapshot); err != nil {
		s.mu.Lock()
		s.retry[name] = time.Now().Add(s.cfg.RetryInterval)
		s.mu.Unlock()
		s.log.Warn("send failed; retrying", "schedule", name, "in", s.cfg.RetryInterval, "error", err)
		return
	}
	err := s.change(func(m map[string]*Schedule) error {
		delete(s.retry, name)
		cur, ok := m[name]
		// An update while the send was in flight made a new schedule,
		// which keeps its own due time.
		if !ok || cur.LastModificationDate != snapshot.LastModificationDate {
			return nil
		}
		if cur.ActionAfterCompletion == "DELETE" {
			delete(m, name)
		} else {
			cur.Fired = true
		}
		return nil
	})
	if err != nil {
		s.log.Error("save after firing", "schedule", name, "error", err)
	}
	s.log.Info("fired", "schedule", name, "target", snapshot.Target.Arn, "late", time.Since(snapshot.Due).Round(time.Millisecond))
}

func (s *Shim) send(ctx context.Context, sc *Schedule) error {
	q, account, err := queue(sc.Target.Arn)
	if err != nil {
		return err
	}
	u, err := s.sqs.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &q, QueueOwnerAWSAccountId: &account})
	if err != nil {
		return err
	}
	in := &sqs.SendMessageInput{QueueUrl: u.QueueUrl, MessageBody: aws.String(sc.Target.Input)}
	if p := sc.Target.SqsParameters; p != nil && p.MessageGroupId != "" {
		in.MessageGroupId = aws.String(p.MessageGroupId)
	}
	_, err = s.sqs.SendMessage(ctx, in)
	return err
}
