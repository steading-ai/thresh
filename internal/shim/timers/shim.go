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

	mu sync.Mutex
	// schedules holds the schedules by their key, group and name.
	schedules map[string]*Schedule
	// retry holds when a schedule whose send failed is next tried, and
	// after how many failures, by its key.
	retry map[string]retry
}

type retry struct {
	at       time.Time
	failures int
}

// sendTimeout bounds one send, so a queue that stalls delays the other
// schedules by at most this long.
const sendTimeout = 10 * time.Second

// maxRetryInterval caps the backoff between tries of a failing send.
const maxRetryInterval = 30 * time.Second

// New returns a shim, with the schedules cfg.StateFile holds when it
// names one.
func New(cfg Config, client SQS, log *slog.Logger) (*Shim, error) {
	s := &Shim{
		cfg: cfg, sqs: client, log: log, wake: make(chan struct{}, 1),
		schedules: map[string]*Schedule{}, retry: map[string]retry{},
	}
	if cfg.StateFile == "" {
		return s, nil
	}
	// A temporary file a killed save left behind.
	stale, _ := filepath.Glob(filepath.Join(filepath.Dir(cfg.StateFile), ".schedules-*"))
	for _, f := range stale {
		_ = os.Remove(f)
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
		s.schedules[sc.key()] = sc
	}
	log.Info("loaded schedules", "count", len(list), "file", cfg.StateFile)
	return s, nil
}

// change applies f to the schedules under the lock, saves them when f
// succeeds, and wakes the firing loop. When f or the save fails it puts
// the schedules back as they were, so memory never holds what the file
// doesn't.
func (s *Shim) change(f func(map[string]*Schedule) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev := make(map[string]*Schedule, len(s.schedules))
	for n, sc := range s.schedules {
		c := *sc
		prev[n] = &c
	}
	if err := f(s.schedules); err != nil {
		s.schedules = prev
		return err
	}
	if err := s.save(); err != nil {
		s.schedules = prev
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
	if err := os.Rename(tmp.Name(), s.cfg.StateFile); err != nil {
		return err
	}
	// The rename is durable only once its directory is.
	dir, err := os.Open(filepath.Dir(s.cfg.StateFile))
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return dir.Sync()
}

// Run fires schedules as they come due until ctx ends.
func (s *Shim) Run(ctx context.Context) error {
	for {
		k, at, ok := s.next()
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
			s.fire(ctx, k)
		}
		if t != nil {
			t.Stop()
		}
	}
}

// next returns the key of the enabled schedule that fires first and
// when, with the firing delay added, or false when none is waiting.
func (s *Shim) next() (string, time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var k string
	var first time.Time
	for n, sc := range s.schedules {
		if sc.State != "ENABLED" || sc.Fired {
			continue
		}
		at := s.when(n, sc)
		if k == "" || at.Before(first) {
			k, first = n, at
		}
	}
	return k, first, k != ""
}

// when returns when the schedule with key k fires: its due time plus the
// firing delay, or the time of its next retry. The caller holds the lock.
func (s *Shim) when(k string, sc *Schedule) time.Time {
	if r, ok := s.retry[k]; ok {
		return r.at
	}
	return sc.Due.Add(s.cfg.FiringDelay)
}

// fire sends a due schedule's input to its queue, then moves a rate()
// schedule to its next time, and deletes any other schedule or marks it
// fired. A send that fails is tried again later,
// backing off up to maxRetryInterval. A schedule changed since Run chose
// it so that it isn't due is left for the next pass.
func (s *Shim) fire(ctx context.Context, k string) {
	s.mu.Lock()
	sc, ok := s.schedules[k]
	if !ok || sc.State != "ENABLED" || sc.Fired || time.Now().Before(s.when(k, sc)) {
		s.mu.Unlock()
		return
	}
	snapshot := *sc
	s.mu.Unlock()

	sendCtx, cancel := context.WithTimeout(ctx, sendTimeout)
	err := s.send(sendCtx, &snapshot)
	cancel()
	if err != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		// A schedule updated or deleted during the send isn't this one.
		cur, ok := s.schedules[k]
		if !ok || cur.LastModificationDate != snapshot.LastModificationDate {
			return
		}
		r := s.retry[k]
		r.failures++
		wait := min(s.cfg.RetryInterval<<min(r.failures-1, 16), maxRetryInterval)
		r.at = time.Now().Add(wait)
		s.retry[k] = r
		s.log.Warn("send failed; retrying", "schedule", k, "failures", r.failures, "in", wait, "error", err)
		return
	}
	err = s.change(func(m map[string]*Schedule) error {
		delete(s.retry, k)
		cur, ok := m[k]
		// An update while the send was in flight made a new schedule,
		// which keeps its own due time.
		if !ok || cur.LastModificationDate != snapshot.LastModificationDate {
			return nil
		}
		switch {
		case cur.Cron:
			// As for rate(), a firing missed while the shim was down isn't
			// caught up.
			from := time.Now()
			if cur.Due.After(from) {
				from = cur.Due
			}
			next, _, err := cronNext(cur.ScheduleExpression, cur.ScheduleExpressionTimezone, from)
			if err != nil {
				return err
			}
			cur.Due = next
		case cur.Every > 0:
			// Scheduler doesn't catch up on intervals missed while the
			// shim was down: the next firing is an interval from now.
			cur.Due = cur.Due.Add(cur.Every)
			if now := time.Now(); cur.Due.Before(now) {
				cur.Due = now.Add(cur.Every)
			}
		case cur.ActionAfterCompletion == "DELETE":
			delete(m, k)
		default:
			cur.Fired = true
		}
		return nil
	})
	if err != nil {
		// The schedule is still due, as the state file has it; back off
		// before sending it again rather than resending at once.
		s.mu.Lock()
		s.retry[k] = retry{failures: 1, at: time.Now().Add(s.cfg.RetryInterval)}
		s.mu.Unlock()
		s.log.Error("save after firing", "schedule", k, "error", err)
	}
	s.log.Info("fired", "schedule", k, "target", snapshot.Target.Arn, "late", time.Since(snapshot.Due).Round(time.Millisecond))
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
