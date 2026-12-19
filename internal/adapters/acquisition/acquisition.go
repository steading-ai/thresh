// Package acquisition publishes environments' acquisition tokens as SSM
// Parameter Store SecureString parameters, which the environment reads by
// name (docs/security.md, "Acquisition token"). It implements the
// provisioner's Credentials port.
package acquisition

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/domain/provision"
)

// Path is the hierarchy every environment's parameters are under, in
// every deployment of the account.
const Path = "/thresh/env"

// tokenSuffix ends the name of an environment's acquisition token.
const tokenSuffix = "/acquisition-token"

// Name returns the parameter that holds envID's acquisition token.
func Name(envID string) string { return Path + "/" + envID + tokenSuffix }

// envOf returns the environment whose acquisition token name is, or false
// for any other parameter under Path.
func envOf(name string) (string, bool) {
	id, ok := strings.CutPrefix(name, Path+"/")
	if !ok {
		return "", false
	}
	id, ok = strings.CutSuffix(id, tokenSuffix)
	if !ok || id == "" || strings.Contains(id, "/") {
		return "", false
	}
	return id, true
}

// throttled reports an error SSM returned for its rate, after the SDK's
// own retries.
func throttled(err error) bool {
	return retry.IsErrorThrottles(retry.DefaultThrottles).IsErrorThrottle(err) == aws.TrueTernary
}

// API is the part of the SSM client the publisher calls.
type API interface {
	PutParameter(ctx context.Context, in *ssm.PutParameterInput, opts ...func(*ssm.Options)) (*ssm.PutParameterOutput, error)
	DeleteParameter(ctx context.Context, in *ssm.DeleteParameterInput, opts ...func(*ssm.Options)) (*ssm.DeleteParameterOutput, error)
}

// Issuer mints acquisition tokens: creds.Service.
type Issuer interface {
	IssueAcquisition(ctx context.Context, envID, jobID string, expiry time.Time) (string, error)
}

// Publisher writes and deletes acquisition-token parameters.
type Publisher struct {
	SSM    API
	Tokens Issuer
	// TTL is how long a token is accepted for. docs/security.md bounds it
	// by the environment's acquire window, a deadline no code arms yet,
	// so the two are configured apart.
	TTL time.Duration
	// Log receives a record per parameter written or deleted. Records
	// name the environment and the parameter, never the token.
	Log *log.Logger
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

var _ provision.Credentials = (*Publisher)(nil)

func (p *Publisher) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func (p *Publisher) log() *log.Logger {
	if p.Log != nil {
		return p.Log
	}
	return log.Discard()
}

// Open returns a publisher using the AWS SDK's default configuration,
// which honours AWS_ENDPOINT_URL_SSM.
func Open(ctx context.Context, tokens Issuer, ttl time.Duration, l *log.Logger) (*Publisher, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquisition: AWS configuration: %w", err)
	}
	return &Publisher{SSM: ssm.NewFromConfig(cfg), Tokens: tokens, TTL: ttl, Log: l}, nil
}

// Bootstrap mints envID's acquisition token for jobID and writes it as a
// SecureString, encrypted with the account's aws/ssm key, replacing any
// token a launch retried after already wrote. It returns the parameter's
// name.
func (p *Publisher) Bootstrap(ctx context.Context, envID, jobID string) (string, error) {
	if p.TTL <= 0 {
		return "", errors.New("acquisition: TTL must be positive")
	}
	token, err := p.Tokens.IssueAcquisition(ctx, envID, jobID, p.now().Add(p.TTL))
	if err != nil {
		return "", err
	}
	name := Name(envID)
	_, err = p.SSM.PutParameter(ctx, &ssm.PutParameterInput{
		Name:      aws.String(name),
		Value:     aws.String(token),
		Type:      types.ParameterTypeSecureString,
		Tier:      types.ParameterTierStandard,
		Overwrite: aws.Bool(true),
	})
	if err != nil {
		return "", fmt.Errorf("acquisition: writing %s: %w", name, redact(err, token))
	}
	p.log().Info(ctx, "published an acquisition token", "env_id", envID, "job_id", jobID, "parameter", name)
	return name, nil
}

// redact returns err with every occurrence of token replaced, so an error
// that echoes the request never carries the token to a log. An error that
// doesn't hold the token is returned as it is.
func redact(err error, token string) error {
	msg := err.Error()
	if !strings.Contains(msg, token) {
		return err
	}
	return errors.New(strings.ReplaceAll(msg, token, "[REDACTED]"))
}

// Withdraw deletes envID's acquisition-token parameter. A parameter
// already gone counts as deleted. A delete SSM throttled fails wrapping
// provision.ErrThrottled, and leaves the parameter to the reconciler's
// provision.TokenSweep.
func (p *Publisher) Withdraw(ctx context.Context, envID string) error {
	name := Name(envID)
	_, err := p.SSM.DeleteParameter(ctx, &ssm.DeleteParameterInput{Name: aws.String(name)})
	var missing *types.ParameterNotFound
	if errors.As(err, &missing) {
		return nil
	}
	if throttled(err) {
		p.log().Warn(ctx, "left an acquisition token for the sweep, as SSM throttled its delete", "env_id", envID, "parameter", name, "error", err.Error())
		return fmt.Errorf("acquisition: deleting %s: %w", name, errors.Join(provision.ErrThrottled, err))
	}
	if err != nil {
		return fmt.Errorf("acquisition: deleting %s: %w", name, err)
	}
	p.log().Info(ctx, "withdrew an acquisition token", "env_id", envID, "parameter", name)
	return nil
}

// GetAPI is the part of the SSM client a Reader calls.
type GetAPI interface {
	GetParameter(ctx context.Context, in *ssm.GetParameterInput, opts ...func(*ssm.Options)) (*ssm.GetParameterOutput, error)
}

// Reader reads acquisition tokens by parameter name, as an environment
// does with its own role; the synthetic backend's load driver reads them
// so.
type Reader struct {
	SSM GetAPI
}

// OpenReader returns a reader using the AWS SDK's default configuration,
// which honours AWS_ENDPOINT_URL_SSM.
func OpenReader(ctx context.Context) (*Reader, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquisition: AWS configuration: %w", err)
	}
	return &Reader{SSM: ssm.NewFromConfig(cfg)}, nil
}

// Resolve returns the token the parameter named name holds, decrypted.
func (r *Reader) Resolve(ctx context.Context, name string) (string, error) {
	out, err := r.SSM.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String(name), WithDecryption: aws.Bool(true)})
	if err != nil {
		return "", fmt.Errorf("acquisition: reading %s: %w", name, err)
	}
	if out.Parameter == nil || aws.ToString(out.Parameter.Value) == "" {
		return "", fmt.Errorf("acquisition: %s holds no token", name)
	}
	return aws.ToString(out.Parameter.Value), nil
}

// SweepAPI is the part of the SSM client a Sweeper calls.
type SweepAPI interface {
	GetParametersByPath(ctx context.Context, in *ssm.GetParametersByPathInput, opts ...func(*ssm.Options)) (*ssm.GetParametersByPathOutput, error)
	DeleteParameters(ctx context.Context, in *ssm.DeleteParametersInput, opts ...func(*ssm.Options)) (*ssm.DeleteParametersOutput, error)
}

// DeleteEvery is how long a Sweeper waits between DeleteParameters calls
// by default: two a second, under the 3 a second SSM allows the account
// and Region for DeleteParameter and DeleteParameters together
// (https://docs.aws.amazon.com/general/latest/gr/ssm.html), which the
// reactor's own withdrawals share.
const DeleteEvery = 500 * time.Millisecond

// Sweeper lists the acquisition tokens under Path and deletes them in
// batches, at most one DeleteParameters call each Every. It implements
// provision.Published. The limit holds per Sweeper, so per process:
// concurrent timers invocations, such as a scheduled pass and the final
// one, or a pass and the reactor's withdrawals, can together exceed SSM's
// rate, and the calls SSM throttles then wait out Backoff.
type Sweeper struct {
	SSM SweepAPI
	// Every is the least time between DeleteParameters calls; DeleteEvery
	// when zero.
	Every time.Duration
	// Backoff is the first wait after a throttled DeleteParameters call,
	// doubled at each throttle after; a second when zero.
	Backoff time.Duration
	Log     *log.Logger
	// Now is the clock; time.Now when nil.
	Now func() time.Time

	mu   sync.Mutex
	next time.Time
}

var _ provision.Published = (*Sweeper)(nil)

// OpenSweeper returns a sweeper using the AWS SDK's default
// configuration, which honours AWS_ENDPOINT_URL_SSM.
func OpenSweeper(ctx context.Context, l *log.Logger) (*Sweeper, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquisition: AWS configuration: %w", err)
	}
	return &Sweeper{SSM: ssm.NewFromConfig(cfg), Log: l}, nil
}

func (s *Sweeper) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Sweeper) log() *log.Logger {
	if s.Log != nil {
		return s.Log
	}
	return log.Discard()
}

// Page implements provision.Published, with one GetParametersByPath call
// that reads names only, never a token's value. It skips any parameter
// under Path that isn't an acquisition token.
func (s *Sweeper) Page(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	in := &ssm.GetParametersByPathInput{
		Path: aws.String(Path), Recursive: aws.Bool(true), WithDecryption: aws.Bool(false),
		MaxResults: aws.Int32(int32(min(max(limit, 1), provision.WithdrawBatch))),
	}
	if cursor != "" {
		in.NextToken = aws.String(cursor)
	}
	out, err := s.SSM.GetParametersByPath(ctx, in)
	var stale *types.InvalidNextToken
	if errors.As(err, &stale) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", fmt.Errorf("acquisition: listing %s: %w", Path, err)
	}
	var ids []string
	for _, p := range out.Parameters {
		if id, ok := envOf(aws.ToString(p.Name)); ok {
			ids = append(ids, id)
		}
	}
	return ids, aws.ToString(out.NextToken), nil
}

// Delete implements provision.Published with one DeleteParameters call,
// made no sooner than Every after the last. A throttled call is retried,
// after a wait that doubles each time, until it succeeds or ctx ends.
func (s *Sweeper) Delete(ctx context.Context, envIDs []string) error {
	if len(envIDs) == 0 {
		return nil
	}
	if len(envIDs) > provision.WithdrawBatch {
		return fmt.Errorf("acquisition: %d tokens to delete, more than one call's %d", len(envIDs), provision.WithdrawBatch)
	}
	names := make([]string, len(envIDs))
	for i, id := range envIDs {
		names[i] = Name(id)
	}
	backoff := s.Backoff
	if backoff <= 0 {
		backoff = time.Second
	}
	for {
		if err := s.wait(ctx); err != nil {
			return err
		}
		out, err := s.SSM.DeleteParameters(ctx, &ssm.DeleteParametersInput{Names: names})
		if throttled(err) {
			s.log().Warn(ctx, "SSM throttled deleting acquisition tokens", "parameters", len(names), "retry_in", backoff.String())
			if err := sleep(ctx, backoff); err != nil {
				return err
			}
			backoff *= 2
			continue
		}
		if err != nil {
			return fmt.Errorf("acquisition: deleting %d acquisition tokens: %w", len(names), err)
		}
		s.log().Info(ctx, "swept the acquisition tokens of ended environments", "deleted", out.DeletedParameters, "already_gone", out.InvalidParameters)
		return nil
	}
}

// wait returns once Every has passed since the last call it let through,
// or with ctx's error if ctx ends first.
func (s *Sweeper) wait(ctx context.Context) error {
	every := s.Every
	if every <= 0 {
		every = DeleteEvery
	}
	s.mu.Lock()
	now := s.now()
	at := s.next
	if at.Before(now) {
		at = now
	}
	s.next = at.Add(every)
	s.mu.Unlock()
	return sleep(ctx, at.Sub(now))
}

// sleep waits for d, or returns ctx's error if ctx ends first.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
