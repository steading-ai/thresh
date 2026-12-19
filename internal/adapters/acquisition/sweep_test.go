package acquisition_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/smithy-go"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/acquisition"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// throttling is the error SSM answers past its rate.
var throttling = &smithy.GenericAPIError{Code: "ThrottlingException", Message: "Rate exceeded"}

// limited is an SSM client whose deletes are throttled the first
// throttles times, recording when each call came.
type limited struct {
	mu        sync.Mutex
	throttles int
	calls     []time.Time
	names     [][]string
}

func (l *limited) PutParameter(context.Context, *ssm.PutParameterInput, ...func(*ssm.Options)) (*ssm.PutParameterOutput, error) {
	return &ssm.PutParameterOutput{}, nil
}

func (l *limited) DeleteParameter(context.Context, *ssm.DeleteParameterInput, ...func(*ssm.Options)) (*ssm.DeleteParameterOutput, error) {
	return nil, throttling
}

func (l *limited) GetParametersByPath(context.Context, *ssm.GetParametersByPathInput, ...func(*ssm.Options)) (*ssm.GetParametersByPathOutput, error) {
	return &ssm.GetParametersByPathOutput{}, nil
}

func (l *limited) DeleteParameters(_ context.Context, in *ssm.DeleteParametersInput, _ ...func(*ssm.Options)) (*ssm.DeleteParametersOutput, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, time.Now())
	if l.throttles > 0 {
		l.throttles--
		return nil, throttling
	}
	l.names = append(l.names, in.Names)
	return &ssm.DeleteParametersOutput{DeletedParameters: in.Names}, nil
}

var _ = Describe("a throttled withdrawal", Label(testsupport.Unit, testsupport.Req(27)), func() {
	It("fails wrapping provision.ErrThrottled, so the record isn't failed and the sweep deletes the parameter", func(ctx SpecContext) {
		pub := &acquisition.Publisher{SSM: &limited{}}
		err := pub.Withdraw(ctx, "e1")
		Expect(err).To(MatchError(provision.ErrThrottled))
		Expect(err).To(MatchError(ContainSubstring("ThrottlingException")))

		p := &provision.Provisioner{Credentials: pub, Tokens: revoker{}}
		Expect(p.Gone(ctx, provision.Env{ID: "e1"})).To(Succeed())
		Expect(p.Registered(ctx, "e1")).To(Succeed())
	})
})

// revoker revokes nothing.
type revoker struct{}

func (revoker) RevokeJobToken(context.Context, string, string) error { return nil }
func (revoker) RevokeAgentToken(context.Context, string) error       { return nil }

var _ = Describe("the sweeper's deletes", Label(testsupport.Unit, testsupport.Req(27)), func() {
	It("make at most one DeleteParameters call each Every", func(ctx SpecContext) {
		api := &limited{}
		s := &acquisition.Sweeper{SSM: api, Every: 50 * time.Millisecond}
		for i := range 4 {
			Expect(s.Delete(ctx, []string{fmt.Sprintf("e%d", i)})).To(Succeed())
		}
		Expect(api.calls).To(HaveLen(4))
		for i := 1; i < len(api.calls); i++ {
			Expect(api.calls[i].Sub(api.calls[i-1])).To(BeNumerically(">=", 45*time.Millisecond))
		}
		Expect(api.names[0]).To(Equal([]string{acquisition.Name("e0")}))
	})

	It("retries a throttled call after a growing wait, until it succeeds", func(ctx SpecContext) {
		api := &limited{throttles: 2}
		s := &acquisition.Sweeper{SSM: api, Every: time.Millisecond, Backoff: 20 * time.Millisecond}
		Expect(s.Delete(ctx, []string{"e1", "e2"})).To(Succeed())
		Expect(api.calls).To(HaveLen(3))
		Expect(api.calls[1].Sub(api.calls[0])).To(BeNumerically(">=", 20*time.Millisecond))
		Expect(api.calls[2].Sub(api.calls[1])).To(BeNumerically(">=", 40*time.Millisecond))
		Expect(api.names).To(Equal([][]string{{acquisition.Name("e1"), acquisition.Name("e2")}}))
	})

	It("stops retrying when its context ends", func(ctx SpecContext) {
		api := &limited{throttles: 1000}
		s := &acquisition.Sweeper{SSM: api, Every: time.Millisecond, Backoff: 10 * time.Millisecond}
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		Expect(s.Delete(short, []string{"e1"})).To(MatchError(context.DeadlineExceeded))
		Expect(len(api.calls)).To(BeNumerically("<", 10))
	})

	It("refuses more tokens than one call deletes", func(ctx SpecContext) {
		s := &acquisition.Sweeper{SSM: &limited{}}
		Expect(s.Delete(ctx, make([]string, provision.WithdrawBatch+1))).To(MatchError(ContainSubstring("more than one call's")))
	})
})

// envs is the part of the table TokenSweep reads: the environments it
// holds, by ID.
type envs struct {
	provision.Store
	byID map[string]state.EnvState
}

func (e envs) Env(_ context.Context, id string) (provision.Env, error) {
	st, ok := e.byID[id]
	if !ok {
		return provision.Env{}, fmt.Errorf("env %s: %w", id, provision.ErrNotFound)
	}
	return provision.Env{ID: id, State: st}, nil
}

var _ = Describe("sweeping acquisition tokens left in SSM", Ordered, Label(testsupport.Integration, testsupport.Req(27), testsupport.Req(23)), func() {
	var client *ssm.Client

	BeforeAll(func(ctx SpecContext) {
		endpoints := stack.Use(ctx)
		cfg := aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}
		client = ssm.NewFromConfig(cfg, func(o *ssm.Options) { o.BaseEndpoint = aws.String(endpoints.SSM) })
	})

	put := func(ctx context.Context, envID string) {
		GinkgoHelper()
		_, err := client.PutParameter(ctx, &ssm.PutParameterInput{
			Name: aws.String(acquisition.Name(envID)), Value: aws.String("token-" + envID),
			Type: types.ParameterTypeSecureString, Overwrite: aws.Bool(true),
		})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) {
			_, _ = client.DeleteParameter(ctx, &ssm.DeleteParameterInput{Name: aws.String(acquisition.Name(envID))})
		})
	}

	exists := func(ctx context.Context, envID string) bool {
		GinkgoHelper()
		_, err := client.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String(acquisition.Name(envID))})
		var missing *types.ParameterNotFound
		if errors.As(err, &missing) {
			return false
		}
		Expect(err).NotTo(HaveOccurred())
		return true
	}

	It("deletes the leftover tokens of ended environments, and keeps live environments' and those its table doesn't hold", func(ctx SpecContext) {
		table := envs{byID: map[string]state.EnvState{}}
		var ended, live []string
		// More than a page of each, so the sweep pages and deletes in
		// batches.
		for range 12 {
			id := newID()
			put(ctx, id)
			table.byID[id] = state.EnvTerminated
			ended = append(ended, id)
		}
		for _, st := range []state.EnvState{state.EnvBooting, state.EnvBound, state.EnvDraining} {
			id := newID()
			put(ctx, id)
			table.byID[id] = st
			live = append(live, id)
		}
		unknown := newID()
		put(ctx, unknown)

		ts := provision.TokenSweep{Store: table, Published: &acquisition.Sweeper{SSM: client, Every: 10 * time.Millisecond}}
		cursor := ""
		for {
			next, _, err := ts.Sweep(ctx, cursor, 100)
			Expect(err).NotTo(HaveOccurred())
			if next == "" {
				break
			}
			cursor = next
		}

		for _, id := range ended {
			Expect(exists(ctx, id)).To(BeFalse(), "the token of ended environment %s is left", id)
		}
		for _, id := range live {
			Expect(exists(ctx, id)).To(BeTrue(), "the token of live environment %s is gone", id)
		}
		Expect(exists(ctx, unknown)).To(BeTrue(), "a token of an environment the table doesn't hold may be another deployment's")
	})
})
