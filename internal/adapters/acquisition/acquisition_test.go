package acquisition_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"path/filepath"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/ssm/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/adapters/acquisition"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// records keeps credential records in memory, as the store does.
type records struct {
	mu sync.Mutex
	m  map[string]creds.Record
}

func (r *records) Create(_ context.Context, rec creds.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.m[rec.Hash] = rec
	return nil
}

func (r *records) Get(_ context.Context, hash string) (creds.Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.m[hash]
	if !ok {
		return creds.Record{}, creds.ErrTokenUnknown
	}
	return rec, nil
}

func (r *records) Revoke(_ context.Context, hash string, why creds.Revocation, at time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.m[hash]
	if !ok {
		return creds.ErrTokenUnknown
	}
	if rec.Revocation != "" {
		return creds.ErrTokenRevoked
	}
	rec.Revocation, rec.RevokedAt = why, at
	r.m[hash] = rec
	return nil
}

func (r *records) ByEnvironment(_ context.Context, envID string, kind creds.Kind) ([]creds.Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []creds.Record
	for _, rec := range r.m {
		if rec.EnvID == envID && rec.Kind == kind {
			out = append(out, rec)
		}
	}
	return out, nil
}

func (r *records) LiveAgent(context.Context, string) (string, error) { return "", nil }

func (r *records) ReplaceAgent(context.Context, creds.Record, string, time.Time) error { return nil }

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

var _ = Describe("acquisition tokens published through SSM", Ordered, Label(testsupport.Integration, testsupport.Req(27), testsupport.Op("agent.register")), func() {
	var client *ssm.Client

	BeforeAll(func(ctx SpecContext) {
		endpoints := stack.Use(ctx)
		cfg := aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}
		client = ssm.NewFromConfig(cfg, func(o *ssm.Options) { o.BaseEndpoint = aws.String(endpoints.SSM) })
	})

	// fixture is a credential service, the publisher, and the
	// publisher's log.
	type fixture struct {
		svc *creds.Service
		pub *acquisition.Publisher
		log *bytes.Buffer
	}

	newFixture := func(context.Context) fixture {
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc := &creds.Service{Records: &records{m: map[string]creds.Record{}}, Keys: local, SigningKey: local.ID()}
		var buf bytes.Buffer
		pub := &acquisition.Publisher{
			SSM: client, Tokens: svc, TTL: 10 * time.Minute,
			Log: log.Open(log.Options{Format: log.JSON, Writer: &buf}),
		}
		return fixture{svc: svc, pub: pub, log: &buf}
	}

	// read returns the parameter, decrypted.
	read := func(ctx context.Context, name string) (*types.Parameter, error) {
		out, err := client.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String(name), WithDecryption: aws.Bool(true)})
		if err != nil {
			return nil, err
		}
		return out.Parameter, nil
	}

	gone := func(ctx context.Context, name string) {
		GinkgoHelper()
		_, err := read(ctx, name)
		var missing *types.ParameterNotFound
		Expect(errors.As(err, &missing)).To(BeTrue(), "the parameter still exists: %v", err)
	}

	It("writes a SecureString holding a token the credential service accepts for the environment and job", func(ctx SpecContext) {
		f := newFixture(ctx)
		env, job := newID(), newID()
		name, err := f.pub.Bootstrap(ctx, env, job)
		Expect(err).NotTo(HaveOccurred())
		Expect(name).To(Equal("/thresh/env/" + env + "/acquisition-token"))
		DeferCleanup(func(ctx context.Context) { Expect(f.pub.Withdraw(ctx, env)).To(Succeed()) })

		p, err := read(ctx, name)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Type).To(Equal(types.ParameterTypeSecureString))
		claims, err := f.svc.VerifyAcquisition(ctx, aws.ToString(p.Value))
		Expect(err).NotTo(HaveOccurred())
		Expect(claims.Env).To(Equal(env))
		Expect(claims.Job).To(Equal(job))

		Expect(f.log.String()).To(ContainSubstring(env))
		Expect(f.log.String()).NotTo(ContainSubstring(aws.ToString(p.Value)), "the token appears in the log (R27)")
	})

	It("reads back the token it published, as the synthetic load driver does, and fails for one gone", Label(testsupport.Req(36)), func(ctx SpecContext) {
		f := newFixture(ctx)
		env, job := newID(), newID()
		name, err := f.pub.Bootstrap(ctx, env, job)
		Expect(err).NotTo(HaveOccurred())
		r := &acquisition.Reader{SSM: client}
		token, err := r.Resolve(ctx, name)
		Expect(err).NotTo(HaveOccurred())
		claims, err := f.svc.VerifyAcquisition(ctx, token)
		Expect(err).NotTo(HaveOccurred())
		Expect(claims.Env).To(Equal(env))
		Expect(f.pub.Withdraw(ctx, env)).To(Succeed())
		_, err = r.Resolve(ctx, name)
		Expect(err).To(MatchError(ContainSubstring(name)))
		Expect(err.Error()).NotTo(ContainSubstring(token))
	})

	It("replaces the token a retried launch published before", func(ctx SpecContext) {
		f := newFixture(ctx)
		env, job := newID(), newID()
		_, err := f.pub.Bootstrap(ctx, env, job)
		Expect(err).NotTo(HaveOccurred())
		name, err := f.pub.Bootstrap(ctx, env, job)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) { Expect(f.pub.Withdraw(ctx, env)).To(Succeed()) })
		p, err := read(ctx, name)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.Version).To(Equal(int64(2)))
		claims, err := f.svc.VerifyAcquisition(ctx, aws.ToString(p.Value))
		Expect(err).NotTo(HaveOccurred())
		Expect(claims.Env).To(Equal(env))
	})

	It("deletes the parameter once the agent registers, and again without error once the environment is gone", func(ctx SpecContext) {
		f := newFixture(ctx)
		p := &provision.Provisioner{Credentials: f.pub, Tokens: f.svc}
		env, job := newID(), newID()
		name, err := f.pub.Bootstrap(ctx, env, job)
		Expect(err).NotTo(HaveOccurred())

		Expect(p.Registered(ctx, env)).To(Succeed())
		gone(ctx, name)
		Expect(p.Registered(ctx, env)).To(Succeed(), "a redelivered registration")
		Expect(p.Gone(ctx, provision.Env{ID: env, Registered: true})).To(Succeed())
		Expect(p.Gone(ctx, provision.Env{ID: env, Registered: true})).To(Succeed(), "a redelivered end")
		gone(ctx, name)
	})

	It("deletes the parameter of an environment gone before its agent registered, and revokes its token", func(ctx SpecContext) {
		f := newFixture(ctx)
		p := &provision.Provisioner{Credentials: f.pub, Tokens: f.svc}
		env, job := newID(), newID()
		name, err := f.pub.Bootstrap(ctx, env, job)
		Expect(err).NotTo(HaveOccurred())
		param, err := read(ctx, name)
		Expect(err).NotTo(HaveOccurred())

		Expect(p.Gone(ctx, provision.Env{ID: env})).To(Succeed())
		gone(ctx, name)
		_, err = f.svc.VerifyAcquisition(ctx, aws.ToString(param.Value))
		Expect(err).To(HaveOccurred(), "the token of a gone environment is refused")
		Expect(f.log.String()).NotTo(ContainSubstring(aws.ToString(param.Value)))
	})
})

// echoing is an SSM client whose PutParameter fails with an error quoting
// the request, value included, as a validation error might.
type echoing struct{}

func (echoing) PutParameter(_ context.Context, in *ssm.PutParameterInput, _ ...func(*ssm.Options)) (*ssm.PutParameterOutput, error) {
	return nil, errors.New("ValidationException: bad request: Value=" + aws.ToString(in.Value))
}

func (echoing) DeleteParameter(context.Context, *ssm.DeleteParameterInput, ...func(*ssm.Options)) (*ssm.DeleteParameterOutput, error) {
	return nil, errors.New("unreachable")
}

// issuer mints a fixed token.
type issuer string

func (i issuer) IssueAcquisition(context.Context, string, string, time.Time) (string, error) {
	return string(i), nil
}

var _ = Describe("a failed publication", Label(testsupport.Unit, testsupport.Req(27), testsupport.Op("agent.register")), func() {
	It("keeps the token out of the error it returns, even when SSM's error quotes it", func(ctx SpecContext) {
		const token = "bkjat_secret.token.value"
		var buf bytes.Buffer
		pub := &acquisition.Publisher{SSM: echoing{}, Tokens: issuer(token), TTL: time.Minute, Log: log.Open(log.Options{Format: log.JSON, Writer: &buf})}
		_, err := pub.Bootstrap(ctx, "e1", "j1")
		Expect(err).To(MatchError(ContainSubstring("ValidationException")))
		Expect(err.Error()).NotTo(ContainSubstring(token))
		Expect(err.Error()).To(ContainSubstring("[REDACTED]"))
		Expect(buf.String()).NotTo(ContainSubstring(token))
	})
})
