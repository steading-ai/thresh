package items_test

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Credential records in the table", Ordered, Label(testsupport.Integration, testsupport.Req(24)), func() {
	var (
		db    *dynamodb.Client
		name  string
		svc   *creds.Service
		table *store.Table
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db = dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-creds")
		name = def.Name
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
			Expect(err).NotTo(HaveOccurred())
		})
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		table = store.New(db, name)
		svc = &creds.Service{Records: items.Credentials{Table: table}, Keys: local, SigningKey: local.ID()}
	})

	It("verifies, spends and revokes tokens through conditional writes", func(ctx SpecContext) {
		env := testkit.RunName("env")
		acquisition, err := svc.IssueAcquisition(ctx, env, "job-1", time.Now().Add(time.Hour))
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.VerifyAcquisition(ctx, acquisition)
		Expect(err).NotTo(HaveOccurred())
		Expect(svc.SpendAcquisition(ctx, acquisition)).To(Succeed())
		_, err = svc.VerifyAcquisition(ctx, acquisition)
		Expect(err).To(MatchError(creds.ErrTokenUsed))

		agent, err := svc.IssueAgent(ctx, env)
		Expect(err).NotTo(HaveOccurred())
		job, err := svc.IssueJob(ctx, env, "job-1")
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.VerifyJob(ctx, job, "job-1", creds.UseAny)
		Expect(err).NotTo(HaveOccurred())

		Expect(svc.RevokeJobToken(ctx, env, "job-1")).To(Succeed())
		_, err = svc.VerifyJob(ctx, job, "job-1", creds.UseAny)
		Expect(err).To(MatchError(creds.ErrTokenRevoked))
		_, err = svc.VerifyJob(ctx, job, "job-1", creds.UseFinish)
		Expect(err).NotTo(HaveOccurred())

		Expect(svc.RevokeAgentToken(ctx, env)).To(Succeed())
		_, err = svc.VerifyAgent(ctx, agent)
		Expect(err).To(MatchError(creds.ErrTokenRevoked))
		_, err = svc.VerifyJob(ctx, job, "job-1", creds.UseFinish)
		Expect(err).To(MatchError(creds.ErrTokenRevoked))
		By("a spent acquisition token stays spent, not terminated")
		_, err = svc.VerifyAcquisition(ctx, acquisition)
		Expect(err).To(MatchError(creds.ErrTokenUsed))

		_, err = svc.VerifyAgent(ctx, "bkaa_"+strings.Repeat("B", 43))
		Expect(err).To(MatchError(creds.ErrTokenUnknown))
		Expect(items.Credentials{Table: table}.Revoke(ctx, "nothing", creds.Terminated, time.Now())).To(MatchError(creds.ErrTokenUnknown))
	})

	It("lets one of concurrent spends win, and leaves one live agent token after concurrent registrations", func(ctx SpecContext) {
		env := testkit.RunName("env")
		acquisition, err := svc.IssueAcquisition(ctx, env, "job-1", time.Now().Add(time.Hour))
		Expect(err).NotTo(HaveOccurred())
		const n = 6
		spends := make([]error, n)
		agents := make([]string, n)
		registrations := make([]error, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() { spends[i] = svc.SpendAcquisition(ctx, acquisition) })
			wg.Go(func() { agents[i], registrations[i] = svc.IssueAgent(ctx, env) })
		}
		wg.Wait()
		Expect(slices.DeleteFunc(slices.Clone(spends), func(e error) bool { return e != nil })).To(HaveLen(1))
		Expect(spends).To(HaveEach(Or(BeNil(), MatchError(creds.ErrTokenUsed))))

		live := 0
		for i, t := range agents {
			if registrations[i] != nil {
				Expect(registrations[i]).To(MatchError(creds.ErrConflict))
				continue
			}
			if _, err := svc.VerifyAgent(ctx, t); err == nil {
				live++
			}
		}
		Expect(live).To(Equal(1))
	})

	It("stores no token anywhere in the table, only hashes", Label(testsupport.Req(27)), func(ctx SpecContext) {
		env := testkit.RunName("env")
		var tokens []string
		for _, issue := range []func() (string, error){
			func() (string, error) { return svc.IssueAcquisition(ctx, env, "job-2", time.Now().Add(time.Hour)) },
			func() (string, error) { return svc.IssueAgent(ctx, env) },
			func() (string, error) { return svc.IssueJob(ctx, env, "job-2") },
		} {
			t, err := issue()
			Expect(err).NotTo(HaveOccurred())
			tokens = append(tokens, t)
		}
		Expect(svc.RevokeAgentToken(ctx, env)).To(Succeed())

		var dump strings.Builder
		in := &dynamodb.ScanInput{TableName: aws.String(name), ConsistentRead: aws.Bool(true)}
		for {
			page, err := db.Scan(ctx, in)
			Expect(err).NotTo(HaveOccurred())
			for _, it := range page.Items {
				fmt.Fprintf(&dump, "%#v\n", it)
				for _, v := range it {
					fmt.Fprintf(&dump, "%v\n", v)
				}
			}
			if len(page.LastEvaluatedKey) == 0 {
				break
			}
			in.ExclusiveStartKey = page.LastEvaluatedKey
		}
		Expect(dump.String()).NotTo(BeEmpty())
		for _, t := range tokens {
			body := t[strings.Index(t, "_")+1:]
			Expect(dump.String()).NotTo(ContainSubstring(body))
			Expect(dump.String()).To(ContainSubstring(creds.Hash(t)))
		}
	})
})
