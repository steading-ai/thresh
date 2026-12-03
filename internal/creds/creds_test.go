package creds_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Credentials", Label(testsupport.Unit, testsupport.Req(24)), func() {
	var (
		svc     *creds.Service
		records *memRecords
		now     time.Time
		local   *keys.Local
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		var err error
		local, err = keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		records = newMemRecords()
		now = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
		svc = &creds.Service{Records: records, Keys: local, SigningKey: local.ID(), Now: func() time.Time { return now }}
	})

	Describe("an acquisition token", func() {
		It("is bkjat_ and a JWS naming its key, verifies until spent, then fails as used", func(ctx SpecContext) {
			token, err := svc.IssueAcquisition(ctx, "env-1", "job-1", now.Add(10*time.Minute))
			Expect(err).NotTo(HaveOccurred())
			Expect(token).To(HavePrefix("bkjat_"))
			head, _, _ := strings.Cut(strings.TrimPrefix(token, "bkjat_"), ".")
			raw, err := base64.RawURLEncoding.DecodeString(head)
			Expect(err).NotTo(HaveOccurred())
			Expect(string(raw)).To(ContainSubstring(fmt.Sprintf(`"kid":%q`, local.ID())))

			claims, err := svc.VerifyAcquisition(ctx, token)
			Expect(err).NotTo(HaveOccurred())
			Expect(claims.Env).To(Equal("env-1"))
			Expect(claims.Job).To(Equal("job-1"))
			Expect(claims.ID).NotTo(BeEmpty())
			By("a registration repeated before acquire verifies again")
			_, err = svc.VerifyAcquisition(ctx, token)
			Expect(err).NotTo(HaveOccurred())

			Expect(svc.SpendAcquisition(ctx, token)).To(Succeed())
			_, err = svc.VerifyAcquisition(ctx, token)
			Expect(err).To(MatchError(creds.ErrTokenUsed))
			Expect(svc.SpendAcquisition(ctx, token)).To(MatchError(creds.ErrTokenUsed))
		})

		It("is refused once expired", func(ctx SpecContext) {
			token, err := svc.IssueAcquisition(ctx, "env-1", "job-1", now.Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			now = now.Add(time.Minute)
			_, err = svc.VerifyAcquisition(ctx, token)
			Expect(err).To(MatchError(creds.ErrTokenExpired))
		})

		It("is refused when another key signed it, before the store is read", func(ctx SpecContext) {
			other, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "other.pem"))
			Expect(err).NotTo(HaveOccurred())
			forger := &creds.Service{Records: newMemRecords(), Keys: other, SigningKey: other.ID(), Now: svc.Now}
			forged, err := forger.IssueAcquisition(ctx, "env-1", "job-1", now.Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			_, err = svc.VerifyAcquisition(ctx, forged)
			Expect(err).To(MatchError(creds.ErrTokenSignature))

			By("a forged token naming the real key's ID still fails its signature")
			impostor := &creds.Service{Records: newMemRecords(), Keys: renamed{other}, SigningKey: local.ID(), Now: svc.Now}
			forged, err = impostor.IssueAcquisition(ctx, "env-1", "job-1", now.Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			_, err = svc.VerifyAcquisition(ctx, forged)
			Expect(err).To(MatchError(creds.ErrTokenSignature))
		})

		It("is refused when it is malformed, or signed but never recorded", func(ctx SpecContext) {
			for _, bad := range []string{"", "bkjat_", "bkjat_a.b", "bkaa_x.y.z", "bkjat_e30.e30.AAAA"} {
				_, err := svc.VerifyAcquisition(ctx, bad)
				Expect(err).To(MatchError(creds.ErrTokenMalformed), bad)
			}
			unrecorded := &creds.Service{Records: newMemRecords(), Keys: local, SigningKey: local.ID(), Now: svc.Now}
			token, err := unrecorded.IssueAcquisition(ctx, "env-1", "job-1", now.Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			_, err = svc.VerifyAcquisition(ctx, token)
			Expect(err).To(MatchError(creds.ErrTokenUnknown))
		})
	})

	Describe("an opaque token", func() {
		It("is its prefix and 43 base64url characters, and an unknown one is refused", func(ctx SpecContext) {
			agent, err := svc.IssueAgent(ctx, "env-1")
			Expect(err).NotTo(HaveOccurred())
			Expect(agent).To(MatchRegexp(`^bkaa_[A-Za-z0-9_-]{43}$`))
			job, err := svc.IssueJob(ctx, "env-1", "job-1")
			Expect(err).NotTo(HaveOccurred())
			Expect(job).To(MatchRegexp(`^bkaj_[A-Za-z0-9_-]{43}$`))

			r, err := svc.VerifyAgent(ctx, agent)
			Expect(err).NotTo(HaveOccurred())
			Expect(r.EnvID).To(Equal("env-1"))
			_, err = svc.VerifyAgent(ctx, "bkaa_"+strings.Repeat("A", 43))
			Expect(err).To(MatchError(creds.ErrTokenUnknown))
			_, err = svc.VerifyAgent(ctx, job)
			Expect(err).To(MatchError(creds.ErrTokenMalformed))
		})

		It("refuses a job token presented for another job", func(ctx SpecContext) {
			job, err := svc.IssueJob(ctx, "env-1", "job-1")
			Expect(err).NotTo(HaveOccurred())
			_, err = svc.VerifyJob(ctx, job, "job-2", creds.UseAny)
			Expect(err).To(MatchError(creds.ErrWrongJob))
		})

		It("keeps a job token for finish only once its job ends, and refuses it all once the environment is terminated", func(ctx SpecContext) {
			job, err := svc.IssueJob(ctx, "env-1", "job-1")
			Expect(err).NotTo(HaveOccurred())
			_, err = svc.VerifyJob(ctx, job, "job-1", creds.UseAny)
			Expect(err).NotTo(HaveOccurred())

			Expect(svc.RevokeJobToken(ctx, "env-1", "job-1")).To(Succeed())
			_, err = svc.VerifyJob(ctx, job, "job-1", creds.UseAny)
			Expect(err).To(MatchError(creds.ErrTokenRevoked))
			_, err = svc.VerifyJob(ctx, job, "job-1", creds.UseFinish)
			Expect(err).NotTo(HaveOccurred())

			Expect(svc.RevokeAgentToken(ctx, "env-1")).To(Succeed())
			_, err = svc.VerifyJob(ctx, job, "job-1", creds.UseFinish)
			Expect(err).To(MatchError(creds.ErrTokenRevoked))
		})

		It("keeps one live agent token per environment, and revokes it with the environment", func(ctx SpecContext) {
			first, err := svc.IssueAgent(ctx, "env-1")
			Expect(err).NotTo(HaveOccurred())
			second, err := svc.IssueAgent(ctx, "env-1")
			Expect(err).NotTo(HaveOccurred())
			_, err = svc.VerifyAgent(ctx, first)
			Expect(err).To(MatchError(creds.ErrTokenRevoked))
			_, err = svc.VerifyAgent(ctx, second)
			Expect(err).NotTo(HaveOccurred())

			acquisition, err := svc.IssueAcquisition(ctx, "env-1", "job-1", now.Add(time.Hour))
			Expect(err).NotTo(HaveOccurred())
			Expect(svc.RevokeAgentToken(ctx, "env-1")).To(Succeed())
			_, err = svc.VerifyAgent(ctx, second)
			Expect(err).To(MatchError(creds.ErrTokenRevoked))
			_, err = svc.VerifyAcquisition(ctx, acquisition)
			Expect(err).To(MatchError(creds.ErrTokenRevoked))
		})
	})

	It("stores no token, only its hash", Label(testsupport.Req(27)), func(ctx SpecContext) {
		var tokens []string
		for _, issue := range []func() (string, error){
			func() (string, error) { return svc.IssueAcquisition(ctx, "env-1", "job-1", now.Add(time.Hour)) },
			func() (string, error) { return svc.IssueAgent(ctx, "env-1") },
			func() (string, error) { return svc.IssueJob(ctx, "env-1", "job-1") },
		} {
			t, err := issue()
			Expect(err).NotTo(HaveOccurred())
			tokens = append(tokens, t)
		}
		Expect(svc.RevokeAgentToken(ctx, "env-1")).To(Succeed())
		stored, err := json.Marshal(records.records)
		Expect(err).NotTo(HaveOccurred())
		for _, t := range tokens {
			Expect(string(stored)).NotTo(ContainSubstring(t))
			Expect(string(stored)).NotTo(ContainSubstring(t[strings.Index(t, "_")+1:]))
			Expect(string(stored)).To(ContainSubstring(creds.Hash(t)))
		}
	})
})
