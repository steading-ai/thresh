package creds_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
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

		It("is spent by exactly one of concurrent spends", func(ctx SpecContext) {
			token, err := svc.IssueAcquisition(ctx, "env-1", "job-1", now.Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			errs := concurrently(8, func() error { return svc.SpendAcquisition(ctx, token) })
			Expect(errs).To(ContainElement(BeNil()))
			Expect(errs).To(HaveEach(Or(BeNil(), MatchError(creds.ErrTokenUsed))))
			Expect(slices.DeleteFunc(errs, func(e error) bool { return e != nil })).To(HaveLen(1))
		})

		It("is refused as revoked, not used, when its environment was terminated first", func(ctx SpecContext) {
			token, err := svc.IssueAcquisition(ctx, "env-1", "job-1", now.Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			Expect(svc.RevokeAgentToken(ctx, "env-1")).To(Succeed())
			Expect(svc.SpendAcquisition(ctx, token)).To(MatchError(creds.ErrTokenRevoked))
		})

		It("names in its header the kid the JWKS publishes its key under", Label(testsupport.Req(26)), func(ctx SpecContext) {
			token, err := svc.IssueAcquisition(ctx, "env-1", "job-1", now.Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			var h map[string]string
			Expect(json.Unmarshal(segment(token, 0), &h)).To(Succeed())
			pub, err := local.PublicKeys(ctx)
			Expect(err).NotTo(HaveOccurred())
			doc, err := keys.JWKS(pub)
			Expect(err).NotTo(HaveOccurred())
			var set struct {
				Keys []map[string]string `json:"keys"`
			}
			Expect(json.Unmarshal(doc, &set)).To(Succeed())
			Expect(set.Keys).To(ContainElement(HaveKeyWithValue("kid", h["kid"])))
		})

		It("is refused when its header or payload is altered, before the store is read", func(ctx SpecContext) {
			token, err := svc.IssueAcquisition(ctx, "env-1", "job-1", now.Add(time.Minute))
			Expect(err).NotTo(HaveOccurred())
			parts := strings.Split(strings.TrimPrefix(token, "bkjat_"), ".")
			enc := func(v string) string { return base64.RawURLEncoding.EncodeToString([]byte(v)) }
			kid := fmt.Sprintf("%q", local.ID())
			cases := map[string]struct {
				token string
				want  error
			}{
				"alg none":          {"bkjat_" + enc(`{"alg":"none","typ":"JWT","kid":`+kid+`}`) + "." + parts[1] + ".", creds.ErrTokenMalformed},
				"alg HS256":         {"bkjat_" + enc(`{"alg":"HS256","typ":"JWT","kid":`+kid+`}`) + "." + parts[1] + "." + parts[2], creds.ErrTokenMalformed},
				"an extra header":   {"bkjat_" + enc(`{"alg":"ES256","typ":"JWT","kid":`+kid+`,"jku":"https://x"}`) + "." + parts[1] + "." + parts[2], creds.ErrTokenMalformed},
				"a short signature": {"bkjat_" + parts[0] + "." + parts[1] + "." + parts[2][:40], creds.ErrTokenMalformed},
				"another job":       {"bkjat_" + parts[0] + "." + enc(strings.Replace(string(segment(token, 1)), "job-1", "job-2", 1)) + "." + parts[2], creds.ErrTokenSignature},
			}
			for name, c := range cases {
				_, err := svc.VerifyAcquisition(ctx, c.token)
				Expect(err).To(MatchError(c.want), name)
			}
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

		It("leaves one live agent token after concurrent registrations", func(ctx SpecContext) {
			tokens := make(chan string, 8)
			errs := concurrently(8, func() error {
				t, err := svc.IssueAgent(ctx, "env-1")
				tokens <- t
				return err
			})
			close(tokens)
			// A registration that loses every retry gives up with
			// ErrConflict; the agent retries it.
			Expect(errs).To(HaveEach(Or(BeNil(), MatchError(creds.ErrConflict))))
			Expect(errs).To(ContainElement(BeNil()))
			live := 0
			for t := range tokens {
				if _, err := svc.VerifyAgent(ctx, t); err == nil {
					live++
				}
			}
			Expect(live).To(Equal(1))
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

// concurrently runs f n times at once and returns each run's error.
func concurrently(n int, f func() error) []error {
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { errs[i] = f() })
	}
	wg.Wait()
	return errs
}

// segment decodes the i-th part of an acquisition token's JWS.
func segment(token string, i int) []byte {
	GinkgoHelper()
	b, err := base64.RawURLEncoding.DecodeString(strings.Split(strings.TrimPrefix(token, "bkjat_"), ".")[i])
	Expect(err).NotTo(HaveOccurred())
	return b
}
