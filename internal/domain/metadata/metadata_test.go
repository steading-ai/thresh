package metadata_test

import (
	"context"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/metadata"
	"github.com/steading-ai/thresh/internal/domain/metadata/metadatatest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Build meta-data", Label(testsupport.Unit, testsupport.Req(7)), func() {
	var (
		ctx    context.Context
		store  *metadatatest.Store
		svc    *metadata.Service
		a1     = metadata.Caller{JobID: "a1"}
		onA1   = metadata.Scope{ID: "a1"}
		onA2   = metadata.Scope{ID: "a2"}
		buildA = metadata.Scope{Build: true, ID: "A"}
	)

	BeforeEach(func() {
		ctx = context.Background()
		store = metadatatest.NewStore()
		store.AddJob(metadata.Job{ID: "a1", BuildID: "A", EnvID: "env-a1"})
		store.AddJob(metadata.Job{ID: "a2", BuildID: "A"})
		store.AddJob(metadata.Job{ID: "b1", BuildID: "B"})
		svc = &metadata.Service{Store: store}
	})

	It("hands a value from one job of a build to another, by job and by build", Label(testsupport.Op("metadata.set"), testsupport.Op("metadata.get")), func() {
		Expect(svc.Set(ctx, a1, onA1, "release", "1.2.3")).To(Succeed())
		for _, c := range []struct {
			caller metadata.Caller
			scope  metadata.Scope
		}{{metadata.Caller{JobID: "a2"}, onA2}, {metadata.Caller{JobID: "a2"}, onA1}, {a1, buildA}, {metadata.Caller{EnvID: "env-a1"}, onA2}} {
			v, err := svc.Get(ctx, c.caller, c.scope, "release")
			Expect(err).NotTo(HaveOccurred())
			Expect(v).To(Equal("1.2.3"))
		}
	})

	It("replaces a key's value, and keeps a value byte for byte", Label(testsupport.Op("metadata.set")), func() {
		Expect(svc.Set(ctx, a1, onA1, "k", "one")).To(Succeed())
		Expect(svc.Set(ctx, a1, onA1, "k", "two\n\n")).To(Succeed())
		Expect(store.Values("A")).To(Equal(map[string]string{"k": "two\n\n"}))
	})

	It("reports a missing key as not found to get and as absent to exists", Label(testsupport.Op("metadata.get"), testsupport.Op("metadata.exists")), func() {
		_, err := svc.Get(ctx, a1, onA1, "missing")
		Expect(err).To(MatchError(metadata.ErrNotFound))
		ok, err := svc.Exists(ctx, a1, onA1, "missing")
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
		Expect(svc.Set(ctx, a1, onA1, "there", "x")).To(Succeed())
		ok, err = svc.Exists(ctx, a1, buildA, "there")
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
	})

	It("reports a key longer than any write takes as missing, without asking the store", Label(testsupport.Op("metadata.get"), testsupport.Op("metadata.exists")), func() {
		long := strings.Repeat("k", metadata.MaxKey+1)
		_, err := svc.Get(ctx, a1, onA1, long)
		Expect(err).To(MatchError(metadata.ErrNotFound))
		ok, err := svc.Exists(ctx, a1, onA1, long)
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
	})

	It("lists the build's keys in key order", Label(testsupport.Op("metadata.keys")), func() {
		keys, err := svc.Keys(ctx, a1, buildA)
		Expect(err).NotTo(HaveOccurred())
		Expect(keys).To(BeEmpty())
		Expect(svc.SetBatch(ctx, a1, onA1, []metadata.Entry{{"b", "1"}, {"a", "2"}})).To(Succeed())
		keys, err = svc.Keys(ctx, a1, onA2)
		Expect(err).NotTo(HaveOccurred())
		Expect(keys).To(Equal([]string{"a", "b"}))
	})

	Describe("a batch", Label(testsupport.Op("metadata.set_batch")), func() {
		It("is written in one store call, a repeated key taking its last value", func() {
			Expect(svc.SetBatch(ctx, a1, onA1, []metadata.Entry{{"k", "1"}, {"j", "x"}, {"k", "2"}})).To(Succeed())
			Expect(store.Sets).To(Equal(1))
			Expect(store.Values("A")).To(Equal(map[string]string{"k": "2", "j": "x"}))
		})

		It("writes nothing when any item breaks a limit", func() {
			err := svc.SetBatch(ctx, a1, onA1, []metadata.Entry{{"ok", "1"}, {"bad", " "}})
			Expect(err).To(MatchError(metadata.ErrInvalid))
			Expect(store.Sets).To(BeZero())
		})

		It("takes from one to MaxBatch items, within MaxBatchBytes", func() {
			Expect(svc.SetBatch(ctx, a1, onA1, nil)).To(MatchError(metadata.ErrInvalid))
			many := make([]metadata.Entry, metadata.MaxBatch+1)
			for i := range many {
				many[i] = metadata.Entry{Key: strings.Repeat("k", i+1), Value: "v"}
			}
			Expect(svc.SetBatch(ctx, a1, onA1, many)).To(MatchError(metadata.ErrInvalid))
			Expect(svc.SetBatch(ctx, a1, onA1, many[:metadata.MaxBatch])).To(Succeed())
			big := make([]metadata.Entry, 31)
			for i := range big {
				big[i] = metadata.Entry{Key: strings.Repeat("b", i+1), Value: strings.Repeat("v", metadata.MaxValue)}
			}
			Expect(svc.SetBatch(ctx, a1, onA1, big)).To(MatchError(metadata.ErrInvalid))
			Expect(svc.SetBatch(ctx, a1, onA1, big[:30])).To(Succeed())
		})
	})

	DescribeTable("refuses a write that breaks a limit (Q-011-01)", Label(testsupport.Op("metadata.set")),
		func(key, value string) {
			Expect(svc.Set(ctx, a1, onA1, key, value)).To(MatchError(metadata.ErrInvalid))
			Expect(store.Values("A")).To(BeEmpty())
		},
		Entry("a blank key", " \t", "v"),
		Entry("a blank value", "k", "\n"),
		Entry("a key over MaxKey", strings.Repeat("k", metadata.MaxKey+1), "v"),
		Entry("a value over MaxValue", "k", strings.Repeat("v", metadata.MaxValue+1)),
		Entry("a reserved key", "buildkite:webhook", "v"),
	)

	It("takes the limits themselves, and the checkout's commit key", Label(testsupport.Op("metadata.set")), func() {
		Expect(svc.Set(ctx, a1, onA1, strings.Repeat("k", metadata.MaxKey), strings.Repeat("v", metadata.MaxValue))).To(Succeed())
		Expect(svc.Set(ctx, a1, onA1, metadata.CommitKey, "commit abc\n")).To(Succeed())
		Expect(store.Values("A")).To(HaveKeyWithValue(metadata.CommitKey, "commit abc\n"))
	})

	Describe("negative authorization", Label(testsupport.Req(25)), func() {
		It("refuses another build's data, by its build or any of its jobs, and leaves it unchanged", Label(testsupport.Op("metadata.get"), testsupport.Op("metadata.set"), testsupport.Op("metadata.keys")), func() {
			Expect(svc.Set(ctx, metadata.Caller{JobID: "b1"}, metadata.Scope{ID: "b1"}, "release", "B")).To(Succeed())
			_, err := svc.Get(ctx, a1, metadata.Scope{Build: true, ID: "B"}, "release")
			Expect(err).To(MatchError(metadata.ErrForbidden))
			_, err = svc.Keys(ctx, a1, metadata.Scope{ID: "b1"})
			Expect(err).To(MatchError(metadata.ErrForbidden))
			Expect(svc.Set(ctx, a1, metadata.Scope{ID: "b1"}, "release", "A")).To(MatchError(metadata.ErrForbidden))
			Expect(svc.SetBatch(ctx, a1, metadata.Scope{ID: "b1"}, []metadata.Entry{{"release", "A"}})).To(MatchError(metadata.ErrForbidden))
			Expect(store.Values("B")).To(Equal(map[string]string{"release": "B"}))
		})

		// G triggered P, which triggered C (docs/security.md "Isolation",
		// item 3).
		Describe("across triggered builds", func() {
			var (
				c1 = metadata.Caller{JobID: "c1"}
				p1 = metadata.Caller{JobID: "p1"}
			)

			BeforeEach(func() {
				store.AddJob(metadata.Job{ID: "g1", BuildID: "G"})
				store.AddJob(metadata.Job{ID: "p1", BuildID: "P", EnvID: "env-p1"})
				store.AddJob(metadata.Job{ID: "c1", BuildID: "C", EnvID: "env-c1"})
				store.Parents["P"] = "G"
				store.Parents["C"] = "P"
				Expect(svc.Set(ctx, metadata.Caller{JobID: "g1"}, metadata.Scope{ID: "g1"}, "release", "G")).To(Succeed())
				Expect(svc.Set(ctx, p1, metadata.Scope{ID: "p1"}, "release", "P")).To(Succeed())
				Expect(svc.Set(ctx, c1, metadata.Scope{ID: "c1"}, "release", "C")).To(Succeed())
			})

			It("lets a triggered build's job read its parent build's data, by the build or any of its jobs", Label(testsupport.Op("metadata.get"), testsupport.Op("metadata.exists"), testsupport.Op("metadata.keys")), func() {
				for _, c := range []struct {
					caller metadata.Caller
					scope  metadata.Scope
				}{{c1, metadata.Scope{Build: true, ID: "P"}}, {c1, metadata.Scope{ID: "p1"}}, {metadata.Caller{EnvID: "env-c1"}, metadata.Scope{Build: true, ID: "P"}}} {
					v, err := svc.Get(ctx, c.caller, c.scope, "release")
					Expect(err).NotTo(HaveOccurred())
					Expect(v).To(Equal("P"))
					ok, err := svc.Exists(ctx, c.caller, c.scope, "release")
					Expect(err).NotTo(HaveOccurred())
					Expect(ok).To(BeTrue())
					Expect(svc.Keys(ctx, c.caller, c.scope)).To(Equal([]string{"release"}))
				}
			})

			It("refuses it writes to its parent build", Label(testsupport.Op("metadata.set"), testsupport.Op("metadata.set_batch")), func() {
				Expect(svc.Set(ctx, c1, metadata.Scope{ID: "p1"}, "release", "C")).To(MatchError(metadata.ErrForbidden))
				Expect(svc.SetBatch(ctx, c1, metadata.Scope{ID: "p1"}, []metadata.Entry{{"release", "C"}})).To(MatchError(metadata.ErrForbidden))
				Expect(store.Values("P")).To(Equal(map[string]string{"release": "P"}))
			})

			It("refuses it its grandparent build, and the parent's job its child build", Label(testsupport.Op("metadata.get"), testsupport.Op("metadata.keys")), func() {
				_, err := svc.Get(ctx, c1, metadata.Scope{Build: true, ID: "G"}, "release")
				Expect(err).To(MatchError(metadata.ErrForbidden))
				_, err = svc.Keys(ctx, c1, metadata.Scope{ID: "g1"})
				Expect(err).To(MatchError(metadata.ErrForbidden))
				_, err = svc.Get(ctx, p1, metadata.Scope{Build: true, ID: "C"}, "release")
				Expect(err).To(MatchError(metadata.ErrForbidden))
				_, err = svc.Keys(ctx, metadata.Caller{EnvID: "env-p1"}, metadata.Scope{ID: "c1"})
				Expect(err).To(MatchError(metadata.ErrForbidden))
			})

			It("refuses a build nothing triggered any other build", Label(testsupport.Op("metadata.get")), func() {
				_, err := svc.Get(ctx, metadata.Caller{JobID: "g1"}, metadata.Scope{Build: true, ID: "P"}, "release")
				Expect(err).To(MatchError(metadata.ErrForbidden))
				_, err = svc.Get(ctx, a1, metadata.Scope{Build: true, ID: ""}, "release")
				Expect(err).To(MatchError(metadata.ErrForbidden))
			})
		})

		It("answers an unknown job, build or caller as it answers a denied one", Label(testsupport.Op("metadata.exists")), func() {
			for _, c := range []struct {
				caller metadata.Caller
				scope  metadata.Scope
			}{
				{a1, metadata.Scope{ID: "no-such-job"}},
				{a1, metadata.Scope{Build: true, ID: "no-such-build"}},
				{metadata.Caller{JobID: "gone"}, onA1},
				{metadata.Caller{EnvID: "no-such-env"}, onA1},
			} {
				_, err := svc.Exists(ctx, c.caller, c.scope, "k")
				Expect(err).To(MatchError(metadata.ErrForbidden))
			}
		})
	})
})
