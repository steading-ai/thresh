package annotation_test

import (
	"context"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/annotation"
	"github.com/steading-ai/thresh/internal/domain/annotation/annotationtest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Annotations", Label(testsupport.Unit, testsupport.Req(7)), func() {
	var (
		ctx   context.Context
		store *annotationtest.Store
		svc   *annotation.Service
		now   time.Time
		a1    = annotation.Caller{JobID: "a1"}
		c1    = annotation.Key{BuildID: "A", Context: "c1"}
	)
	get := func(k annotation.Key) annotation.Annotation {
		GinkgoHelper()
		a, err := store.Get(ctx, k)
		Expect(err).NotTo(HaveOccurred())
		return a
	}

	BeforeEach(func() {
		ctx = context.Background()
		store = annotationtest.NewStore()
		store.AddJob(annotation.Job{ID: "a1", BuildID: "A"}, "env-a1")
		store.AddJob(annotation.Job{ID: "a2", BuildID: "A"}, "")
		store.AddJob(annotation.Job{ID: "b1", BuildID: "B"}, "")
		now = time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
		svc = &annotation.Service{Store: store, Now: func() time.Time { return now }}
	})

	Describe("annotations.create", Label(testsupport.Op("annotations.create")), func() {
		It("creates, replaces and appends to an annotation, keeping when it was created", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "hello", Context: "c1", Style: annotation.StyleInfo})).To(Succeed())
			created := now
			now = now.Add(time.Minute)
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: " world", Context: "c1", Append: true})).To(Succeed())
			a := get(c1)
			Expect(a.Body).To(Equal("hello world"))
			Expect(a.Style).To(Equal(annotation.StyleInfo), "a create without a style keeps the annotation's")
			Expect(a.Priority).To(Equal(annotation.DefaultPriority))
			Expect(a.CreatedAt).To(Equal(created))
			Expect(a.UpdatedAt).To(Equal(now))
			Expect(a.Version).To(Equal(uint64(created.UnixNano())+1), "a first version is the time the annotation was made")

			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "replaced", Context: "c1", Priority: 7})).To(Succeed())
			a = get(c1)
			Expect(a.Body).To(Equal("replaced"))
			Expect(a.Priority).To(Equal(7))
		})

		It("appends to an annotation that doesn't exist by creating it", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "first", Context: "c1", Append: true})).To(Succeed())
			Expect(get(c1).Body).To(Equal("first"))
		})

		It("names an annotation without a context default, the context the agent's remove sends (Q-011-06)", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "x"})).To(Succeed())
			Expect(get(annotation.Key{BuildID: "A", Context: annotation.DefaultContext}).Body).To(Equal("x"))
			Expect(svc.Remove(ctx, a1, "a1", annotation.DefaultContext, annotation.ScopeBuild)).To(Succeed())
			Expect(store.Annotations("A")).To(BeEmpty())
		})

		// Scenario: Style-only update.
		It("changes only the style when the create has no body, whatever priority it sends", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "kept", Context: "c1", Style: annotation.StyleInfo, Priority: 8})).To(Succeed())
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Context: "c1", Style: annotation.StyleError, Priority: 3})).To(Succeed())
			a := get(c1)
			Expect(a.Body).To(Equal("kept"))
			Expect(a.Style).To(Equal(annotation.StyleError))
			Expect(a.Priority).To(Equal(8))
		})

		It("writes nothing for a create without a body or a new style", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "kept", Context: "c1", Style: annotation.StyleInfo})).To(Succeed())
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Context: "c1", Style: annotation.StyleInfo})).To(Succeed())
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Context: "c1"})).To(Succeed())
			Expect(get(c1).Version).To(Equal(uint64(now.UnixNano())))
		})

		It("refuses a create without a body for an annotation that doesn't exist", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Context: "c1", Style: annotation.StyleError})).To(MatchError(annotation.ErrInvalid))
			Expect(store.Annotations("A")).To(BeEmpty())
		})

		DescribeTable("refuses a value it doesn't take",
			func(r annotation.Create) {
				Expect(svc.Create(ctx, a1, "a1", r)).To(MatchError(annotation.ErrInvalid))
				Expect(store.Annotations("A")).To(BeEmpty())
			},
			Entry("a style", annotation.Create{Body: "x", Style: "danger"}),
			Entry("a priority under 1", annotation.Create{Body: "x", Priority: -1}),
			Entry("a priority over 10", annotation.Create{Body: "x", Priority: 11}),
			Entry("a scope", annotation.Create{Body: "x", Scope: "pipeline"}),
			Entry("a context over 100 characters", annotation.Create{Body: "x", Context: strings.Repeat("é", 101)}),
			Entry("a body over 1 MiB", annotation.Create{Body: strings.Repeat("x", annotation.MaxBody+1)}),
		)

		It("takes a context of 100 characters and a body of exactly 1 MiB", func() {
			name := strings.Repeat("é", annotation.MaxContext)
			body := strings.Repeat("x", annotation.MaxBody)
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: body, Context: name})).To(Succeed())
			Expect(get(annotation.Key{BuildID: "A", Context: name}).Body).To(HaveLen(annotation.MaxBody))
		})

		It("refuses an append that would take the body over 1 MiB, and keeps the body", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: strings.Repeat("x", annotation.MaxBody), Context: "c1"})).To(Succeed())
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "y", Context: "c1", Append: true})).To(MatchError(annotation.ErrInvalid))
			Expect(get(c1).Body).To(HaveLen(annotation.MaxBody))
		})

		It("rereads after another write, so concurrent appends all land", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "<", Context: "c1"})).To(Succeed())
			var wg sync.WaitGroup
			for range 10 {
				wg.Go(func() {
					defer GinkgoRecover()
					Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "x", Context: "c1", Append: true})).To(Succeed())
				})
			}
			wg.Wait()
			Expect(get(c1).Body).To(Equal("<" + strings.Repeat("x", 10)))
		})

		It("gives an annotation removed and made again a new version, so a write that read the old one loses", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "old", Context: "c1"})).To(Succeed())
			stale := get(c1)
			Expect(svc.Remove(ctx, a1, "a1", "c1", annotation.ScopeBuild)).To(Succeed())
			now = now.Add(time.Millisecond)
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "new", Context: "c1"})).To(Succeed())
			next := stale
			next.Body, next.Version = "old and more", stale.Version+1
			Expect(store.Put(ctx, next, stale)).To(MatchError(annotation.ErrConflict))
			Expect(get(c1).Body).To(Equal("new"))
		})

		It("rereads a body a write changed while it was read", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "a", Context: "c1"})).To(Succeed())
			store.TornReads = 2
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "b", Context: "c1", Append: true})).To(Succeed())
			store.TornReads = 2
			as, err := svc.List(ctx, "A")
			Expect(err).NotTo(HaveOccurred())
			Expect(as).To(HaveExactElements(HaveField("Body", "ab")))
			store.TornReads = 1
			Expect(svc.Remove(ctx, a1, "a1", "c1", annotation.ScopeBuild)).To(Succeed())
			Expect(store.Annotations("A")).To(BeEmpty())
		})

		It("fails with ErrConflict when every attempt loses to another write", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "x", Context: "c1"})).To(Succeed())
			store.BeforeWrite = rewrite(store, c1)
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "y", Context: "c1", Append: true})).To(MatchError(annotation.ErrConflict))
		})
	})

	Describe("annotations.remove", Label(testsupport.Op("annotations.remove")), func() {
		It("removes an annotation, and succeeds for one that doesn't exist (Q-011-08)", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "x", Context: "c1"})).To(Succeed())
			Expect(svc.Remove(ctx, a1, "a1", "c1", annotation.ScopeBuild)).To(Succeed())
			Expect(store.Annotations("A")).To(BeEmpty())
			Expect(svc.Remove(ctx, a1, "a1", "c1", annotation.ScopeBuild)).To(Succeed())
			Expect(svc.Remove(ctx, a1, "a1", "never", "")).To(Succeed())
		})

		It("refuses a scope or context it doesn't take", func() {
			Expect(svc.Remove(ctx, a1, "a1", "c1", "pipeline")).To(MatchError(annotation.ErrInvalid))
			Expect(svc.Remove(ctx, a1, "a1", strings.Repeat("x", 101), annotation.ScopeBuild)).To(MatchError(annotation.ErrInvalid))
		})

		// Scenario: Job-scoped annotations are separate.
		It("keeps a build annotation when the job annotation of the same context is removed", func() {
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "build", Context: "c1"})).To(Succeed())
			Expect(svc.Create(ctx, a1, "a1", annotation.Create{Body: "job", Context: "c1", Scope: annotation.ScopeJob})).To(Succeed())
			Expect(get(annotation.Key{BuildID: "A", JobID: "a1", Context: "c1"}).Body).To(Equal("job"))
			Expect(svc.Remove(ctx, a1, "a1", "c1", annotation.ScopeJob)).To(Succeed())
			Expect(store.Annotations("A")).To(HaveLen(1))
			Expect(get(c1).Body).To(Equal("build"))
		})
	})

	Describe("what a caller may reach", Label(testsupport.Req(25), testsupport.Op("annotations.create"), testsupport.Op("annotations.remove")), func() {
		It("annotates its build through any job of the build, and by its environment's agent token", func() {
			Expect(svc.Create(ctx, a1, "a2", annotation.Create{Body: "x", Context: "c1"})).To(Succeed())
			Expect(svc.Create(ctx, annotation.Caller{EnvID: "env-a1"}, "a1", annotation.Create{Body: "y", Context: "c1", Append: true})).To(Succeed())
			Expect(get(c1).Body).To(Equal("xy"))
		})

		It("refuses another build's job, a job that doesn't exist, and another job's job scope, with ErrForbidden", func() {
			for _, r := range []struct {
				job   string
				scope annotation.Scope
			}{{"b1", annotation.ScopeBuild}, {"b1", annotation.ScopeJob}, {"nope", annotation.ScopeBuild}, {"a2", annotation.ScopeJob}} {
				Expect(svc.Create(ctx, a1, r.job, annotation.Create{Body: "x", Scope: r.scope})).To(MatchError(annotation.ErrForbidden), "%+v", r)
				Expect(svc.Remove(ctx, a1, r.job, "default", r.scope)).To(MatchError(annotation.ErrForbidden), "%+v", r)
			}
			Expect(store.Annotations("A")).To(BeEmpty())
			Expect(store.Annotations("B")).To(BeEmpty())
			Expect(svc.Create(ctx, annotation.Caller{EnvID: "env-none"}, "a1", annotation.Create{Body: "x"})).To(MatchError(annotation.ErrForbidden))
		})
	})

	Describe("List", func() {
		It("returns a build's annotations highest priority first, then oldest first", func() {
			for i, r := range []annotation.Create{
				{Body: "low", Context: "low", Priority: 1},
				{Body: "first", Context: "first", Priority: 5},
				{Body: "top", Context: "top", Priority: 10},
				{Body: "second", Context: "second", Priority: 5, Scope: annotation.ScopeJob},
			} {
				now = now.Add(time.Duration(i) * time.Second)
				Expect(svc.Create(ctx, a1, "a1", r)).To(Succeed())
			}
			Expect(svc.Create(ctx, annotation.Caller{JobID: "b1"}, "b1", annotation.Create{Body: "other build"})).To(Succeed())
			as, err := svc.List(ctx, "A")
			Expect(err).NotTo(HaveOccurred())
			var bodies []string
			for _, a := range as {
				bodies = append(bodies, a.Body)
			}
			Expect(bodies).To(Equal([]string{"top", "first", "second", "low"}))
			Expect(as[2].JobID).To(Equal("a1"))
		})
	})
})

// rewrite returns a BeforeWrite hook that moves k on before every write,
// so each of the writer's attempts loses.
func rewrite(s *annotationtest.Store, k annotation.Key) func() {
	return func() {
		a, err := s.Get(context.Background(), k)
		Expect(err).NotTo(HaveOccurred())
		next := a
		next.Version++
		hook := s.BeforeWrite
		s.BeforeWrite = nil
		Expect(s.Put(context.Background(), next, a)).To(Succeed())
		s.BeforeWrite = hook
	}
}
