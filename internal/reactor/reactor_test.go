package reactor_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/aws/aws-lambda-go/events"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// job is the fake codec's decoded job.
type job struct{ State string }

// codec decodes JOB#<id>/JOB items into job, and nothing else.
type codec struct{}

func (codec) Decode(key reactor.Key, image map[string]events.DynamoDBAttributeValue) (reactor.Entity, any, error) {
	if key.SK == "COUNTER" {
		return reactor.EntityCapacity, image["in_use"].Number(), nil
	}
	if key.SK != "JOB" {
		return "", nil, nil
	}
	s, ok := image["state"]
	if !ok {
		return "", nil, errors.New("no state")
	}
	return reactor.EntityJob, job{State: s.String()}, nil
}

// record builds a job record moving from version from to from+1, with
// state in the new image; from 0 is an insert.
func record(seq int, id string, from int, newState string) events.DynamoDBEventRecord {
	keys := map[string]events.DynamoDBAttributeValue{
		"pk": events.NewStringAttribute("JOB#" + id),
		"sk": events.NewStringAttribute("JOB"),
	}
	image := func(v int, s string) map[string]events.DynamoDBAttributeValue {
		m := map[string]events.DynamoDBAttributeValue{
			"version": events.NewNumberAttribute(strconv.Itoa(v)),
			"state":   events.NewStringAttribute(s),
		}
		for k, a := range keys {
			m[k] = a
		}
		return m
	}
	r := events.DynamoDBEventRecord{EventName: "MODIFY"}
	r.Change.Keys = keys
	r.Change.SequenceNumber = fmt.Sprintf("%021d", seq)
	r.Change.NewImage = image(from+1, newState)
	if from > 0 {
		r.Change.OldImage = image(from, "before")
	} else {
		r.EventName = "INSERT"
	}
	return r
}

func newReactor(reg *reactor.Registry) *reactor.Reactor {
	return &reactor.Reactor{Codec: codec{}, Registry: reg, Log: slog.New(slog.DiscardHandler)}
}

var _ = Describe("the reactor", Label(testsupport.Unit, testsupport.Req(20)), func() {
	Describe("decoding", func() {
		It("gives a record's key, sequence, versions and typed images", func() {
			c, err := reactor.Decode(record(7, "j1", 4, "runnable"), codec{})
			Expect(err).NotTo(HaveOccurred())
			Expect(c).To(Equal(reactor.Change{
				Entity:     reactor.EntityJob,
				Key:        reactor.Key{PK: "JOB#j1", SK: "JOB"},
				Sequence:   fmt.Sprintf("%021d", 7),
				OldVersion: 4, NewVersion: 5,
				Old: job{State: "before"}, New: job{State: "runnable"},
			}))
		})

		It("gives an insert no old image and version zero", func() {
			c, err := reactor.Decode(record(1, "j1", 0, "pending"), codec{})
			Expect(err).NotTo(HaveOccurred())
			Expect(c.Old).To(BeNil())
			Expect(c.OldVersion).To(Equal(state.Version(0)))
			Expect(c.NewVersion).To(Equal(state.First))
		})

		It("gives a removal its old image, and no new image or version", func() {
			r := record(3, "j1", 4, "x")
			r.EventName = "REMOVE"
			r.Change.NewImage = nil
			c, err := reactor.Decode(r, codec{})
			Expect(err).NotTo(HaveOccurred())
			Expect(c.Entity).To(Equal(reactor.EntityJob))
			Expect(c.Old).To(Equal(job{State: "before"}))
			Expect(c.OldVersion).To(Equal(state.Version(4)))
			Expect(c.New).To(BeNil())
			Expect(c.NewVersion).To(BeZero())
		})

		It("gives an item the codec doesn't know no entity, whatever its version holds", func() {
			r := record(1, "j1", 1, "x")
			r.Change.Keys["sk"] = events.NewStringAttribute("STEP#s1")
			r.Change.NewImage["version"] = events.NewStringAttribute("not a number")
			c, err := reactor.Decode(r, codec{})
			Expect(err).NotTo(HaveOccurred())
			Expect(c.Entity).To(BeEmpty())
			Expect(c.NewVersion).To(BeZero())
		})

		It("refuses an entity image without a version", func() {
			r := record(1, "j1", 1, "x")
			delete(r.Change.NewImage, "version")
			_, err := reactor.Decode(r, codec{})
			Expect(err).To(MatchError(ContainSubstring("entity has no version")))
		})

		It("decodes the capacity counter, which carries no version", Label(testsupport.Req(23)), func() {
			r := record(1, "j1", 1, "x")
			r.Change.Keys["sk"] = events.NewStringAttribute("COUNTER")
			delete(r.Change.NewImage, "version")
			delete(r.Change.OldImage, "version")
			r.Change.NewImage["in_use"] = events.NewNumberAttribute("1")
			r.Change.OldImage["in_use"] = events.NewNumberAttribute("0")
			c, err := reactor.Decode(r, codec{})
			Expect(err).NotTo(HaveOccurred())
			Expect(c.Entity).To(Equal(reactor.EntityCapacity))
			Expect([]any{c.Old, c.New}).To(Equal([]any{"0", "1"}))
		})

		It("refuses a record without a string key", func() {
			r := record(1, "j1", 1, "x")
			delete(r.Change.Keys, "sk")
			_, err := reactor.Decode(r, codec{})
			Expect(err).To(MatchError(ContainSubstring("no string sk")))
		})

		It("refuses a version that isn't a number", func() {
			r := record(1, "j1", 1, "x")
			r.Change.NewImage["version"] = events.NewStringAttribute("5")
			_, err := reactor.Decode(r, codec{})
			Expect(err).To(MatchError(ContainSubstring("version is not a number")))
		})

		It("refuses a record with no image, as a KEYS_ONLY stream sends", func() {
			r := record(1, "j1", 1, "x")
			r.Change.OldImage, r.Change.NewImage = nil, nil
			_, err := reactor.Decode(r, codec{})
			Expect(err).To(MatchError(ContainSubstring("NEW_AND_OLD_IMAGES")))
		})
	})

	Describe("the registry", func() {
		It("runs only the handlers whose entity and predicate a change meets, in order", func() {
			var ran []string
			reg := &reactor.Registry{}
			add := func(name string, e reactor.Entity, when reactor.Predicate) {
				reg.Register(e, when, func(context.Context, reactor.Change) error {
					ran = append(ran, name)
					return nil
				})
			}
			add("every job", reactor.EntityJob, nil)
			add("runnable job", reactor.EntityJob, func(c reactor.Change) bool { return c.New.(job).State == "runnable" })
			add("finished job", reactor.EntityJob, func(c reactor.Change) bool { return c.New.(job).State == "finished" })
			add("environment", reactor.EntityEnvironment, nil)

			c, err := reactor.Decode(record(1, "j1", 1, "runnable"), codec{})
			Expect(err).NotTo(HaveOccurred())
			Expect(reg.Dispatch(context.Background(), c)).To(Succeed())
			Expect(ran).To(Equal([]string{"every job", "runnable job"}))
		})

		It("runs every selected handler when one fails, and returns the failure", func() {
			var ran int
			reg := &reactor.Registry{}
			reg.Register(reactor.EntityJob, nil, func(context.Context, reactor.Change) error { return errors.New("first fails") })
			reg.Register(reactor.EntityJob, nil, func(context.Context, reactor.Change) error { ran++; return nil })
			c, err := reactor.Decode(record(1, "j1", 1, "x"), codec{})
			Expect(err).NotTo(HaveOccurred())
			Expect(reg.Dispatch(context.Background(), c)).To(MatchError("first fails"))
			Expect(ran).To(Equal(1))
		})
	})

	Describe("handling a batch", func() {
		It("lists only a poisoned record's sequence number, and applies the others", func() {
			var applied []string
			reg := &reactor.Registry{}
			reg.Register(reactor.EntityJob, nil, func(_ context.Context, c reactor.Change) error {
				if c.Key.PK == "JOB#j7" {
					return errors.New("poisoned")
				}
				applied = append(applied, c.Key.PK)
				return nil
			})
			var ev events.DynamoDBEvent
			for i := 1; i <= 10; i++ {
				ev.Records = append(ev.Records, record(i, "j"+strconv.Itoa(i), 1, "x"))
			}
			resp, err := newReactor(reg).Handle(context.Background(), ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(Equal([]events.DynamoDBBatchItemFailure{{ItemIdentifier: fmt.Sprintf("%021d", 7)}}))
			Expect(applied).To(HaveLen(9))
			Expect(applied).NotTo(ContainElement("JOB#j7"))
		})

		It("skips an item's later records after one fails, so they stay in order", func() {
			var seen []state.Version
			var others []string
			reg := &reactor.Registry{}
			reg.Register(reactor.EntityJob, nil, func(_ context.Context, c reactor.Change) error {
				if c.Key.PK == "JOB#a" && c.NewVersion == 3 {
					return errors.New("fails at 3")
				}
				if c.Key.PK == "JOB#a" {
					seen = append(seen, c.NewVersion)
				} else {
					others = append(others, c.Key.PK)
				}
				return nil
			})
			ev := events.DynamoDBEvent{Records: []events.DynamoDBEventRecord{
				record(1, "a", 1, "x"), record(2, "a", 2, "x"), record(3, "b", 1, "x"), record(4, "a", 3, "x"),
			}}
			resp, err := newReactor(reg).Handle(context.Background(), ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(Equal([]events.DynamoDBBatchItemFailure{{ItemIdentifier: fmt.Sprintf("%021d", 2)}}))
			Expect(seen).To(Equal([]state.Version{2}))
			Expect(others).To(Equal([]string{"JOB#b"}))
		})

		It("fails a removal's record when a handler panics on its nil new image", func() {
			reg := &reactor.Registry{}
			reg.Register(reactor.EntityJob, func(c reactor.Change) bool { return c.New.(job).State == "runnable" },
				func(context.Context, reactor.Change) error { return nil })
			removal := record(2, "j2", 3, "x")
			removal.EventName = "REMOVE"
			removal.Change.NewImage = nil
			ev := events.DynamoDBEvent{Records: []events.DynamoDBEventRecord{record(1, "j1", 1, "runnable"), removal}}
			resp, err := newReactor(reg).Handle(context.Background(), ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(Equal([]events.DynamoDBBatchItemFailure{{ItemIdentifier: fmt.Sprintf("%021d", 2)}}))
		})

		It("reports a detached handler's failure without holding back the item's later records or the record's other handlers", func() {
			var published, applied []state.Version
			reg := &reactor.Registry{}
			reg.Register(reactor.EntityJob, nil, reactor.Detached(func(_ context.Context, c reactor.Change) error {
				if c.NewVersion == 2 {
					return errors.New("queue unreachable")
				}
				published = append(published, c.NewVersion)
				return nil
			}))
			reg.Register(reactor.EntityJob, nil, func(_ context.Context, c reactor.Change) error {
				applied = append(applied, c.NewVersion)
				return nil
			})
			ev := events.DynamoDBEvent{Records: []events.DynamoDBEventRecord{record(1, "a", 1, "x"), record(2, "a", 2, "x")}}
			resp, err := newReactor(reg).Handle(context.Background(), ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(Equal([]events.DynamoDBBatchItemFailure{{ItemIdentifier: fmt.Sprintf("%021d", 1)}}))
			Expect(applied).To(Equal([]state.Version{2, 3}), "the other handler ran on the failed record, and the later record ran")
			Expect(published).To(Equal([]state.Version{3}))
		})

		It("still skips an item's later records when a blocking handler fails beside a detached one", func() {
			var seen []state.Version
			reg := &reactor.Registry{}
			reg.Register(reactor.EntityJob, nil, reactor.Detached(func(_ context.Context, c reactor.Change) error {
				if c.NewVersion == 2 {
					return errors.New("queue unreachable")
				}
				return nil
			}))
			reg.Register(reactor.EntityJob, nil, func(_ context.Context, c reactor.Change) error {
				if c.NewVersion == 2 {
					return errors.New("throttled")
				}
				seen = append(seen, c.NewVersion)
				return nil
			})
			ev := events.DynamoDBEvent{Records: []events.DynamoDBEventRecord{record(1, "a", 1, "x"), record(2, "a", 2, "x")}}
			resp, err := newReactor(reg).Handle(context.Background(), ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(Equal([]events.DynamoDBBatchItemFailure{{ItemIdentifier: fmt.Sprintf("%021d", 1)}}))
			Expect(seen).To(BeEmpty())
		})

		It("starts no record within the reserve of the deadline, and reports every one it didn't start", func() {
			var started int
			reg := &reactor.Registry{}
			reg.Register(reactor.EntityJob, nil, func(context.Context, reactor.Change) error { started++; return nil })
			var ev events.DynamoDBEvent
			for i := 1; i <= 4; i++ {
				ev.Records = append(ev.Records, record(i, "j"+strconv.Itoa(i), 1, "x"))
			}
			t0 := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
			ctx, cancel := context.WithDeadline(context.Background(), t0.Add(4*time.Second))
			defer cancel()
			r := newReactor(reg)
			r.Reserve = 5 * time.Second
			r.Now = func() time.Time { return t0 }
			resp, err := r.Handle(ctx, ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(started).To(BeZero())
			Expect(resp.BatchItemFailures).To(HaveLen(4))

			By("running out of time part way through")
			ctx, cancel = context.WithDeadline(context.Background(), t0.Add(time.Minute))
			defer cancel()
			now := t0
			r.Now = func() time.Time { return now }
			reg.Register(reactor.EntityJob, nil, func(context.Context, reactor.Change) error { now = now.Add(28 * time.Second); return nil })
			resp, err = r.Handle(ctx, ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(started).To(Equal(2), "the third record would start 4s before the deadline")
			Expect(resp.BatchItemFailures).To(Equal([]events.DynamoDBBatchItemFailure{
				{ItemIdentifier: fmt.Sprintf("%021d", 3)}, {ItemIdentifier: fmt.Sprintf("%021d", 4)},
			}))
		})

		It("lists a record it can't decode", func() {
			bad := record(2, "j2", 1, "x")
			delete(bad.Change.NewImage, "state")
			ev := events.DynamoDBEvent{Records: []events.DynamoDBEventRecord{record(1, "j1", 1, "x"), bad}}
			resp, err := newReactor(&reactor.Registry{}).Handle(context.Background(), ev)
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(Equal([]events.DynamoDBBatchItemFailure{{ItemIdentifier: fmt.Sprintf("%021d", 2)}}))
		})
	})

	Describe("conditional effects", func() {
		errRefused := errors.New("condition failed")
		refused := func(err error) bool { return errors.Is(err, errRefused) }

		// target is an item whose effect is a write conditioned on the
		// change being newer than what the target has seen.
		type target struct {
			seen    state.Version
			applied int
		}
		effect := func(t *target) reactor.Handler {
			return func(_ context.Context, c reactor.Change) error {
				if c.NewVersion <= t.seen {
					return errRefused
				}
				t.seen = c.NewVersion
				t.applied++
				return nil
			}
		}

		It("applies a redelivered record's effect once and reports success", func() {
			t := &target{}
			reg := &reactor.Registry{}
			reg.Register(reactor.EntityJob, nil, reactor.Conditional(refused, effect(t)))
			ev := events.DynamoDBEvent{Records: []events.DynamoDBEventRecord{record(1, "j1", 4, "x")}}
			for range 2 {
				resp, err := newReactor(reg).Handle(context.Background(), ev)
				Expect(err).NotTo(HaveOccurred())
				Expect(resp.BatchItemFailures).To(BeEmpty())
			}
			Expect(t.applied).To(Equal(1))
		})

		It("skips a record older than its target's state without error", func() {
			t := &target{seen: 7}
			reg := &reactor.Registry{}
			reg.Register(reactor.EntityJob, nil, reactor.Conditional(refused, effect(t)))
			resp, err := newReactor(reg).Handle(context.Background(), events.DynamoDBEvent{
				Records: []events.DynamoDBEventRecord{record(1, "j1", 4, "x")},
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(resp.BatchItemFailures).To(BeEmpty())
			Expect(t.applied).To(BeZero())
			Expect(t.seen).To(Equal(state.Version(7)))
		})

		It("returns an error that isn't a refusal, so the record is retried", func() {
			h := reactor.Conditional(refused, func(context.Context, reactor.Change) error { return errors.New("throttled") })
			Expect(h(context.Background(), reactor.Change{})).To(MatchError("throttled"))
		})
	})
})
