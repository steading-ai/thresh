package exec_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/fake"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Bucket", Label(testsupport.Unit, testsupport.Req(19)), func() {
	var clock *fake.Clock
	BeforeEach(func() { clock = fake.NewClock(time.Unix(0, 0)) })

	It("allows a burst, then says how long until the next token", func() {
		b := exec.NewBucket(exec.Limits{Rate: 2, Burst: 3}, clock.Now)
		for range 3 {
			ok, _ := b.Take()
			Expect(ok).To(BeTrue())
		}
		ok, wait := b.Take()
		Expect(ok).To(BeFalse())
		Expect(wait).To(Equal(500 * time.Millisecond))

		clock.Advance(250 * time.Millisecond)
		ok, wait = b.Take()
		Expect(ok).To(BeFalse())
		Expect(wait).To(Equal(250 * time.Millisecond))

		clock.Advance(250 * time.Millisecond)
		ok, _ = b.Take()
		Expect(ok).To(BeTrue())
	})

	It("refills nothing when the clock steps backwards and returns", func() {
		b := exec.NewBucket(exec.Limits{Rate: 1, Burst: 2}, clock.Now)
		for range 2 {
			ok, _ := b.Take()
			Expect(ok).To(BeTrue())
		}
		clock.Advance(-10 * time.Second)
		ok, _ := b.Take()
		Expect(ok).To(BeFalse())
		clock.Advance(10 * time.Second)
		ok, wait := b.Take()
		Expect(ok).To(BeFalse())
		Expect(wait).To(Equal(time.Second))
	})

	It("takes a burst below 1 as 1", func() {
		b := exec.NewBucket(exec.Limits{Rate: 1}, clock.Now)
		ok, _ := b.Take()
		Expect(ok).To(BeTrue())
		ok, wait := b.Take()
		Expect(ok).To(BeFalse())
		Expect(wait).To(Equal(time.Second))
	})

	It("reports a negative wait when it never refills", func() {
		b := exec.NewBucket(exec.Limits{Burst: 1}, clock.Now)
		ok, _ := b.Take()
		Expect(ok).To(BeTrue())
		clock.Advance(time.Hour)
		ok, wait := b.Take()
		Expect(ok).To(BeFalse())
		Expect(wait).To(BeNumerically("<", 0))
	})

	It("refills no further than its burst", func() {
		b := exec.NewBucket(exec.Limits{Rate: 1000, Burst: 2}, clock.Now)
		clock.Advance(time.Hour)
		for range 2 {
			ok, _ := b.Take()
			Expect(ok).To(BeTrue())
		}
		ok, _ := b.Take()
		Expect(ok).To(BeFalse())
	})
})

var _ = Describe("CapacityError", Label(testsupport.Unit, testsupport.Req(19)), func() {
	It("says whether waiting helps", func() {
		Expect((&exec.CapacityError{Retryable: true, RetryAfter: time.Second, Reason: "throttled"}).Error()).
			To(Equal("exec: no capacity, retry after 1s: throttled"))
		Expect((&exec.CapacityError{Reason: "template exceeds quota"}).Error()).
			To(Equal("exec: no capacity: template exceeds quota"))
	})
})
