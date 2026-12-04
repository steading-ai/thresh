package ids_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("ULIDs", Label(testsupport.Unit, testsupport.Req(12), testsupport.Op("job.acquire")), func() {
	It("writes 26 Crockford base32 characters", func() {
		Expect(ids.ULID(time.Now())).To(MatchRegexp(`^[0-7][0-9A-HJKMNP-TV-Z]{25}$`))
	})

	It("encodes the time in the first ten characters, as the spec's example does", func() {
		// https://github.com/ulid/spec: 01ARZ3NDEK is 1469922850259 ms.
		Expect(ids.ULID(time.UnixMilli(1469922850259))[:10]).To(Equal("01ARZ3NDEK"))
	})

	It("sorts ULIDs of later milliseconds after earlier ones, and doesn't repeat", func() {
		t := time.UnixMilli(1_800_000_000_000)
		a, b := ids.ULID(t), ids.ULID(t.Add(time.Millisecond))
		Expect(a < b).To(BeTrue())
		Expect(ids.ULID(t)).NotTo(Equal(ids.ULID(t)))
	})

	It("reads back the millisecond a ULID was made for, and nothing from what isn't one", func() {
		t := time.UnixMilli(1_800_000_000_123).UTC()
		got, ok := ids.Time(ids.ULID(t))
		Expect(ok).To(BeTrue())
		Expect(got).To(Equal(t))
		for _, bad := range []string{"", "web", "8ZZZZZZZZZZZZZZZZZZZZZZZZZ", "01ARZ3NDEKTSV4RRFFQ69G5FAU"} {
			_, ok := ids.Time(bad)
			Expect(ok).To(BeFalse(), bad)
		}
	})
})
