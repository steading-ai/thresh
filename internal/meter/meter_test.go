package meter_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/meter"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Meter", Label(testsupport.Unit, testsupport.Req(36)), func() {
	It("totals the calls counted against the context that carries it, read and written apart", func() {
		ctx, m := meter.Start(context.Background())
		meter.Read(ctx, 1)
		meter.Write(ctx, 2.5)
		meter.Read(ctx, 0.5)
		Expect(m.CapacityUnits()).To(Equal(4.0))
		Expect(m.ReadUnits()).To(Equal(1.5))
		Expect(m.WriteUnits()).To(Equal(2.5))
		Expect(m.Calls()).To(Equal(3))
	})

	It("ignores a call counted against a context without a meter", func() {
		meter.Read(context.Background(), 1)
		meter.Write(context.Background(), 1)
	})

	It("logs each invocation with its function, its capacity and its error", func() {
		var buf bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&buf, nil))
		h := meter.Invocation(log.InfoContext, "reactor", func(ctx context.Context, n int) (int, error) {
			meter.Write(ctx, float64(n))
			return n, errors.New("partial")
		})
		res, err := h(context.Background(), 3)
		Expect(res).To(Equal(3))
		Expect(err).To(MatchError("partial"))
		var line map[string]any
		Expect(json.Unmarshal(buf.Bytes(), &line)).To(Succeed())
		Expect(line).To(And(HaveKeyWithValue("msg", "invocation"), HaveKeyWithValue("function", "reactor"),
			HaveKeyWithValue("dynamodb_calls", 1.0), HaveKeyWithValue("capacity_units", 3.0), HaveKeyWithValue("read_units", 0.0), HaveKeyWithValue("write_units", 3.0), HaveKeyWithValue("error", "partial"), HaveKey("duration_ms")))
	})
})
