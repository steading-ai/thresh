package sqs_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.yaml.in/yaml/v3"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
	shim "github.com/steading-ai/thresh/internal/shim/sqs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("the SQS event-source shim", Label(testsupport.Unit, testsupport.Req(20), testsupport.Req(34)), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	newShim := func(q *queue, f *function, reportFailures bool) *shim.Shim {
		cfg := shim.Defaults()
		cfg.Queue, cfg.FunctionName, cfg.FunctionURLs = q.name, "fn", []string{"http://fn"}
		cfg.BatchSize, cfg.ReportBatchItemFailures, cfg.WaitTime = 10, reportFailures, 0
		return shim.New(cfg, q, f, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}

	It("deletes the messages the function handled, and leaves one it names in BatchItemFailures for the queue to deliver again", func(ctx SpecContext) {
		q := newQueue("a", "b", "c")
		f := &function{respond: failing("b")}
		s := newShim(q, f, true)
		n, err := s.Once(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(Equal(3))
		Expect(q.remaining()).To(Equal([]string{"m2"}))

		q.expire()
		f.respond = failing()
		n, err = s.Once(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(Equal(1))
		Expect(f.events[1].Records).To(HaveLen(1))
		Expect(f.events[1].Records[0].MessageId).To(Equal("m2"))
		Expect(q.received["m2"]).To(Equal(2))
		Expect(q.remaining()).To(BeEmpty())
		Expect(s.Invocations()).To(Equal(int64(2)))
	})

	It("deletes the whole batch when the mapping doesn't report batch item failures", func(ctx SpecContext) {
		q := newQueue("a", "b")
		_, err := newShim(q, &function{respond: failing("b")}, false).Once(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(q.remaining()).To(BeEmpty())
	})

	DescribeTable("leaves the whole batch on the queue",
		func(ctx SpecContext, respond func(events.SQSEvent) ([]byte, error)) {
			q := newQueue("a", "b")
			_, err := newShim(q, &function{respond: respond}, true).Once(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(q.remaining()).To(ConsistOf("m1", "m2"))
		},
		Entry("when the function errs", func(events.SQSEvent) ([]byte, error) {
			return []byte(`{"errorType":"Boom","errorMessage":"no"}`), nil
		}),
		Entry("when the invocation fails", func(events.SQSEvent) ([]byte, error) {
			return nil, errors.New("connection refused")
		}),
		Entry("when a failure names no message in the batch", func(events.SQSEvent) ([]byte, error) {
			return []byte(`{"batchItemFailures":[{"itemIdentifier":"nope"}]}`), nil
		}),
		Entry("when a failure's identifier is empty", func(events.SQSEvent) ([]byte, error) {
			return []byte(`{"batchItemFailures":[{"itemIdentifier":""}]}`), nil
		}),
		Entry("when a failure's identifier is null", func(events.SQSEvent) ([]byte, error) {
			return []byte(`{"batchItemFailures":[{"itemIdentifier":null}]}`), nil
		}),
		Entry("when the response isn't JSON", func(events.SQSEvent) ([]byte, error) {
			return []byte(`not json`), nil
		}),
	)

	DescribeTable("deletes the whole batch for a response naming no failures",
		func(ctx SpecContext, response string) {
			q := newQueue("a", "b")
			_, err := newShim(q, &function{respond: func(events.SQSEvent) ([]byte, error) { return []byte(response), nil }}, true).Once(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(q.remaining()).To(BeEmpty())
		},
		Entry("null", `null`),
		Entry("an empty body", ``),
		Entry("an empty object", `{}`),
		Entry("an empty list", `{"batchItemFailures":[]}`),
		Entry("a null list", `{"batchItemFailures":null}`),
	)

	It("finishes a receive in flight when stopped, and releases what it received without invoking the function", func(ctx SpecContext) {
		q := newQueue("a", "b")
		f := &function{respond: failing()}
		s := newShim(q, f, true)
		stopping, stop := context.WithCancel(ctx)
		q.onReceive = stop
		n, err := s.Once(stopping)
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(Equal(2))
		Expect(f.events).To(BeEmpty())
		Expect(q.visibleIDs()).To(ConsistOf("m1", "m2"), "visible at once, not after their visibility timeout")
	})

	It("leaves a batch it invoked the function with to its visibility timeout, even when stopping, as the function may still run it", func(ctx SpecContext) {
		q := newQueue("a")
		stopping, stop := context.WithCancel(ctx)
		f := &function{respond: func(events.SQSEvent) ([]byte, error) { stop(); return nil, errors.New("connection reset") }}
		_, err := newShim(q, f, true).Once(stopping)
		Expect(err).NotTo(HaveOccurred())
		Expect(q.visibleIDs()).To(BeEmpty())
		Expect(q.remaining()).To(ConsistOf("m1"))
	})

	It("returns a failed delete, and the messages stay for the queue to deliver again", func(ctx SpecContext) {
		q := newQueue("a")
		q.deleteErr = errors.New("throttled")
		_, err := newShim(q, &function{respond: failing()}, true).Once(ctx)
		Expect(err).To(MatchError("throttled"))
		Expect(q.remaining()).To(ConsistOf("m1"))
	})

	It("sends the event Lambda sends, and doesn't invoke the function for an empty receive", func(ctx SpecContext) {
		q := newQueue(`{"job_id":"j"}`)
		f := &function{respond: failing()}
		s := newShim(q, f, true)
		_, err := s.Once(ctx)
		Expect(err).NotTo(HaveOccurred())
		r := f.events[0].Records[0]
		Expect(r.EventSource).To(Equal("aws:sqs"))
		Expect(r.EventSourceARN).To(Equal("arn:aws:sqs:us-east-1:000000000000:work"))
		Expect(r.Body).To(Equal(`{"job_id":"j"}`))
		Expect(r.ReceiptHandle).NotTo(BeEmpty())
		Expect(r.Attributes).To(HaveKeyWithValue("ApproximateReceiveCount", "1"))

		n, err := s.Once(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(n).To(BeZero())
		Expect(s.Invocations()).To(Equal(int64(1)))
	})

	It("serves how many times it has invoked the function", func(ctx SpecContext) {
		q := newQueue("a")
		s := newShim(q, &function{respond: failing()}, true)
		_, err := s.Once(ctx)
		Expect(err).NotTo(HaveOccurred())
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/invocations", nil))
		Expect(rec.Code).To(Equal(http.StatusOK))
		Expect(rec.Body.String()).To(Equal("1"))
		rec = httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ping", nil))
		Expect(rec.Code).To(Equal(http.StatusOK))
	})

	It("waits for a queue the stack hasn't created yet, until it is stopped", func(ctx SpecContext) {
		q := newQueue()
		s := newShim(q, &function{respond: failing()}, true)
		q.name = "created-later"
		stop, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		defer cancel()
		Expect(s.Run(stop)).To(Succeed())
		Expect(stop.Err()).To(MatchError(context.DeadlineExceeded))
	})

	Describe("settings", func() {
		It("reads the environment", func() {
			env := map[string]string{
				"EVENT_SOURCE_QUEUE": "q", "FUNCTION_NAME": "fn", "FUNCTION_URL": "http://p-fn-{n}:8080/x", "FUNCTION_REPLICAS": "2",
				"BATCH_SIZE": "3", "FUNCTION_RESPONSE_TYPES": "ReportBatchItemFailures", "SHIM_WAIT_TIME_SECONDS": "1", "AWS_REGION": "eu-west-1", "SHIM_LISTEN": ":9000",
			}
			cfg, err := shim.FromEnv(func(k string) string { return env[k] })
			Expect(err).NotTo(HaveOccurred())
			Expect(cfg).To(Equal(shim.Config{
				Queue: "q", FunctionName: "fn", FunctionURLs: []string{"http://p-fn-1:8080/x", "http://p-fn-2:8080/x"},
				BatchSize: 3, ReportBatchItemFailures: true, Region: "eu-west-1", WaitTime: time.Second, Listen: ":9000",
			}))
		})

		DescribeTable("refuses what it can't honour",
			func(key, value, want string) {
				env := map[string]string{"EVENT_SOURCE_QUEUE": "q", "FUNCTION_URL": "http://fn"}
				env[key] = value
				_, err := shim.FromEnv(func(k string) string { return env[k] })
				Expect(err).To(MatchError(ContainSubstring(want)))
			},
			Entry("a batch over 10", "BATCH_SIZE", "11", "batch size 11"),
			Entry("a batch that isn't a number", "BATCH_SIZE", "ten", `BATCH_SIZE="ten": not an integer`),
			Entry("an unknown response type", "FUNCTION_RESPONSE_TYPES", "Everything", `unknown response type "Everything"`),
			Entry("a long poll over 20 seconds", "SHIM_WAIT_TIME_SECONDS", "21", "wait time 21s"),
			Entry("no queue", "EVENT_SOURCE_QUEUE", "", "no queue"),
			Entry("no function", "FUNCTION_URL", "", "no function"),
		)

		DescribeTable("compose.yaml gives each shim its mapping's settings, one URL per function replica, on the emulator image",
			// pool is the service running the function's replicas the shim
			// invokes, and replicas their count: the function's LocalReplicas
			// when pool is the function's own service.
			func(function, pool, service string, replicas int, m defs.QueueMapping) {
				data, err := os.ReadFile("../../../compose.yaml")
				Expect(err).NotTo(HaveOccurred())
				var doc struct {
					Services map[string]struct {
						Image       string            `yaml:"image"`
						Environment map[string]string `yaml:"environment"`
						Deploy      struct {
							Replicas int `yaml:"replicas"`
						} `yaml:"deploy"`
					} `yaml:"services"`
				}
				Expect(yaml.Unmarshal(data, &doc)).To(Succeed())
				Expect(doc.Services).To(HaveKey(pool))
				Expect(doc.Services).To(HaveKey(service))
				Expect(doc.Services[pool].Image).To(Equal(devstack.RIEImage))
				Expect(doc.Services[service].Image).To(Equal(devstack.RIEImage))
				Expect(m.Function).To(Equal(function))
				if pool == function {
					for _, f := range defs.Functions {
						if f.Name == function {
							replicas = f.LocalReplicas
						}
					}
				}
				Expect(max(doc.Services[pool].Deploy.Replicas, 1)).To(Equal(replicas))
				if m.MaximumConcurrency > 0 {
					Expect(replicas).To(BeNumerically("<=", m.MaximumConcurrency))
				}

				env := doc.Services[service].Environment
				got, err := shim.FromEnv(func(k string) string {
					if k == "AWS_REGION" {
						return env[k]
					}
					return strings.ReplaceAll(env[k], "${COMPOSE_PROJECT_NAME}", "p")
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(got.FunctionURLs).To(HaveLen(replicas))
				Expect(got.FunctionURLs[0]).To(HavePrefix("http://p-" + pool + "-1:8080/"))
				want := shim.FromMapping(m)
				Expect(got.WaitTime).To(Equal(5*time.Second), "a long poll that finishes within Compose's stop grace")
				want.WaitTime = got.WaitTime
				got.FunctionURLs = nil
				Expect(got).To(Equal(want))
			},
			Entry("the compactor's", "compactor", "compactor", "shim-sqs-compactor", 0, defs.LogCompactionQueue),
			Entry("the scheduler's", "scheduler", "scheduler", "shim-sqs-scheduler", 0, defs.SchedulingQueue),
			Entry("the scheduler's dead letters'", "scheduler", "scheduler", "shim-sqs-scheduler-dlq", 0, defs.SchedulingDeadLetters),
			Entry("the timers function's", "timers", "timers", "shim-sqs-timers", 0, defs.TimersQueue),
			Entry("the reactor's event-log writer's", "reactor", "reactor-events", "shim-sqs-events", 4, defs.EventLogQueue),
		)
	})
})
