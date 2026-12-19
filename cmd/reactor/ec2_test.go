package main

import (
	"bufio"
	"context"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/observe/observetest"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("EC2's events, as the reactor receives them", Label(testsupport.Unit, testsupport.Req(4)), func() {
	at := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	DescribeTable("reads EventBridge's events of EC2's",
		func(body string, want ec2.Notice, ok bool) {
			got, read := notice([]byte(body))
			Expect(read).To(Equal(ok))
			Expect(got).To(Equal(want))
		},
		Entry("a state change",
			`{"source":"aws.ec2","detail-type":"EC2 Instance State-change Notification","time":"2026-12-18T12:00:00Z","detail":{"instance-id":"i-1","state":"running"}}`,
			ec2.Notice{InstanceID: "i-1", State: "running", At: at}, true),
		Entry("a Spot interruption warning",
			`{"source":"aws.ec2","detail-type":"EC2 Spot Instance Interruption Warning","time":"2026-12-18T12:00:00Z","detail":{"instance-id":"i-1","instance-action":"terminate"}}`,
			ec2.Notice{InstanceID: "i-1", Interruption: true, At: at}, true),
		Entry("another service's", `{"source":"aws.s3","detail-type":"Object Created","detail":{"instance-id":"i-1"}}`, ec2.Notice{}, false),
		Entry("another of EC2's", `{"source":"aws.ec2","detail-type":"EBS Snapshot Notification","detail":{"instance-id":"i-1"}}`, ec2.Notice{}, false),
		Entry("no JSON", `not json`, ec2.Notice{}, false),
	)

	// arn is the ARN of the queue named name, and source a record's
	// fields naming it.
	arn := func(name string) string { return "arn:aws:sqs:us-east-1:000000000000:" + name }
	source := func(name string) string { return `"eventSource":"aws:sqs","eventSourceARN":"` + arn(name) + `"` }

	It("drops EC2's events when the deployment runs no EC2 backend", func(ctx SpecContext) {
		f := &function{}
		f.eventsQueue, f.ec2Queue = consumedQueues("http://sqs/000000000000/thresh-events.fifo")
		out, err := f.Invoke(ctx, []byte(`{"Records":[{`+source("thresh-ec2-events")+`,"messageId":"m1","body":"{}"}]}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(Equal(events.SQSEventResponse{}), "an SQS batch with no EC2 backend drops its messages")
	})

	DescribeTable("hands each queue's messages to its handler by the queue's name, under the deployment's prefix",
		func(eventsURL, eventsQueue, ec2Queue string) {
			ctx := context.Background()
			evs := observetest.NewEvents()
			f := &function{eventLog: &handlers.EventLog{Log: evs.Log, Logger: slog.New(slog.DiscardHandler)}}
			f.eventsQueue, f.ec2Queue = consumedQueues(eventsURL)
			Expect(f.eventsQueue).To(Equal(eventsQueue))
			Expect(f.ec2Queue).To(Equal(ec2Queue))

			body := strconv.Quote(`{"pipeline_id":"P","build_id":"B","kind":"build","subject_id":"B","state":"running","version":2}`)
			out, err := f.Invoke(ctx, []byte(`{"Records":[{`+source(eventsQueue)+`,"messageId":"m1","attributes":{"MessageGroupId":"P"},"body":`+body+`}]}`))
			Expect(err).NotTo(HaveOccurred())
			Expect(out).To(Equal(events.SQSEventResponse{}))
			p, err := evs.Read(ctx, "P", "", 10)
			Expect(err).NotTo(HaveOccurred())
			Expect(p.Events).To(HaveExactElements(And(HaveField("Sequence", uint64(1)), HaveField("SubjectID", "B"))))

			By("dropping the EC2 events queue's message, with no EC2 backend")
			out, err = f.Invoke(ctx, []byte(`{"Records":[{`+source(ec2Queue)+`,"messageId":"m2","body":"{}"}]}`))
			Expect(err).NotTo(HaveOccurred())
			Expect(out).To(Equal(events.SQSEventResponse{}))

			By("reporting the messages of a queue it doesn't consume, so they aren't lost")
			for _, other := range []string{"thresh-events.fifo", "thresh-ec2-events", "elsewhere-events.fifo"} {
				if other == eventsQueue || other == ec2Queue {
					continue
				}
				out, err = f.Invoke(ctx, []byte(`{"Records":[{`+source(other)+`,"messageId":"m3","body":"{}"},{`+source(other)+`,"messageId":"m4","body":"{}"}]}`))
				Expect(err).NotTo(HaveOccurred())
				Expect(out).To(Equal(events.SQSEventResponse{BatchItemFailures: []events.SQSBatchItemFailure{{ItemIdentifier: "m3"}, {ItemIdentifier: "m4"}}}), other)
			}
			p, err = evs.Read(ctx, "P", "", 10)
			Expect(err).NotTo(HaveOccurred())
			Expect(p.Events).To(HaveLen(1))
		},
		Entry("as defs names them", "http://sqs:9324/000000000000/thresh-events.fifo", "thresh-events.fifo", "thresh-ec2-events"),
		Entry("renamed by a deployment", "https://sqs.us-east-1.amazonaws.com/000000000000/thresh-stead-events.fifo", "thresh-stead-events.fifo", "thresh-stead-ec2-events"),
	)

	It("asks for again only the messages whose event it couldn't report", func(ctx SpecContext) {
		var reported []exec.Event
		b := ec2.New(ec2.Config{API: instances{"i-ours": "env-1", "i-theirs": ""}, Limits: ec2.DefaultLimits, Report: func(_ context.Context, ev exec.Event) error {
			reported = append(reported, ev)
			return nil
		}}, exec.SinkFunc(func(exec.Event) {}))
		f := &function{ec2: b}
		f.eventsQueue, f.ec2Queue = consumedQueues("https://sqs.us-east-1.amazonaws.com/000000000000/thresh-stead-events.fifo")
		body := func(id string) string {
			return strconv.Quote(`{"source":"aws.ec2","detail-type":"EC2 Instance State-change Notification","time":"2026-12-18T12:00:00Z","detail":{"instance-id":"` + id + `","state":"running"}}`)
		}
		out, err := f.Invoke(ctx, []byte(`{"Records":[`+
			`{`+source("thresh-stead-ec2-events")+`,"messageId":"m1","body":`+body("i-ours")+`},`+
			`{`+source("thresh-stead-ec2-events")+`,"messageId":"m2","body":`+body("i-theirs")+`},`+
			`{`+source("thresh-stead-ec2-events")+`,"messageId":"m3","body":`+body("i-unknown")+`},`+
			`{`+source("thresh-stead-ec2-events")+`,"messageId":"m4","body":"not json"}]}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(Equal(events.SQSEventResponse{BatchItemFailures: []events.SQSBatchItemFailure{{ItemIdentifier: "m3"}}}))
		Expect(reported).To(ConsistOf(And(HaveField("EnvID", "env-1"), HaveField("Kind", exec.Running), HaveField("Ref", "i-ours"))))
	})

	It("launches images of the agent images/agent/VERSIONS pins", func() {
		f, err := os.Open("../../images/agent/VERSIONS")
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = f.Close() }()
		s := bufio.NewScanner(f)
		var version string
		for s.Scan() {
			if v, ok := strings.CutPrefix(s.Text(), "AGENT_VERSION="); ok {
				version = strings.Trim(v, `"`)
			}
		}
		Expect(version).To(Equal(AgentVersion))
	})
})

// instances is an EC2 that describes the instances it maps to their
// environments, and knows no other.
type instances map[string]string

func (m instances) Launch(context.Context, ec2.Launch) (string, []ec2.LaunchError, error) {
	return "", nil, nil
}

func (m instances) Instances(context.Context, string) ([]ec2.Instance, error) { return nil, nil }

func (m instances) Instance(_ context.Context, id string) (ec2.Instance, bool, error) {
	env, ok := m[id]
	return ec2.Instance{ID: id, EnvID: env, State: "running"}, ok, nil
}

func (m instances) Terminate(context.Context, []string) error { return nil }

func (m instances) Bind(context.Context, string, string) error { return nil }
