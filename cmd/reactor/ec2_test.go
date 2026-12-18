package main

import (
	"bufio"
	"os"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec/ec2"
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

	It("drops EC2's events when the deployment runs no EC2 backend", func(ctx SpecContext) {
		f := &function{}
		_, err := f.Invoke(ctx, []byte(`{"Records":[{"eventSource":"aws:sqs","messageId":"m1","body":"{}"}]}`))
		Expect(err).NotTo(HaveOccurred(), "an SQS batch with no EC2 backend drops its messages")
	})

	It("pins the agent images/agent/VERSIONS pins", func() {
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
