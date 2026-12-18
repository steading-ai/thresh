package fleet_test

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/fleet"
	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// ec2Refusing answers every EC2 request with status and code, in EC2's
// error document
// (https://docs.aws.amazon.com/AWSEC2/latest/APIReference/errors-overview.html).
func ec2Refusing(status int, code string) *awsec2.Client {
	GinkgoHelper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/xml")
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Response><Errors><Error><Code>%s</Code><Message>refused by the stand-in</Message></Error></Errors><RequestID>r</RequestID></Response>`, code)
	}))
	DeferCleanup(srv.Close)
	return awsec2.New(awsec2.Options{
		Region: "us-east-1", BaseEndpoint: aws.String(srv.URL), HTTPClient: srv.Client(),
		Credentials: credentials.NewStaticCredentialsProvider("k", "s", ""),
		Retryer:     aws.NopRetryer{},
	})
}

var _ = Describe("a launch EC2 refuses", Label(testsupport.Unit, testsupport.Req(4)), func() {
	launch := ec2.Launch{
		EnvID: "01REFUSED", JobID: "j", Queue: "q", Credential: "/thresh/env/x", Endpoint: "https://edge.example",
		Arch: "arm64", Image: "ami-0123456789abcdef0", Types: []string{"c7g.large"}, DiskGiB: 8,
	}
	client := func(api *awsec2.Client) *fleet.Client {
		return &fleet.Client{EC2: api, Config: fleet.Config{Deployment: "d", SubnetIDs: []string{"subnet-1"}}, Partition: "aws", Region: "us-east-1", Account: "000000000000"}
	}

	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("answers a refusal that asking again won't change as a fleet that launched nothing, with EC2's reason", func(ctx SpecContext) {
		id, errs, err := client(ec2Refusing(http.StatusForbidden, "UnauthorizedOperation")).Launch(ctx, launch)
		Expect(err).NotTo(HaveOccurred())
		Expect(id).To(BeEmpty())
		Expect(errs).To(ConsistOf(ec2.LaunchError{Code: "UnauthorizedOperation", Message: "refused by the stand-in"}))
	})

	DescribeTable("answers an error asking again may cure as an error",
		func(ctx SpecContext, status int, code string, throttledToo bool) {
			_, errs, err := client(ec2Refusing(status, code)).Launch(ctx, launch)
			Expect(errs).To(BeEmpty())
			Expect(err).To(HaveOccurred())
			var t *ec2.ThrottledError
			Expect(fmt.Sprint(err)).To(ContainSubstring(code))
			Expect(errors.As(err, &t)).To(Equal(throttledToo))
		},
		Entry("EC2 failing", http.StatusServiceUnavailable, "Unavailable", false),
		Entry("EC2 throttling", http.StatusServiceUnavailable, "RequestLimitExceeded", true),
	)
})
