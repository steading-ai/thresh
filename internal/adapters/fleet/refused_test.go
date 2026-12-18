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

// refusal is the status and code an EC2 stand-in answers an action with.
type refusal struct {
	status int
	code   string
}

// ec2Refusing is EC2 refusing the actions refusals names, in EC2's error
// document
// (https://docs.aws.amazon.com/AWSEC2/latest/APIReference/errors-overview.html),
// and answering the image lookup and the template's creation the rest of
// the time; a fleet it isn't told to refuse it refuses as unexpected.
func ec2Refusing(refusals map[string]refusal) *awsec2.Client {
	GinkgoHelper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer GinkgoRecover()
		Expect(r.ParseForm()).To(Succeed())
		action := r.PostForm.Get("Action")
		w.Header().Set("Content-Type", "text/xml")
		if f, ok := refusals[action]; ok {
			w.WriteHeader(f.status)
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Response><Errors><Error><Code>%s</Code><Message>refused by the stand-in</Message></Error></Errors><RequestID>r</RequestID></Response>`, f.code)
			return
		}
		switch action {
		case "DescribeImages":
			_, _ = fmt.Fprint(w, `<DescribeImagesResponse><imagesSet><item><imageId>ami-0123456789abcdef0</imageId><rootDeviceName>/dev/sda1</rootDeviceName><creationDate>2026-12-18T00:00:00Z</creationDate></item></imagesSet></DescribeImagesResponse>`)
		case "CreateLaunchTemplate":
			_, _ = fmt.Fprint(w, `<CreateLaunchTemplateResponse><launchTemplate><launchTemplateName>t</launchTemplateName></launchTemplate></CreateLaunchTemplateResponse>`)
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprintf(w, `<Response><Errors><Error><Code>Unexpected</Code><Message>%s</Message></Error></Errors></Response>`, action)
		}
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

	DescribeTable("answers a refusal that asking again won't change as a fleet that launched nothing, with EC2's reason",
		func(ctx SpecContext, action, code string) {
			id, errs, err := client(ec2Refusing(map[string]refusal{action: {http.StatusForbidden, code}})).Launch(ctx, launch)
			Expect(err).NotTo(HaveOccurred())
			Expect(id).To(BeEmpty())
			Expect(errs).To(ConsistOf(ec2.LaunchError{Code: code, Message: "refused by the stand-in"}))
		},
		Entry("the fleet, which a policy denies", "CreateFleet", "UnauthorizedOperation"),
		Entry("the launch template", "CreateLaunchTemplate", "UnauthorizedOperation"),
		Entry("the image lookup", "DescribeImages", "UnauthorizedOperation"),
	)

	It("passes a capacity code refused with a 4xx through, for the backend to wait on", func(ctx SpecContext) {
		_, errs, err := client(ec2Refusing(map[string]refusal{"CreateFleet": {http.StatusBadRequest, "VcpuLimitExceeded"}})).Launch(ctx, launch)
		Expect(err).NotTo(HaveOccurred())
		Expect(errs).To(ConsistOf(HaveField("Code", "VcpuLimitExceeded")))
	})

	DescribeTable("answers an error asking again may cure as an error",
		func(ctx SpecContext, status int, code string, throttledToo bool) {
			_, errs, err := client(ec2Refusing(map[string]refusal{"CreateFleet": {status, code}})).Launch(ctx, launch)
			Expect(errs).To(BeEmpty())
			Expect(err).To(HaveOccurred())
			var t *ec2.ThrottledError
			Expect(fmt.Sprint(err)).To(ContainSubstring(code))
			Expect(errors.As(err, &t)).To(Equal(throttledToo))
		},
		Entry("EC2 failing", http.StatusServiceUnavailable, "Unavailable", false),
		Entry("EC2 throttling, with a 503", http.StatusServiceUnavailable, "RequestLimitExceeded", true),
		Entry("EC2 throttling, with a 400", http.StatusBadRequest, "RequestLimitExceeded", true),
		Entry("too many requests, whatever the code", http.StatusTooManyRequests, "SlowDown", false),
	)
})
