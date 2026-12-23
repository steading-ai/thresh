package fleet_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/fleet"
	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("a fleet's client token", Label(testsupport.Unit, testsupport.Req(19), testsupport.Req(20)), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("keys each attempt the backend refused apart, so EC2 doesn't replay an earlier refusal, and keeps an attempt's key however often it is asked", func(ctx SpecContext) {
		var mu sync.Mutex
		var tokens []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer GinkgoRecover()
			Expect(r.ParseForm()).To(Succeed())
			w.Header().Set("Content-Type", "text/xml")
			switch r.PostForm.Get("Action") {
			case "DescribeImages":
				_, _ = w.Write([]byte(`<DescribeImagesResponse><imagesSet><item><imageId>ami-0123456789abcdef0</imageId><rootDeviceName>/dev/sda1</rootDeviceName><creationDate>2026-12-18T00:00:00Z</creationDate></item></imagesSet></DescribeImagesResponse>`))
			case "CreateLaunchTemplate":
				_, _ = w.Write([]byte(`<CreateLaunchTemplateResponse><launchTemplate><launchTemplateName>t</launchTemplateName></launchTemplate></CreateLaunchTemplateResponse>`))
			case "CreateFleet":
				mu.Lock()
				tokens = append(tokens, r.PostForm.Get("ClientToken"))
				mu.Unlock()
				_, _ = w.Write([]byte(`<CreateFleetResponse><errorSet><item><errorCode>InsufficientInstanceCapacity</errorCode><errorMessage>none</errorMessage></item></errorSet></CreateFleetResponse>`))
			}
		}))
		DeferCleanup(srv.Close)
		api := awsec2.New(awsec2.Options{
			Region: "us-east-1", BaseEndpoint: aws.String(srv.URL), HTTPClient: srv.Client(),
			Credentials: credentials.NewStaticCredentialsProvider("k", "s", ""), Retryer: aws.NopRetryer{},
		})
		c := &fleet.Client{EC2: api, Config: fleet.Config{Deployment: "d", SubnetIDs: []string{"subnet-1"}}, Partition: "aws", Region: "us-east-1", Account: "000000000000"}
		env := "01KCZ5Q0X9V7T3M2N8B4R6W1YH"
		for _, attempt := range []int{0, 0, 1, 1, 12} {
			_, errs, err := c.Launch(ctx, ec2.Launch{
				EnvID: env, JobID: "j", Queue: "q", Credential: "/thresh/env/x", Endpoint: "https://edge.example",
				Arch: "arm64", Image: "ami-0123456789abcdef0", Types: []string{"c7g.large"}, DiskGiB: 8, Attempt: attempt,
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(errs).To(ConsistOf(HaveField("Code", "InsufficientInstanceCapacity")))
		}
		Expect(tokens).To(Equal([]string{env, env, env + "-1", env + "-1", env + "-12"}))
		for _, t := range tokens {
			Expect(len(t)).To(BeNumerically("<=", 64))
			Expect(strings.Trim(t, "0123456789ABCDEFGHJKMNPQRSTVWXYZ-")).To(BeEmpty(), "ASCII only")
		}
	})
})
