package aws_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	kmstypes "github.com/aws/aws-sdk-go-v2/service/kms/types"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/creds/oidc"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// deployed is a resource of defs as the deployment names it: its name with
// the deployment's in place of "thresh" (contrib/terraform/modules/data).
func deployed(name string) string { return suite.Table + strings.TrimPrefix(name, "thresh") }

var _ = Describe("The deployment's data plane", Label(testsupport.AWS, testsupport.Dataplane, testsupport.Req(35)), func() {
	var cfg aws.Config

	BeforeEach(func(ctx SpecContext) {
		var err error
		cfg, err = awsconfig.LoadDefaultConfig(ctx)
		Expect(err).NotTo(HaveOccurred())
	})

	It("expires items by the table's TTL attribute and streams its changes as defs describes", func(ctx SpecContext) {
		Expect(provision.CheckTable(ctx, cfg, suite.Table, defs.Thresh)).To(Succeed())
	}, SpecTimeout(time.Minute))

	It("filters the reactor's stream to the entities it handles, so log chunks never invoke it", Label(testsupport.Req(10)), func(ctx SpecContext) {
		m := defs.ReactorStream
		got := mapping(ctx, lambda.NewFromConfig(cfg), deployed("thresh")+"-"+m.Function, ":table/"+suite.Table+"/stream/")
		Expect(aws.ToString(got.State)).To(Equal("Enabled"))
		Expect(aws.ToInt32(got.BatchSize)).To(BeEquivalentTo(m.BatchSize))
		Expect(aws.ToInt32(got.ParallelizationFactor)).To(BeEquivalentTo(m.ParallelizationFactor))
		Expect(aws.ToBool(got.BisectBatchOnFunctionError)).To(Equal(m.BisectBatchOnFunctionError))
		Expect(aws.ToInt32(got.MaximumRetryAttempts)).To(BeEquivalentTo(m.MaximumRetryAttempts))
		Expect(got.FunctionResponseTypes).To(ContainElement(lambdatypes.FunctionResponseTypeReportBatchItemFailures))
		Expect(got.FilterCriteria).NotTo(BeNil())
		var patterns []string
		for _, f := range got.FilterCriteria.Filters {
			patterns = append(patterns, aws.ToString(f.Pattern))
		}
		want := m.FilterCriteria()
		Expect(patterns).To(HaveLen(len(want)))
		for _, w := range want {
			Expect(slices.ContainsFunc(patterns, func(p string) bool { return jsonEqual(p, w) })).To(BeTrue(), "the filter %s", w)
		}
	}, SpecTimeout(time.Minute))

	It("feeds each queue to its function as defs describes", func(ctx SpecContext) {
		client := lambda.NewFromConfig(cfg)
		for _, m := range defs.QueueMappings {
			got := mapping(ctx, client, deployed("thresh")+"-"+m.Function, ":"+deployed(m.Queue))
			Expect(aws.ToString(got.State)).To(Equal("Enabled"), m.Queue)
			Expect(aws.ToInt32(got.BatchSize)).To(BeEquivalentTo(m.BatchSize), m.Queue)
			if m.ReportBatchItemFailures {
				Expect(got.FunctionResponseTypes).To(ContainElement(lambdatypes.FunctionResponseTypeReportBatchItemFailures), m.Queue)
			}
		}
	}, SpecTimeout(time.Minute))

	It("deduplicates and throttles high-throughput FIFO queues per message group", func(ctx SpecContext) {
		client := sqs.NewFromConfig(cfg)
		for _, q := range defs.Queues {
			if !q.HighThroughput {
				continue
			}
			u, err := client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(deployed(q.Name))})
			if err != nil {
				Fail(fmt.Sprintf("finding the queue %s: %v", deployed(q.Name), err))
			}
			attrs, err := client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: u.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{
				sqstypes.QueueAttributeNameDeduplicationScope, sqstypes.QueueAttributeNameFifoThroughputLimit,
			}})
			if err != nil {
				Fail(fmt.Sprintf("reading the queue %s: %v", deployed(q.Name), err))
			}
			Expect(attrs.Attributes).To(HaveKeyWithValue("DeduplicationScope", "messageGroup"), q.Name)
			Expect(attrs.Attributes).To(HaveKeyWithValue("FifoThroughputLimit", "perMessageGroupId"), q.Name)
		}
	}, SpecTimeout(time.Minute))

	It("signs with the deployment's KMS key, and reports the latency", Label(testsupport.Req(26)), func(ctx SpecContext) {
		// 20 signatures cost about $0.00006 (https://aws.amazon.com/kms/pricing/).
		client := kms.NewFromConfig(cfg)
		key := "alias/" + suite.Table + "-signing"
		var took []time.Duration
		for i := range 20 {
			digest := sha256.Sum256(fmt.Appendf(nil, "the aws suite's dataplane spec %d", i))
			start := time.Now()
			_, err := client.Sign(ctx, &kms.SignInput{
				KeyId: aws.String(key), Message: digest[:], MessageType: kmstypes.MessageTypeDigest,
				SigningAlgorithm: kmstypes.SigningAlgorithmSpecEcdsaSha256,
			})
			if err != nil {
				Fail(fmt.Sprintf("signing with %s: %v", key, err))
			}
			took = append(took, time.Since(start))
		}
		slices.Sort(took)
		AddReportEntry("kms sign p50", took[len(took)/2].String())
		AddReportEntry("kms sign max", took[len(took)-1].String())
		Expect(took[len(took)/2]).To(BeNumerically("<", time.Second), "the median signature")
	}, SpecTimeout(time.Minute))

	It("publishes OIDC discovery at an https issuer with no port, whose keys can be read", Label(testsupport.Req(26)), func(ctx SpecContext) {
		get := func(u string, into any) int {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
			Expect(err).NotTo(HaveOccurred())
			resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
			Expect(err).NotTo(HaveOccurred())
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode == http.StatusOK {
				Expect(json.NewDecoder(resp.Body).Decode(into)).To(Succeed())
			}
			return resp.StatusCode
		}
		var discovery struct {
			Issuer  string `json:"issuer"`
			JWKSURI string `json:"jwks_uri"`
		}
		if get(suite.Endpoint+oidc.DiscoveryPath, &discovery) == http.StatusNotFound {
			Skip("the deployment issues no OIDC tokens")
		}
		issuer, err := url.Parse(discovery.Issuer)
		Expect(err).NotTo(HaveOccurred())
		Expect(issuer.Scheme).To(Equal("https"))
		Expect(issuer.Port()).To(BeEmpty())
		var keys struct {
			Keys []map[string]any `json:"keys"`
		}
		Expect(get(discovery.JWKSURI, &keys)).To(Equal(http.StatusOK))
		Expect(keys.Keys).NotTo(BeEmpty())
	}, SpecTimeout(time.Minute))
})

// mapping is the function's event-source mapping whose source ARN contains
// source, such as a queue's ":name" or a table's ":table/name/stream/".
func mapping(ctx SpecContext, client *lambda.Client, function, source string) lambdatypes.EventSourceMappingConfiguration {
	GinkgoHelper()
	var found []lambdatypes.EventSourceMappingConfiguration
	p := lambda.NewListEventSourceMappingsPaginator(client, &lambda.ListEventSourceMappingsInput{FunctionName: aws.String(function)})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			Fail(fmt.Sprintf("listing %s's mappings: %v", function, err))
		}
		for _, m := range page.EventSourceMappings {
			if strings.Contains(aws.ToString(m.EventSourceArn), source) {
				found = append(found, m)
			}
		}
	}
	Expect(found).To(HaveLen(1), "%s's mappings from %s", function, source)
	return found[0]
}

// jsonEqual reports whether a and b are the same JSON value.
func jsonEqual(a, b string) bool {
	var x, y any
	if json.Unmarshal([]byte(a), &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
		return false
	}
	xb, _ := json.Marshal(x)
	yb, _ := json.Marshal(y)
	return string(xb) == string(yb)
}
