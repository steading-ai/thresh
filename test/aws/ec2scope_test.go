package aws_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/acquisition"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The instances the ec2scope spec launches: the smallest Graviton type,
// booting the newest Amazon Linux 2023, whose AWS CLI reads the
// parameters.
const (
	scopeInstanceType = ec2types.InstanceTypeT4gNano
	scopeImage        = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
	// scopeTag is the tag the reactor puts on an acquisition token, naming
	// the one instance whose bootstrap identity may read it.
	scopeTag = "thresh:instance-arn"
)

// scopeProbe is each instance's user data. It tries to read both tokens,
// named after the region, every 10 seconds for about eight minutes, and
// prints what it got to the serial console, the only place the bootstrap
// identity can report to. A successful read prints the value's length,
// never the value; a failure its error class, or "error".
const scopeProbe = `#!/bin/bash
exec >/dev/console 2>&1
instance_id() {
  curl -sf -H "X-aws-ec2-metadata-token: $(curl -sfX PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 300')" http://169.254.169.254/latest/meta-data/instance-id
}
read_one() {
  if v=$(aws ssm get-parameter --region "$1" --name "$2" --with-decryption --query Parameter.Value --output text 2>/tmp/err); then
    echo "read:${#v}"
  else
    { grep -oE 'AccessDenied[A-Za-z]*|ParameterNotFound' /tmp/err || echo error; } | head -1
  fi
}
for i in $(seq 1 36); do
  iid=$(instance_id) || iid=unknown
  echo "EC2SCOPE $iid a=$(read_one %[1]s %[2]s) b=$(read_one %[1]s %[3]s)"
  sleep 10
done
poweroff
`

var scopeLine = regexp.MustCompile(`EC2SCOPE (i-[0-9a-f]+) a=(\S+) b=(\S+)`)

var _ = Describe("An EC2 environment's bootstrap identity", Ordered, Label(testsupport.AWS, testsupport.EC2Scope, testsupport.Req(24)), func() {
	var (
		cfg     aws.Config
		ec2c    *ec2.Client
		ssmc    *ssm.Client
		account string
		run     string
		names   [2]string
		values  [2]string
	)

	BeforeAll(func(ctx SpecContext) {
		var err error
		cfg, err = awsconfig.LoadDefaultConfig(ctx)
		Expect(err).NotTo(HaveOccurred())
		ec2c, ssmc = ec2.NewFromConfig(cfg), ssm.NewFromConfig(cfg)
		id, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
		Expect(err).NotTo(HaveOccurred())
		account = aws.ToString(id.Account)

		run = testkit.RunName("thresh-ec2scope")
		for i := range names {
			// The names the reactor gives acquisition tokens, for
			// environments that don't exist.
			names[i] = acquisition.Name(fmt.Sprintf("%s-%c", run, 'a'+i))
			values[i] = fmt.Sprintf("%s-%d-%d", run, i, time.Now().UnixNano())
		}
		DeferCleanup(func(ctx context.Context) {
			_, err := ssmc.DeleteParameters(ctx, &ssm.DeleteParametersInput{Names: names[:]})
			Expect(err).NotTo(HaveOccurred())
		}, NodeTimeout(time.Minute))
		for i := range names {
			_, err := ssmc.PutParameter(ctx, &ssm.PutParameterInput{
				Name: aws.String(names[i]), Value: aws.String(values[i]),
				Type: ssmtypes.ParameterTypeSecureString, Overwrite: aws.Bool(true),
			})
			Expect(err).NotTo(HaveOccurred())
		}
	}, NodeTimeout(2*time.Minute))

	It("reads its own token and is denied another's", func(ctx SpecContext) {
		By("launching two instances with the deployment's own bootstrap profile and security group")
		var launched []string
		subnet, group := environmentNetwork(ctx, ec2c)
		image, err := ssmc.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String(scopeImage)})
		Expect(err).NotTo(HaveOccurred())
		userData := base64.StdEncoding.EncodeToString(fmt.Appendf(nil, scopeProbe, cfg.Region, names[0], names[1]))
		// The cleanup finds the instances by their run's tag, so it also
		// ends any a lost RunInstances response launched.
		DeferCleanup(func(ctx context.Context) {
			found, err := ec2c.DescribeInstances(ctx, &ec2.DescribeInstancesInput{Filters: []ec2types.Filter{
				{Name: aws.String("tag:thresh:probe"), Values: []string{run}},
				{Name: aws.String("instance-state-name"), Values: []string{"pending", "running", "stopping", "stopped", "shutting-down"}},
			}})
			Expect(err).NotTo(HaveOccurred())
			launched := launched
			for _, r := range found.Reservations {
				for _, in := range r.Instances {
					if id := aws.ToString(in.InstanceId); !slices.Contains(launched, id) {
						launched = append(launched, id)
					}
				}
			}
			if len(launched) == 0 {
				return
			}
			_, err = ec2c.TerminateInstances(ctx, &ec2.TerminateInstancesInput{InstanceIds: launched})
			Expect(err).NotTo(HaveOccurred())
			Expect(ec2.NewInstanceTerminatedWaiter(ec2c).Wait(ctx, &ec2.DescribeInstancesInput{InstanceIds: launched}, 5*time.Minute)).To(Succeed())
		}, NodeTimeout(6*time.Minute))
		out, err := ec2c.RunInstances(ctx, &ec2.RunInstancesInput{
			ImageId: image.Parameter.Value, InstanceType: scopeInstanceType,
			MinCount: aws.Int32(2), MaxCount: aws.Int32(2), ClientToken: aws.String(run),
			SubnetId: aws.String(subnet), SecurityGroupIds: []string{group},
			IamInstanceProfile:                &ec2types.IamInstanceProfileSpecification{Name: aws.String(suite.Table + "-environment")},
			MetadataOptions:                   &ec2types.InstanceMetadataOptionsRequest{HttpTokens: ec2types.HttpTokensStateRequired},
			InstanceInitiatedShutdownBehavior: ec2types.ShutdownBehaviorTerminate,
			UserData:                          aws.String(userData),
			TagSpecifications: []ec2types.TagSpecification{{
				ResourceType: ec2types.ResourceTypeInstance,
				Tags:         []ec2types.Tag{{Key: aws.String("thresh:probe"), Value: aws.String(run)}},
			}},
		})
		Expect(err).NotTo(HaveOccurred())
		for _, in := range out.Instances {
			launched = append(launched, aws.ToString(in.InstanceId))
		}
		Expect(launched).To(HaveLen(2))

		By("tagging each token with one instance's ARN, as the reactor does once its fleet answers")
		for i, id := range launched {
			_, err := ssmc.AddTagsToResource(ctx, &ssm.AddTagsToResourceInput{
				ResourceType: ssmtypes.ResourceTypeForTaggingParameter, ResourceId: aws.String(names[i]),
				Tags: []ssmtypes.Tag{{Key: aws.String(scopeTag), Value: aws.String(fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", cfg.Region, account, id))}},
			})
			Expect(err).NotTo(HaveOccurred())
		}

		By("reading what each instance could read from its serial console")
		// Instance i owns token i: it reads it, and is denied the other.
		want := map[string][2]string{
			launched[0]: {"read:" + fmt.Sprint(len(values[0])), "AccessDeniedException"},
			launched[1]: {"AccessDeniedException", "read:" + fmt.Sprint(len(values[1]))},
		}
		// Both in one pass, well within the probe's eight minutes.
		Eventually(func(g Gomega) map[string][2]string {
			got := map[string][2]string{}
			for _, id := range launched {
				console, err := ec2c.GetConsoleOutput(ctx, &ec2.GetConsoleOutputInput{InstanceId: aws.String(id), Latest: aws.Bool(true)})
				g.Expect(err).NotTo(HaveOccurred())
				raw, err := base64.StdEncoding.DecodeString(aws.ToString(console.Output))
				g.Expect(err).NotTo(HaveOccurred())
				lines := scopeLine.FindAllStringSubmatch(string(raw), -1)
				g.Expect(lines).NotTo(BeEmpty(), "%s has printed no probe yet", id)
				last := lines[len(lines)-1]
				g.Expect(last[1]).To(Equal(id))
				got[id] = [2]string{last[2], last[3]}
			}
			return got
		}).WithContext(ctx).WithTimeout(5*time.Minute).WithPolling(20*time.Second).Should(Equal(want), "what each instance read of tokens a and b")
	}, NodeTimeout(10*time.Minute))
})

// environmentNetwork finds the deployment's environment network by the
// names modules/network gives it: a subnet of its VPC, and its egress-only
// security group.
func environmentNetwork(ctx context.Context, c *ec2.Client) (subnet, group string) {
	GinkgoHelper()
	groups, err := c.DescribeSecurityGroups(ctx, &ec2.DescribeSecurityGroupsInput{Filters: []ec2types.Filter{
		{Name: aws.String("group-name"), Values: []string{suite.Table + "-environment"}},
	}})
	Expect(err).NotTo(HaveOccurred())
	Expect(groups.SecurityGroups).To(HaveLen(1), "the deployment declares no environment network: set environment_network = true")
	sg := groups.SecurityGroups[0]
	subnets, err := c.DescribeSubnets(ctx, &ec2.DescribeSubnetsInput{Filters: []ec2types.Filter{
		{Name: aws.String("vpc-id"), Values: []string{aws.ToString(sg.VpcId)}},
	}})
	Expect(err).NotTo(HaveOccurred())
	Expect(subnets.Subnets).NotTo(BeEmpty())
	return aws.ToString(subnets.Subnets[0].SubnetId), aws.ToString(sg.GroupId)
}
