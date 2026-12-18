package fleet_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/fleet"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// recorder keeps the last fleet request it passes on.
type recorder struct {
	*awsec2.Client
	fleets *awsec2.CreateFleetInput
}

func (r recorder) CreateFleet(ctx context.Context, in *awsec2.CreateFleetInput, opts ...func(*awsec2.Options)) (*awsec2.CreateFleetOutput, error) {
	*r.fleets = *in
	return r.Client.CreateFleet(ctx, in, opts...)
}

func suffix() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// What Moto can't show, and test/aws does: that the instant fleet honours
// its client token, chooses among the overrides by price and capacity,
// and launches Spot; that the instance profile, metadata options and
// root volume reach the instance; and EC2's events.
var _ = Describe("EC2 fleets and instances, in Moto", Ordered, Label(testsupport.Integration, testsupport.Req(4)), func() {
	var (
		ec2c     *awsec2.Client
		ssmc     *ssm.Client
		client   *fleet.Client
		images   []string
		launched awsec2.CreateFleetInput
	)

	BeforeAll(func(ctx SpecContext) {
		endpoints := stack.Use(ctx)
		cfg := aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}
		// Moto serves EC2 beside SSM.
		ec2c = awsec2.NewFromConfig(cfg, func(o *awsec2.Options) { o.BaseEndpoint = aws.String(endpoints.SSM) })
		ssmc = ssm.NewFromConfig(cfg, func(o *ssm.Options) { o.BaseEndpoint = aws.String(endpoints.SSM) })

		vpc, err := ec2c.CreateVpc(ctx, &awsec2.CreateVpcInput{CidrBlock: aws.String("10.9.0.0/16")})
		Expect(err).NotTo(HaveOccurred())
		subnet, err := ec2c.CreateSubnet(ctx, &awsec2.CreateSubnetInput{VpcId: vpc.Vpc.VpcId, CidrBlock: aws.String("10.9.1.0/24")})
		Expect(err).NotTo(HaveOccurred())
		sg, err := ec2c.CreateSecurityGroup(ctx, &awsec2.CreateSecurityGroupInput{
			GroupName: aws.String("thresh-env-" + suffix()), Description: aws.String("environments"), VpcId: vpc.Vpc.VpcId,
		})
		Expect(err).NotTo(HaveOccurred())
		// Two environment images for arm64, the second newer, and one for
		// another agent.
		for i, version := range []string{"4.15.0", "4.15.0", "4.14.0"} {
			img, err := ec2c.RegisterImage(ctx, &awsec2.RegisterImageInput{
				Name: aws.String("thresh-env-" + suffix()), Architecture: types.ArchitectureValuesArm64,
				RootDeviceName: aws.String("/dev/sda1"),
			})
			Expect(err).NotTo(HaveOccurred(), "image %d", i)
			// Moto drops RegisterImage's tag specifications.
			_, err = ec2c.CreateTags(ctx, &awsec2.CreateTagsInput{Resources: []string{aws.ToString(img.ImageId)}, Tags: []types.Tag{
				{Key: aws.String("thresh:arch"), Value: aws.String("arm64")},
				{Key: aws.String("thresh:agent-version"), Value: aws.String(version)},
			}})
			Expect(err).NotTo(HaveOccurred())
			images = append(images, aws.ToString(img.ImageId))
			time.Sleep(1100 * time.Millisecond) // CreationDate has whole seconds.
		}
		client = &fleet.Client{
			EC2: recorder{Client: ec2c, fleets: &launched}, SSM: ssmc, Partition: "aws", Region: devstack.Region, Account: "123456789012",
			Config: fleet.Config{
				Deployment: "it-" + suffix(), SubnetIDs: []string{aws.ToString(subnet.Subnet.SubnetId)},
				SecurityGroupID: aws.ToString(sg.GroupId), AgentVersion: "4.15.0",
				InstanceProfileARN: "arn:aws:iam::123456789012:instance-profile/thresh-environment",
			},
		}
	})

	It("chooses the newest environment image of the arch and agent, or the one named", func(ctx SpecContext) {
		img, err := client.Image(ctx, "latest", "arm64")
		Expect(err).NotTo(HaveOccurred())
		Expect(img).To(Equal(fleet.Image{ID: images[1], RootDevice: "/dev/sda1"}))
		img, err = client.Image(ctx, images[2], "arm64")
		Expect(err).NotTo(HaveOccurred())
		Expect(img.ID).To(Equal(images[2]))
		_, err = client.Image(ctx, "latest", "amd64")
		Expect(err).To(MatchError(ContainSubstring("no environment image latest for amd64")))
	})

	It("answers a queue whose image doesn't exist as a fleet that launched nothing", func(ctx SpecContext) {
		for _, l := range []struct{ image, arch, code string }{{"latest", "amd64", ec2.NoImageBuilt}, {"ami-0123456789abcdef0", "arm64", "InvalidAMIID.NotFound"}} {
			id, errs, err := client.Launch(ctx, ec2.Launch{
				EnvID: "01MISSING" + l.arch, JobID: "j", Queue: "q", Credential: "/thresh/env/x",
				Endpoint: "https://edge.example", Arch: l.arch, Image: l.image, Types: []string{"c7g.large"}, DiskGiB: 8,
			})
			Expect(err).NotTo(HaveOccurred(), l.image)
			Expect(id).To(BeEmpty(), l.image)
			Expect(errs).To(ConsistOf(HaveField("Code", l.code)), l.image)
		}
	})

	It("launches a tagged instance, finds it by its environment, lets it read its token, and terminates it", func(ctx SpecContext) {
		env := "env-" + suffix()
		credential := "/thresh/env/" + env + "/acquisition-token"
		_, err := ssmc.PutParameter(ctx, &ssm.PutParameterInput{Name: aws.String(credential), Value: aws.String("token"), Type: ssmtypes.ParameterTypeSecureString})
		Expect(err).NotTo(HaveOccurred())

		id, errs, err := client.Launch(ctx, ec2.Launch{
			EnvID: env, JobID: "job-1", Queue: "default", Credential: credential, Endpoint: "https://ci.example.com",
			Arch: "arm64", Image: "latest", Types: []string{"c7g.large", "m7g.large"}, DiskGiB: 50,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(errs).To(BeEmpty())
		Expect(id).To(HavePrefix("i-"))

		got, err := ec2c.DescribeInstances(ctx, &awsec2.DescribeInstancesInput{InstanceIds: []string{id}})
		Expect(err).NotTo(HaveOccurred())
		inst := got.Reservations[0].Instances[0]
		Expect(aws.ToString(inst.ImageId)).To(Equal(images[1]))
		Expect(launched.LaunchTemplateConfigs[0].Overrides).NotTo(BeEmpty())
		for _, o := range launched.LaunchTemplateConfigs[0].Overrides {
			Expect(o.BlockDeviceMappings).To(ConsistOf(HaveField("DeviceName", HaveValue(Equal("/dev/sda1")))), "the image's own root device, resized")
			Expect(aws.ToInt32(o.BlockDeviceMappings[0].Ebs.VolumeSize)).To(Equal(int32(50)))
		}
		tags := map[string]string{}
		for _, t := range inst.Tags {
			tags[aws.ToString(t.Key)] = aws.ToString(t.Value)
		}
		Expect(tags).To(HaveKeyWithValue(fleet.TagEnvID, env))
		Expect(tags).To(HaveKeyWithValue(fleet.TagJobID, "job-1"))
		Expect(tags).To(HaveKeyWithValue(fleet.TagQueue, "default"))
		Expect(tags).To(HaveKeyWithValue(fleet.TagCredential, credential))
		Expect(tags).To(HaveKeyWithValue(fleet.TagDeployment, client.Config.Deployment))

		found, err := client.Instances(ctx, env)
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(ConsistOf(HaveField("ID", id)))
		Expect(found[0].EnvID).To(Equal(env))
		one, ok, err := client.Instance(ctx, id)
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(one.EnvID).To(Equal(env))

		Expect(client.Bind(ctx, credential, id)).To(Succeed())
		ptags, err := ssmc.ListTagsForResource(ctx, &ssm.ListTagsForResourceInput{ResourceType: ssmtypes.ResourceTypeForTaggingParameter, ResourceId: aws.String(credential)})
		Expect(err).NotTo(HaveOccurred())
		Expect(ptags.TagList).To(ContainElement(And(
			HaveField("Key", HaveValue(Equal(fleet.TagInstanceARN))),
			HaveField("Value", HaveValue(Equal("arn:aws:ec2:us-east-1:123456789012:instance/"+id))),
		)))

		Expect(client.Terminate(ctx, []string{id})).To(Succeed())
		Expect(client.Terminate(ctx, []string{id})).To(Succeed(), "again")
		found, err = client.Instances(ctx, env)
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(ConsistOf(HaveField("State", BeElementOf("shutting-down", "terminated"))))
	})

	It("makes the deployment's launch template once", func(ctx SpecContext) {
		for range 2 {
			_, _, err := client.Launch(ctx, ec2.Launch{
				EnvID: "env-" + suffix(), Credential: "/thresh/env/x/acquisition-token", Endpoint: "https://other.example.com",
				Arch: "arm64", Image: images[2], Types: []string{"c7g.large"}, DiskGiB: 8,
			})
			Expect(err).NotTo(HaveOccurred())
		}
		out, err := ec2c.DescribeLaunchTemplates(ctx, &awsec2.DescribeLaunchTemplatesInput{Filters: []types.Filter{
			{Name: aws.String("tag:" + fleet.TagDeployment), Values: []string{client.Config.Deployment}},
		}})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.LaunchTemplates).To(HaveLen(2), "one for each endpoint")
	})

	It("reports an instance EC2 doesn't know as unknown", func(ctx SpecContext) {
		_, ok, err := client.Instance(ctx, "i-0123456789abcdef0")
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
	})
})
