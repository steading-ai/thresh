// Package fleet implements the EC2 backend's API (internal/exec/ec2) with
// EC2 and SSM: instant Spot fleets from one launch template per
// deployment, instances found by their tags, and the acquisition token's
// parameter tagged with the one instance that may read it.
package fleet

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	"github.com/aws/aws-sdk-go-v2/config"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/steading-ai/thresh/internal/exec/ec2"
)

// The tags Thresh puts on an instance. boot.sh reads all but the
// deployment's from the instance metadata service.
const (
	TagDeployment = "thresh:deployment"
	TagEnvID      = "thresh:env-id"
	TagJobID      = "thresh:job-id"
	TagQueue      = "thresh:queue"
	TagCredential = "thresh:bootstrap-credential"
	// TagInstanceARN, on the acquisition token's parameter, names the one
	// instance whose bootstrap identity may read it (docs/security.md
	// "Acquisition token").
	TagInstanceARN = "thresh:instance-arn"
)

// EC2 is the part of the EC2 client the adapter calls.
type EC2 interface {
	CreateFleet(ctx context.Context, in *awsec2.CreateFleetInput, opts ...func(*awsec2.Options)) (*awsec2.CreateFleetOutput, error)
	CreateLaunchTemplate(ctx context.Context, in *awsec2.CreateLaunchTemplateInput, opts ...func(*awsec2.Options)) (*awsec2.CreateLaunchTemplateOutput, error)
	DescribeInstances(ctx context.Context, in *awsec2.DescribeInstancesInput, opts ...func(*awsec2.Options)) (*awsec2.DescribeInstancesOutput, error)
	DescribeImages(ctx context.Context, in *awsec2.DescribeImagesInput, opts ...func(*awsec2.Options)) (*awsec2.DescribeImagesOutput, error)
	TerminateInstances(ctx context.Context, in *awsec2.TerminateInstancesInput, opts ...func(*awsec2.Options)) (*awsec2.TerminateInstancesOutput, error)
}

// SSM is the part of the SSM client the adapter calls.
type SSM interface {
	AddTagsToResource(ctx context.Context, in *ssm.AddTagsToResourceInput, opts ...func(*ssm.Options)) (*ssm.AddTagsToResourceOutput, error)
}

// Config is the deployment's environment network and identity.
type Config struct {
	// Deployment names the deployment's launch templates and tags its
	// instances.
	Deployment string
	// SubnetIDs are the subnets a fleet may launch in.
	SubnetIDs []string
	// SecurityGroupID is the environments' security group.
	SecurityGroupID string
	// InstanceProfileARN is the environments' bootstrap identity.
	InstanceProfileARN string
	// AgentVersion is the agent an environment image must carry, by its
	// thresh:agent-version tag.
	AgentVersion string
}

// Client implements ec2.API.
type Client struct {
	EC2    EC2
	SSM    SSM
	Config Config
	// Partition, Region and Account make an instance's ARN.
	Partition, Region, Account string
	Now                        func() time.Time

	mu        sync.Mutex
	templates map[string]bool
	images    map[string]cachedImage
}

type cachedImage struct {
	image Image
	at    time.Time
}

// ImageTTL is how long the newest environment image is taken as newest.
const ImageTTL = 10 * time.Minute

var _ ec2.API = (*Client)(nil)

// Open returns a client using the AWS SDK's default configuration, which
// honours AWS_ENDPOINT_URL_EC2, _SSM and _STS, and learns the account
// from STS.
func Open(ctx context.Context, c Config) (*Client, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("fleet: AWS configuration: %w", err)
	}
	id, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return nil, fmt.Errorf("fleet: the account: %w", err)
	}
	caller, err := arn.Parse(aws.ToString(id.Arn))
	if err != nil {
		return nil, fmt.Errorf("fleet: the caller's ARN: %w", err)
	}
	return &Client{
		EC2: awsec2.NewFromConfig(cfg), SSM: ssm.NewFromConfig(cfg), Config: c,
		Partition: caller.Partition, Region: cfg.Region, Account: aws.ToString(id.Account),
	}, nil
}

func (c *Client) now() time.Time {
	if c.Now == nil {
		return time.Now()
	}
	return c.Now()
}

// throttled marks an error EC2 throttled.
func throttled(err error) error {
	var api smithy.APIError
	if errors.As(err, &api) && slices.Contains([]string{"RequestLimitExceeded", "Throttling", "ThrottlingException"}, api.ErrorCode()) {
		return &ec2.ThrottledError{Err: err}
	}
	return err
}

// refused returns the launch error of a request EC2 refused as the
// client's fault, 4xx but for throttling: one that asking again won't
// change, such as an authorization a policy denies, which the backend
// then reports on the environment rather than retrying unseen.
func refused(err error) ([]ec2.LaunchError, bool) {
	var api smithy.APIError
	var res *smithyhttp.ResponseError
	if !errors.As(err, &api) || !errors.As(err, &res) {
		return nil, false
	}
	if code := res.HTTPStatusCode(); code < 400 || code > 499 || code == 429 {
		return nil, false
	}
	if _, ok := throttled(err).(*ec2.ThrottledError); ok {
		return nil, false
	}
	return []ec2.LaunchError{{Code: api.ErrorCode(), Message: api.ErrorMessage()}}, true
}

// imageArch is the thresh:arch tag of an environment image built for a
// queue's arch: EC2's name for the architecture.
func imageArch(arch string) string {
	if arch == "amd64" {
		return "x86_64"
	}
	return arch
}

// NoImageError is a queue's image that doesn't exist: an AMI ID EC2
// doesn't know, or, Unbuilt, a name no image built for the arch answers
// yet.
type NoImageError struct {
	Message string
	Unbuilt bool
}

func (e *NoImageError) Error() string { return "fleet: " + e.Message }

// Image is an environment image: its ID, and the device its root volume
// is attached as, which a fleet's override sizes.
type Image struct {
	ID, RootDevice string
}

// Image returns the image name names: the AMI an ami- ID names, or else
// the newest available environment image this account built for arch with
// the configured agent.
func (c *Client) Image(ctx context.Context, name, arch string) (Image, error) {
	key := name
	in := &awsec2.DescribeImagesInput{ImageIds: []string{name}}
	if !strings.HasPrefix(name, "ami-") {
		key = "newest:" + arch
		in = &awsec2.DescribeImagesInput{
			Owners: []string{"self"},
			Filters: []types.Filter{
				{Name: aws.String("tag:thresh:arch"), Values: []string{imageArch(arch)}},
				{Name: aws.String("tag:thresh:agent-version"), Values: []string{c.Config.AgentVersion}},
				{Name: aws.String("state"), Values: []string{"available"}},
			},
		}
	}
	c.mu.Lock()
	cached, ok := c.images[key]
	c.mu.Unlock()
	if ok && c.now().Sub(cached.at) < ImageTTL {
		return cached.image, nil
	}
	out, err := c.EC2.DescribeImages(ctx, in)
	var api smithy.APIError
	if errors.As(err, &api) && strings.HasPrefix(api.ErrorCode(), "InvalidAMIID.") {
		return Image{}, &NoImageError{Message: api.ErrorMessage()}
	}
	if err != nil {
		return Image{}, throttled(fmt.Errorf("fleet: image %s for %s: %w", name, arch, err))
	}
	if len(out.Images) == 0 {
		return Image{}, &NoImageError{Message: fmt.Sprintf("no environment image %s for %s with agent %s", name, arch, c.Config.AgentVersion), Unbuilt: true}
	}
	newest := slices.MaxFunc(out.Images, func(a, b types.Image) int {
		return strings.Compare(aws.ToString(a.CreationDate), aws.ToString(b.CreationDate))
	})
	img := Image{ID: aws.ToString(newest.ImageId), RootDevice: aws.ToString(newest.RootDeviceName)}
	c.mu.Lock()
	if c.images == nil {
		c.images = map[string]cachedImage{}
	}
	c.images[key] = cachedImage{image: img, at: c.now()}
	c.mu.Unlock()
	return img, nil
}

// MaxDeployment is the longest deployment name a launch template's name
// has room for, since the name is also its creation's client token, of
// at most 64 characters
// (https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_CreateLaunchTemplate.html).
const MaxDeployment = 64 - len("-env-") - 12

// templateVersion names what the launch template fixes in code; change it
// with any of the template's fixed settings, so they reach a new template.
const templateVersion = "1"

// template returns the name of the deployment's launch template for
// endpoint, creating it once. Its name carries a digest of what it holds,
// so a changed setting makes a new template and leaves the old to
// instances already running.
func (c *Client) template(ctx context.Context, endpoint string) (string, error) {
	userData := "THRESH_ENDPOINT=" + endpoint + "\n"
	sum := sha256.Sum256([]byte(strings.Join([]string{templateVersion, userData, c.Config.SecurityGroupID, c.Config.InstanceProfileARN, c.Config.Deployment}, "\x00")))
	name := c.Config.Deployment + "-env-" + hex.EncodeToString(sum[:])[:12]
	c.mu.Lock()
	done := c.templates[name]
	c.mu.Unlock()
	if done {
		return name, nil
	}
	_, err := c.EC2.CreateLaunchTemplate(ctx, &awsec2.CreateLaunchTemplateInput{
		LaunchTemplateName: aws.String(name),
		ClientToken:        aws.String(name),
		LaunchTemplateData: &types.RequestLaunchTemplateData{
			SecurityGroupIds:   []string{c.Config.SecurityGroupID},
			IamInstanceProfile: &types.LaunchTemplateIamInstanceProfileSpecificationRequest{Arn: aws.String(c.Config.InstanceProfileARN)},
			// IMDSv2 only, with instance tags, which boot.sh reads; two
			// hops, so a job's containers reach it as a hosted runner's do.
			MetadataOptions: &types.LaunchTemplateInstanceMetadataOptionsRequest{
				HttpTokens:              types.LaunchTemplateHttpTokensStateRequired,
				HttpPutResponseHopLimit: aws.Int32(2),
				HttpEndpoint:            types.LaunchTemplateInstanceMetadataEndpointStateEnabled,
				InstanceMetadataTags:    types.LaunchTemplateInstanceMetadataTagsStateEnabled,
			},
			InstanceInitiatedShutdownBehavior: types.ShutdownBehaviorTerminate,
			UserData:                          aws.String(base64.StdEncoding.EncodeToString([]byte(userData))),
		},
		TagSpecifications: []types.TagSpecification{{
			ResourceType: types.ResourceTypeLaunchTemplate,
			Tags:         []types.Tag{{Key: aws.String(TagDeployment), Value: aws.String(c.Config.Deployment)}},
		}},
	})
	var api smithy.APIError
	if err != nil && (!errors.As(err, &api) || api.ErrorCode() != "InvalidLaunchTemplateName.AlreadyExistsException") {
		return "", throttled(fmt.Errorf("fleet: launch template %s: %w", name, err))
	}
	c.mu.Lock()
	if c.templates == nil {
		c.templates = map[string]bool{}
	}
	c.templates[name] = true
	c.mu.Unlock()
	return name, nil
}

// Launch implements ec2.API with an instant fleet of one Spot instance,
// price-capacity-optimized across every type and subnet, whose client
// token is the environment's ID.
func (c *Client) Launch(ctx context.Context, l ec2.Launch) (string, []ec2.LaunchError, error) {
	image, err := c.Image(ctx, l.Image, l.Arch)
	var none *NoImageError
	if errors.As(err, &none) {
		code := "InvalidAMIID.NotFound" // as the fleet would refuse it
		if none.Unbuilt {
			code = ec2.NoImageBuilt
		}
		return "", []ec2.LaunchError{{Code: code, Message: none.Message}}, nil
	}
	if errs, ok := refused(err); ok {
		return "", errs, nil
	}
	if err != nil {
		return "", nil, err
	}
	template, err := c.template(ctx, l.Endpoint)
	if errs, ok := refused(err); ok {
		return "", errs, nil
	}
	if err != nil {
		return "", nil, err
	}
	var overrides []types.FleetLaunchTemplateOverridesRequest
	for _, t := range l.Types {
		for _, subnet := range c.Config.SubnetIDs {
			overrides = append(overrides, types.FleetLaunchTemplateOverridesRequest{
				InstanceType: types.InstanceType(t),
				SubnetId:     aws.String(subnet),
				ImageId:      aws.String(image.ID),
				BlockDeviceMappings: []types.FleetBlockDeviceMappingRequest{{
					// The image's own root device, so the volume resizes it
					// rather than adding a second.
					DeviceName: aws.String(image.RootDevice),
					Ebs: &types.FleetEbsBlockDeviceRequest{
						VolumeSize: aws.Int32(int32(l.DiskGiB)), VolumeType: types.VolumeTypeGp3,
						DeleteOnTermination: aws.Bool(true), Encrypted: aws.Bool(true),
					},
				}},
			})
		}
	}
	tags := []types.Tag{
		{Key: aws.String(TagDeployment), Value: aws.String(c.Config.Deployment)},
		{Key: aws.String(TagEnvID), Value: aws.String(l.EnvID)},
		{Key: aws.String(TagJobID), Value: aws.String(l.JobID)},
		{Key: aws.String(TagQueue), Value: aws.String(l.Queue)},
		{Key: aws.String(TagCredential), Value: aws.String(l.Credential)},
		{Key: aws.String("Name"), Value: aws.String("thresh-" + l.EnvID)},
	}
	out, err := c.EC2.CreateFleet(ctx, &awsec2.CreateFleetInput{
		Type:        types.FleetTypeInstant,
		ClientToken: aws.String(ClientToken(l.EnvID, l.Attempt)),
		LaunchTemplateConfigs: []types.FleetLaunchTemplateConfigRequest{{
			LaunchTemplateSpecification: &types.FleetLaunchTemplateSpecificationRequest{
				LaunchTemplateName: aws.String(template), Version: aws.String("$Latest"),
			},
			Overrides: overrides,
		}},
		TargetCapacitySpecification: &types.TargetCapacitySpecificationRequest{
			TotalTargetCapacity:       aws.Int32(1),
			DefaultTargetCapacityType: types.DefaultTargetCapacityTypeSpot,
		},
		SpotOptions: &types.SpotOptionsRequest{
			AllocationStrategy: types.SpotAllocationStrategyPriceCapacityOptimized,
		},
		TagSpecifications: []types.TagSpecification{{ResourceType: types.ResourceTypeInstance, Tags: tags}},
	})
	if errs, ok := refused(err); ok {
		return "", errs, nil
	}
	if err != nil {
		return "", nil, throttled(fmt.Errorf("fleet: %s: %w", l.EnvID, err))
	}
	for _, i := range out.Instances {
		if len(i.InstanceIds) > 0 {
			return i.InstanceIds[0], nil, nil
		}
	}
	errs := make([]ec2.LaunchError, 0, len(out.Errors))
	for _, e := range out.Errors {
		errs = append(errs, ec2.LaunchError{Code: aws.ToString(e.ErrorCode), Message: aws.ToString(e.ErrorMessage)})
	}
	return "", errs, nil
}

// ClientToken is the CreateFleet client token of attempt of environment
// envID: the environment's ID for its first attempt, and the ID and the
// attempt after it. EC2 answers a request repeating a completed one's
// token with the first answer, an instant fleet's capacity errors
// included
// (https://docs.aws.amazon.com/ec2/latest/devguide/ec2-api-idempotency.html),
// so each attempt the backend refused needs its own token, and the same
// attempt delivered again keeps its token and launches nothing more. A
// token is at most 64 ASCII characters; an environment ID is a 26-character
// ULID.
func ClientToken(envID string, attempt int) string {
	if attempt == 0 {
		return envID
	}
	return fmt.Sprintf("%s-%d", envID, attempt)
}

// instance is the ec2.Instance i describes.
func instance(i types.Instance) ec2.Instance {
	out := ec2.Instance{ID: aws.ToString(i.InstanceId)}
	if i.State != nil {
		out.State = string(i.State.Name)
	}
	for _, t := range i.Tags {
		if aws.ToString(t.Key) == TagEnvID {
			out.EnvID = aws.ToString(t.Value)
		}
	}
	return out
}

// Instances implements ec2.API.
func (c *Client) Instances(ctx context.Context, envID string) ([]ec2.Instance, error) {
	var out []ec2.Instance
	p := awsec2.NewDescribeInstancesPaginator(c.EC2, &awsec2.DescribeInstancesInput{Filters: []types.Filter{
		{Name: aws.String("tag:" + TagEnvID), Values: []string{envID}},
		{Name: aws.String("tag:" + TagDeployment), Values: []string{c.Config.Deployment}},
	}})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, throttled(fmt.Errorf("fleet: instances of %s: %w", envID, err))
		}
		for _, r := range page.Reservations {
			for _, i := range r.Instances {
				out = append(out, instance(i))
			}
		}
	}
	return out, nil
}

// Instance implements ec2.API. An instance of another deployment is
// reported without its environment.
func (c *Client) Instance(ctx context.Context, id string) (ec2.Instance, bool, error) {
	out, err := c.EC2.DescribeInstances(ctx, &awsec2.DescribeInstancesInput{InstanceIds: []string{id}})
	var api smithy.APIError
	if errors.As(err, &api) && api.ErrorCode() == "InvalidInstanceID.NotFound" {
		return ec2.Instance{}, false, nil
	}
	if err != nil {
		return ec2.Instance{}, false, throttled(fmt.Errorf("fleet: instance %s: %w", id, err))
	}
	var found []types.Instance
	for _, r := range out.Reservations {
		found = append(found, r.Instances...)
	}
	if len(found) == 0 {
		return ec2.Instance{}, false, nil
	}
	got := instance(found[0])
	if !slices.ContainsFunc(found[0].Tags, func(t types.Tag) bool {
		return aws.ToString(t.Key) == TagDeployment && aws.ToString(t.Value) == c.Config.Deployment
	}) {
		got.EnvID = ""
	}
	return got, true, nil
}

// Terminate implements ec2.API.
func (c *Client) Terminate(ctx context.Context, ids []string) error {
	_, err := c.EC2.TerminateInstances(ctx, &awsec2.TerminateInstancesInput{InstanceIds: ids})
	var api smithy.APIError
	if errors.As(err, &api) && api.ErrorCode() == "InvalidInstanceID.NotFound" {
		return nil
	}
	if err != nil {
		return throttled(fmt.Errorf("fleet: terminate %v: %w", ids, err))
	}
	return nil
}

// InstanceARN is the ARN of the instance id.
func (c *Client) InstanceARN(id string) string {
	return arn.ARN{Partition: c.Partition, Service: "ec2", Region: c.Region, AccountID: c.Account, Resource: "instance/" + id}.String()
}

// Bind implements ec2.API.
func (c *Client) Bind(ctx context.Context, credential, instanceID string) error {
	_, err := c.SSM.AddTagsToResource(ctx, &ssm.AddTagsToResourceInput{
		ResourceType: ssmtypes.ResourceTypeForTaggingParameter,
		ResourceId:   aws.String(credential),
		Tags:         []ssmtypes.Tag{{Key: aws.String(TagInstanceARN), Value: aws.String(c.InstanceARN(instanceID))}},
	})
	if err != nil {
		return throttled(fmt.Errorf("fleet: let %s read %s: %w", instanceID, credential, err))
	}
	return nil
}
