package aws_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// denied are actions no role of the deployment is granted on any
// resource.
var denied = []string{"dynamodb:DeleteTable", "s3:DeleteBucket", "iam:CreateUser", "iam:AttachRolePolicy", "kms:ScheduleKeyDeletion"}

// roleCase is one role of the deployment, by its name after the
// deployment's, with actions its policy omits and, for a function, an
// action it is granted on the table, which shows the simulation reads its
// policy at all.
type roleCase struct {
	suffix string
	omits  []string
	// function roles must exist; the others belong to optional parts of
	// the deployment and are skipped when absent.
	function bool
}

var roleCases = []roleCase{
	{suffix: "edge", function: true, omits: []string{"kms:GenerateMac", "ec2:RunInstances", "ssm:PutParameter", "sqs:SendMessage", "scheduler:CreateSchedule", "dynamodb:Scan"}},
	{suffix: "api", function: true, omits: []string{"ec2:RunInstances", "kms:Sign", "sqs:SendMessage", "s3:DeleteObject"}},
	{suffix: "reactor", function: true, omits: []string{"kms:GenerateMac", "s3:DeleteObject", "iam:CreateRole", "dynamodb:Scan"}},
	{suffix: "scheduler", function: true, omits: []string{"kms:GenerateMac", "ec2:RunInstances", "kms:Sign", "s3:GetObject", "ssm:GetParameter"}},
	{suffix: "timers", function: true, omits: []string{"kms:GenerateMac", "ec2:RunInstances", "kms:Sign", "scheduler:CreateSchedule", "ssm:GetParameter"}},
	{suffix: "compactor", function: true, omits: []string{"kms:GenerateMac", "dynamodb:DeleteItem", "sqs:SendMessage", "kms:Sign", "ssm:GetParameter"}},
	{suffix: "environment", omits: []string{"dynamodb:GetItem", "s3:GetObject", "kms:Sign", "sqs:SendMessage", "ec2:RunInstances"}},
	{suffix: "environment-build", omits: []string{"dynamodb:GetItem", "kms:Sign", "ssm:PutParameter"}},
	{suffix: "timers-scheduler", omits: []string{"dynamodb:GetItem", "s3:GetObject", "kms:Sign", "ec2:RunInstances"}},
	// The workload-identity role whose sessions the edge narrows to one
	// job; prod's names it thresh-stead-jobs (contrib/terraform/prod), which
	// is <name>-jobs. What it may sign depends on session tags a simulation can't
	// supply, which the signing spec proves live, but nothing makes it a
	// reader of the deployment's own state.
	{suffix: "jobs", omits: []string{"dynamodb:GetItem", "ssm:GetParameter", "s3:GetObject", "sqs:SendMessage"}},
}

var _ = Describe("The deployment's IAM roles", Label(testsupport.AWS, testsupport.Dataplane, testsupport.Req(35)), func() {
	var (
		client         *iam.Client
		account, table string
	)

	BeforeEach(func(ctx SpecContext) {
		cfg, err := awsconfig.LoadDefaultConfig(ctx)
		Expect(err).NotTo(HaveOccurred())
		id, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
		if err != nil {
			Fail("reading the caller's account: " + err.Error())
		}
		account = aws.ToString(id.Account)
		table = fmt.Sprintf("arn:aws:dynamodb:%s:%s:table/%s", cfg.Region, account, suite.Table)
		client = iam.NewFromConfig(cfg)
	})

	for _, rc := range roleCases {
		It("refuses the "+rc.suffix+" role what its policy omits", func(ctx SpecContext) {
			name := suite.Table + "-" + rc.suffix
			arn := fmt.Sprintf("arn:aws:iam::%s:role/%s", account, name)
			if _, err := client.GetRole(ctx, &iam.GetRoleInput{RoleName: aws.String(name)}); err != nil {
				var missing *iamtypes.NoSuchEntityException
				if errors.As(err, &missing) && !rc.function {
					Skip("the deployment has no role " + name)
				}
				Fail(fmt.Sprintf("reading the role %s: %v", name, err))
			}
			for action, decision := range simulate(ctx, client, arn, append(append([]string{}, denied...), rc.omits...), "*") {
				Expect(decision).To(Equal(iamtypes.PolicyEvaluationDecisionTypeImplicitDeny), "%s may %s", name, action)
			}
			if rc.function {
				got := simulate(ctx, client, arn, []string{"dynamodb:GetItem"}, table)
				Expect(got["dynamodb:GetItem"]).To(Equal(iamtypes.PolicyEvaluationDecisionTypeAllowed), "%s reads the table, as its policy grants", name)
			}
		}, SpecTimeout(2*time.Minute))
	}
})

// simulate evaluates role's policies for actions on resource, and returns
// each action's decision.
func simulate(ctx context.Context, client *iam.Client, role string, actions []string, resource string) map[string]iamtypes.PolicyEvaluationDecisionType {
	GinkgoHelper()
	out := map[string]iamtypes.PolicyEvaluationDecisionType{}
	p := iam.NewSimulatePrincipalPolicyPaginator(client, &iam.SimulatePrincipalPolicyInput{
		PolicySourceArn: aws.String(role),
		ActionNames:     actions,
		ResourceArns:    []string{resource},
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			Fail(fmt.Sprintf("simulating %s: %v", role, err))
		}
		for _, r := range page.EvaluationResults {
			out[aws.ToString(r.EvalActionName)] = r.EvalDecision
		}
	}
	Expect(out).To(HaveLen(len(actions)), "a decision for every action")
	return out
}
