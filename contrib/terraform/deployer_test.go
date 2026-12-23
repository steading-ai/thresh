package terraform_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// deployerNeeds names, for each resource and data source type the module
// declares, the actions creating, reading and destroying it call, as
// traced in the pinned provider. A type the module adds fails the spec
// until it has an entry here, and so until deployer-policy.json is weighed
// against it. The spec holds the policy to this list; the sandbox's apply
// shows whether the list is all the provider calls.
var deployerNeeds = map[string][]string{
	"aws_dynamodb_table": {
		"dynamodb:CreateTable", "dynamodb:DescribeTable", "dynamodb:UpdateTable", "dynamodb:DeleteTable",
		"dynamodb:DescribeTimeToLive", "dynamodb:UpdateTimeToLive",
		"dynamodb:DescribeContinuousBackups", "dynamodb:UpdateContinuousBackups",
		"dynamodb:ListTagsOfResource", "dynamodb:TagResource",
	},
	"aws_s3_bucket":                                      {"s3:CreateBucket", "s3:ListBucket", "s3:DeleteBucket", "s3:PutBucketTagging", "s3:GetBucketTagging"},
	"aws_s3_bucket_public_access_block":                  {"s3:PutBucketPublicAccessBlock", "s3:GetBucketPublicAccessBlock"},
	"aws_s3_bucket_ownership_controls":                   {"s3:PutBucketOwnershipControls", "s3:GetBucketOwnershipControls"},
	"aws_s3_bucket_server_side_encryption_configuration": {"s3:PutEncryptionConfiguration", "s3:GetEncryptionConfiguration"},
	"aws_s3_bucket_lifecycle_configuration":              {"s3:PutLifecycleConfiguration", "s3:GetLifecycleConfiguration"},
	"aws_sqs_queue":                                      {"sqs:CreateQueue", "sqs:GetQueueAttributes", "sqs:SetQueueAttributes", "sqs:DeleteQueue", "sqs:TagQueue", "sqs:ListQueueTags"},
	"aws_sqs_queue_redrive_policy":                       {"sqs:SetQueueAttributes", "sqs:GetQueueAttributes"},
	"aws_kms_key":                                        {"kms:CreateKey", "kms:DescribeKey", "kms:GetKeyPolicy", "kms:GetKeyRotationStatus", "kms:ListResourceTags", "kms:TagResource", "kms:ScheduleKeyDeletion"},
	"aws_kms_alias":                                      {"kms:CreateAlias", "kms:ListAliases", "kms:UpdateAlias", "kms:DeleteAlias"},
	"aws_scheduler_schedule_group":                       {"scheduler:CreateScheduleGroup", "scheduler:GetScheduleGroup", "scheduler:DeleteScheduleGroup", "scheduler:ListTagsForResource", "scheduler:DeleteSchedule"},
	"aws_iam_role":                                       {"iam:CreateRole", "iam:GetRole", "iam:UpdateAssumeRolePolicy", "iam:TagRole", "iam:ListRoleTags", "iam:ListRolePolicies", "iam:ListAttachedRolePolicies", "iam:ListInstanceProfilesForRole", "iam:DeleteRole"},
	"aws_iam_role_policy":                                {"iam:PutRolePolicy", "iam:GetRolePolicy", "iam:DeleteRolePolicy"},
	"aws_lambda_function":                                {"lambda:CreateFunction", "lambda:GetFunction", "lambda:UpdateFunctionCode", "lambda:UpdateFunctionConfiguration", "lambda:PutFunctionConcurrency", "lambda:DeleteFunctionConcurrency", "lambda:ListVersionsByFunction", "lambda:TagResource", "lambda:DeleteFunction", "iam:PassRole"},
	"aws_lambda_permission":                              {"lambda:AddPermission", "lambda:GetPolicy", "lambda:RemovePermission"},
	"aws_lambda_event_source_mapping":                    {"lambda:CreateEventSourceMapping", "lambda:GetEventSourceMapping", "lambda:UpdateEventSourceMapping", "lambda:DeleteEventSourceMapping"},
	"aws_cloudwatch_metric_alarm":                        {"cloudwatch:PutMetricAlarm", "cloudwatch:DescribeAlarms", "cloudwatch:ListTagsForResource", "cloudwatch:TagResource", "cloudwatch:DeleteAlarms"},
	"aws_sns_topic":                                      {"sns:CreateTopic", "sns:GetTopicAttributes", "sns:SetTopicAttributes", "sns:ListTagsForResource", "sns:TagResource", "sns:DeleteTopic"},
	"aws_sns_topic_subscription":                         {"sns:Subscribe", "sns:GetSubscriptionAttributes", "sns:SetSubscriptionAttributes", "sns:ListSubscriptionsByTopic", "sns:Unsubscribe"},
	"aws_cloudwatch_log_group":                           {"logs:CreateLogGroup", "logs:DescribeLogGroups", "logs:PutRetentionPolicy", "logs:ListTagsForResource", "logs:TagResource", "logs:DeleteLogGroup"},
	"aws_apigatewayv2_api":                               {"apigateway:POST", "apigateway:GET", "apigateway:PATCH", "apigateway:DELETE", "apigateway:TagResource"},
	"aws_apigatewayv2_integration":                       {"apigateway:POST", "apigateway:GET", "apigateway:PATCH", "apigateway:DELETE"},
	"aws_apigatewayv2_route":                             {"apigateway:POST", "apigateway:GET", "apigateway:PATCH", "apigateway:DELETE"},
	"aws_apigatewayv2_stage":                             {"apigateway:POST", "apigateway:GET", "apigateway:PATCH", "apigateway:DELETE", "apigateway:TagResource"},
	"aws_apigatewayv2_domain_name":                       {"apigateway:POST", "apigateway:GET", "apigateway:PATCH", "apigateway:DELETE", "apigateway:TagResource", "iam:CreateServiceLinkedRole"},
	"aws_apigatewayv2_api_mapping":                       {"apigateway:POST", "apigateway:GET", "apigateway:PATCH", "apigateway:DELETE"},
	"aws_api_gateway_rest_api":                           {"apigateway:POST", "apigateway:GET", "apigateway:PUT", "apigateway:PATCH", "apigateway:DELETE"},
	"aws_api_gateway_resource":                           {"apigateway:POST", "apigateway:GET", "apigateway:PATCH", "apigateway:DELETE"},
	"aws_api_gateway_method":                             {"apigateway:PUT", "apigateway:GET", "apigateway:PATCH", "apigateway:DELETE"},
	"aws_api_gateway_integration":                        {"apigateway:PUT", "apigateway:GET", "apigateway:PATCH", "apigateway:DELETE"},
	"aws_api_gateway_deployment":                         {"apigateway:POST", "apigateway:GET", "apigateway:DELETE"},
	"aws_api_gateway_stage":                              {"apigateway:POST", "apigateway:GET", "apigateway:PATCH", "apigateway:DELETE"},
	"aws_acm_certificate":                                {"acm:RequestCertificate", "acm:DescribeCertificate", "acm:ListTagsForCertificate", "acm:AddTagsToCertificate", "acm:DeleteCertificate"},
	"aws_acm_certificate_validation":                     {"acm:DescribeCertificate"},
	"aws_route53_record":                                 {"route53:ChangeResourceRecordSets", "route53:ListResourceRecordSets", "route53:GetHostedZone", "route53:GetChange"},
	"aws_caller_identity":                                {"sts:GetCallerIdentity"},
	"aws_ami":                                            {"ec2:DescribeImages"},
	"aws_s3_object":                                      {"s3:PutObject", "s3:GetObject", "s3:GetObjectTagging", "s3:ListBucketVersions", "s3:DeleteObject", "s3:DeleteObjectVersion"},
	"aws_imagebuilder_component":                         {"imagebuilder:CreateComponent", "imagebuilder:GetComponent", "imagebuilder:DeleteComponent", "imagebuilder:TagResource", "imagebuilder:ListTagsForResource"},
	"aws_imagebuilder_image_recipe":                      {"imagebuilder:CreateImageRecipe", "imagebuilder:GetImageRecipe", "imagebuilder:DeleteImageRecipe"},
	"aws_imagebuilder_infrastructure_configuration":      {"imagebuilder:CreateInfrastructureConfiguration", "imagebuilder:GetInfrastructureConfiguration", "imagebuilder:UpdateInfrastructureConfiguration", "imagebuilder:DeleteInfrastructureConfiguration", "iam:PassRole", "iam:GetInstanceProfile", "iam:CreateServiceLinkedRole"},
	"aws_imagebuilder_distribution_configuration":        {"imagebuilder:CreateDistributionConfiguration", "imagebuilder:GetDistributionConfiguration", "imagebuilder:UpdateDistributionConfiguration", "imagebuilder:DeleteDistributionConfiguration"},
	"aws_imagebuilder_image_pipeline":                    {"imagebuilder:CreateImagePipeline", "imagebuilder:GetImagePipeline", "imagebuilder:UpdateImagePipeline", "imagebuilder:DeleteImagePipeline"},
	"aws_iam_role_policy_attachment":                     {"iam:AttachRolePolicy", "iam:DetachRolePolicy", "iam:ListAttachedRolePolicies"},
	"aws_iam_instance_profile":                           {"iam:CreateInstanceProfile", "iam:GetInstanceProfile", "iam:AddRoleToInstanceProfile", "iam:RemoveRoleFromInstanceProfile", "iam:DeleteInstanceProfile", "iam:TagInstanceProfile"},
	"aws_region":                                         {},
	"aws_partition":                                      {},
	"aws_cloudwatch_event_rule":                          {"events:PutRule", "events:DescribeRule", "events:DeleteRule", "events:TagResource", "events:ListTagsForResource"},
	"aws_cloudwatch_event_target":                        {"events:PutTargets", "events:ListTargetsByRule", "events:RemoveTargets"},
	"aws_sqs_queue_policy":                               {"sqs:SetQueueAttributes", "sqs:GetQueueAttributes"},
	"aws_iam_policy_document":                            {},
	"aws_availability_zones":                             {"ec2:DescribeAvailabilityZones"},
	"aws_vpc":                                            {"ec2:CreateVpc", "ec2:DescribeVpcs", "ec2:DescribeVpcAttribute", "ec2:ModifyVpcAttribute", "ec2:CreateTags", "ec2:DeleteVpc"},
	"aws_default_security_group":                         {"ec2:DescribeSecurityGroups", "ec2:RevokeSecurityGroupIngress", "ec2:RevokeSecurityGroupEgress", "ec2:CreateTags"},
	"aws_internet_gateway":                               {"ec2:CreateInternetGateway", "ec2:AttachInternetGateway", "ec2:DescribeInternetGateways", "ec2:DetachInternetGateway", "ec2:DeleteInternetGateway", "ec2:CreateTags"},
	"aws_route_table":                                    {"ec2:CreateRouteTable", "ec2:DescribeRouteTables", "ec2:DeleteRouteTable", "ec2:CreateTags"},
	"aws_route":                                          {"ec2:CreateRoute", "ec2:ReplaceRoute", "ec2:DescribeRouteTables", "ec2:DeleteRoute"},
	"aws_subnet":                                         {"ec2:CreateSubnet", "ec2:DescribeSubnets", "ec2:ModifySubnetAttribute", "ec2:DeleteSubnet", "ec2:DescribeNetworkInterfaces", "ec2:CreateTags"},
	"aws_route_table_association":                        {"ec2:AssociateRouteTable", "ec2:DescribeRouteTables", "ec2:DisassociateRouteTable"},
	"aws_security_group":                                 {"ec2:CreateSecurityGroup", "ec2:DescribeSecurityGroups", "ec2:RevokeSecurityGroupEgress", "ec2:DeleteSecurityGroup", "ec2:CreateTags"},
	"aws_vpc_security_group_egress_rule":                 {"ec2:AuthorizeSecurityGroupEgress", "ec2:DescribeSecurityGroupRules", "ec2:ModifySecurityGroupRules", "ec2:RevokeSecurityGroupEgress"},
}

// allows reports whether a policy element's pattern covers value, with
// IAM's wildcards, where * matches any characters, / included, and ? one,
// and case-insensitive matching.
func allows(pattern, value string) bool {
	re := "(?i)^" + strings.NewReplacer(`\*`, ".*", `\?`, ".").Replace(regexp.QuoteMeta(pattern)) + "$"
	return regexp.MustCompile(re).MatchString(value)
}

var _ = Describe("the deployer policy", Label(testsupport.Unit, "docs", testsupport.Req(24)), func() {
	var policy []statement

	BeforeEach(func() {
		b, err := os.ReadFile("deployer-policy.json")
		Expect(err).NotTo(HaveOccurred())
		var p struct{ Statement []statement }
		Expect(json.Unmarshal(b, &p)).To(Succeed())
		policy = p.Statement
	})

	It("covers every resource and data source type the module declares", func() {
		declared := regexp.MustCompile(`(?m)^(?:resource|data) "([a-z0-9_]+)"`)
		types := map[string]string{}
		Expect(filepath.WalkDir(".", func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || filepath.Ext(p) != ".tf" {
				return err
			}
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			for _, m := range declared.FindAllStringSubmatch(string(b), -1) {
				types[m[1]] = p
			}
			return nil
		})).To(Succeed())
		Expect(types).NotTo(BeEmpty())
		for t, file := range types {
			needs, ok := deployerNeeds[t]
			Expect(ok).To(BeTrue(), "%s declares %s, which deployerNeeds doesn't weigh against deployer-policy.json", file, t)
			for _, action := range needs {
				Expect(slices.ContainsFunc(policy, func(s statement) bool {
					return s.Effect == "Allow" && slices.ContainsFunc(s.Action, func(p string) bool { return allows(p, action) })
				})).To(BeTrue(), "%s needs %s, which deployer-policy.json doesn't allow", t, action)
			}
		}
		for t := range deployerNeeds {
			Expect(types).To(HaveKey(t), "deployerNeeds weighs %s, which the module no longer declares", t)
		}
	})

	// threshctl -aws token and seed reach the table through internal/store,
	// so the deployer may make every item operation it calls, on the
	// deployment's tables alone.
	It("allows every item operation internal/store calls, on tables named thresh*", func() {
		call := regexp.MustCompile(`\.(GetItem|BatchGetItem|PutItem|UpdateItem|DeleteItem|BatchWriteItem|Query|Scan|TransactWriteItems|TransactGetItems|ExecuteStatement)\(`)
		files, err := filepath.Glob("../../internal/store/*.go")
		Expect(err).NotTo(HaveOccurred())
		ops := map[string]bool{}
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			b, err := os.ReadFile(f)
			Expect(err).NotTo(HaveOccurred())
			for _, m := range call.FindAllStringSubmatch(string(b), -1) {
				ops[m[1]] = true
			}
		}
		Expect(ops).To(HaveKey("TransactWriteItems"))
		i := slices.IndexFunc(policy, func(s statement) bool { return s.Sid == "Bootstrap" })
		Expect(i).To(BeNumerically(">=", 0))
		Expect(policy[i].Resource).To(ConsistOf("arn:aws:dynamodb:*:*:table/thresh*", "arn:aws:dynamodb:*:*:table/thresh*/index/*"))
		for op := range ops {
			Expect(policy[i].Action).To(ContainElement("dynamodb:"+op), "internal/store calls %s", op)
		}
	})

	// docs/deployment.md "Tearing down" empties the buckets, deletes the
	// environments' launch templates and lists what survived by tag with
	// the deployer's profile.
	It("allows the teardown docs/deployment.md runs", func() {
		for _, need := range []struct{ action, resource string }{
			{"s3:ListBucket", "arn:aws:s3:::thresh-sandbox"},
			{"s3:DeleteObject", "arn:aws:s3:::thresh-sandbox-cache/logs/x"},
			{"tag:GetResources", "*"},
			{"ec2:DescribeLaunchTemplates", "*"},
			{"ec2:DeleteLaunchTemplate", "*"},
		} {
			Expect(slices.ContainsFunc(policy, func(s statement) bool {
				return s.Effect == "Allow" &&
					slices.ContainsFunc(s.Action, func(p string) bool { return allows(p, need.action) }) &&
					slices.ContainsFunc(s.Resource, func(r string) bool { return allows(r, need.resource) })
			})).To(BeTrue(), "%s on %s", need.action, need.resource)
		}
	})

	// The deployer may make and pass the deployment's own roles and
	// instance profiles, attach only the two policies the image's build
	// role needs, and create only the service-linked roles of Image Builder
	// and of API Gateway's custom domain names.
	It("allows nothing account-wide that can grant or pass a role", func() {
		scoped := map[string][]string{
			"Roles":                   {"arn:aws:iam::*:role/thresh*"},
			"BuildInstanceProfile":    {"arn:aws:iam::*:instance-profile/thresh*"},
			"BuildRolePolicies":       {"arn:aws:iam::*:role/thresh*"},
			"ImageBuilderServiceRole": {"arn:aws:iam::*:role/aws-service-role/imagebuilder.amazonaws.com/*"},
			"ApiGatewayServiceRole":   {"arn:aws:iam::*:role/aws-service-role/ops.apigateway.amazonaws.com/*"},
		}
		for _, s := range policy {
			for _, a := range s.Action {
				Expect(a).NotTo(Equal("*"))
				if strings.HasPrefix(a, "iam:") {
					Expect(scoped).To(HaveKey(s.Sid), "%s in %s", a, s.Sid)
					Expect(s.Resource).To(ConsistOf(scoped[s.Sid]), "%s in %s", a, s.Sid)
				}
			}
		}
		for _, sid := range []string{"BuildRolePolicies", "ImageBuilderServiceRole", "ApiGatewayServiceRole"} {
			i := slices.IndexFunc(policy, func(s statement) bool { return s.Sid == sid })
			Expect(i).To(BeNumerically(">=", 0))
			Expect(policy[i].Condition).NotTo(BeEmpty(), "%s is conditioned", sid)
		}
	})
})
