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

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// unscoped names each action AWS doesn't scope to a resource, which alone
// may have Resource "*", with the page that says so.
var unscoped = map[string]string{
	"dynamodb:ListStreams":               "https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazondynamodb.html",
	"ec2:DescribeInstances":              "https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonec2.html",
	"ec2:DescribeImages":                 "https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonec2.html",
	"ec2:DescribeLaunchTemplates":        "https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonec2.html",
	"ec2:DescribeLaunchTemplateVersions": "https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonec2.html",
	"sts:GetCallerIdentity":              "https://docs.aws.amazon.com/service-authorization/latest/reference/list_awssecuritytokenservice.html",
}

// strings decodes a policy element that is a string or a list of them.
type stringOrList []string

func (s *stringOrList) UnmarshalJSON(b []byte) error {
	var one string
	if json.Unmarshal(b, &one) == nil {
		*s = []string{one}
		return nil
	}
	return json.Unmarshal(b, (*[]string)(s))
}

type statement struct {
	Sid       string
	Effect    string
	Action    stringOrList
	Resource  stringOrList
	Condition map[string]any
}

// policies reads policies/<role>.json, by role.
func policies() map[string][]statement {
	GinkgoHelper()
	files, err := filepath.Glob("policies/*.json")
	Expect(err).NotTo(HaveOccurred())
	out := map[string][]statement{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		Expect(err).NotTo(HaveOccurred())
		var p struct{ Statement []statement }
		Expect(json.Unmarshal(b, &p)).To(Succeed(), f)
		out[strings.TrimSuffix(filepath.Base(f), ".json")] = p.Statement
	}
	return out
}

// documented reads docs/security.md's "Function permissions" table: each
// row's role and the actions it names.
func documented() map[string][]string {
	GinkgoHelper()
	b, err := os.ReadFile("../../docs/security.md")
	Expect(err).NotTo(HaveOccurred())
	doc := string(b)
	start := strings.Index(doc, "### Function permissions")
	Expect(start).To(BeNumerically(">=", 0))
	section := doc[start:]
	if end := strings.Index(section[1:], "\n#"); end >= 0 {
		section = section[:end+1]
	}
	row := regexp.MustCompile("(?m)^\\| `([a-z0-9.]+)` \\| ([^|]+) \\|")
	action := regexp.MustCompile("`([a-z0-9-]+:[A-Za-z]+)`")
	out := map[string][]string{}
	for _, m := range row.FindAllStringSubmatch(section, -1) {
		for _, a := range action.FindAllStringSubmatch(m[2], -1) {
			out[m[1]] = append(out[m[1]], a[1])
		}
	}
	return out
}

var _ = Describe("the functions' execution-role policies", Label(testsupport.Unit, "docs", testsupport.Req(24)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("give every function a policy, and no policy to anything else", func() {
		ps := policies()
		for _, f := range defs.Functions {
			Expect(ps).To(HaveKey(f.Name))
		}
		for role := range ps {
			Expect(slices.ContainsFunc(defs.Functions, func(f defs.Function) bool {
				return role == f.Name || strings.HasPrefix(role, f.Name+".")
			})).To(BeTrue(), "policies/%s.json is no function's", role)
		}
	})

	It("never allow every action of a service, nor every resource but for an action AWS doesn't scope", func() {
		for role, sts := range policies() {
			sids := map[string]bool{}
			for _, s := range sts {
				Expect(sids).NotTo(HaveKey(s.Sid), "%s repeats Sid %s, which IAM requires unique within a policy", role, s.Sid)
				sids[s.Sid] = true
				Expect(s.Effect).To(Equal("Allow"), "%s %s", role, s.Sid)
				for _, a := range s.Action {
					Expect(a).NotTo(Or(Equal("*"), HaveSuffix(":*")), "%s %s", role, s.Sid)
				}
				if slices.Contains(s.Resource, "*") {
					for _, a := range s.Action {
						Expect(unscoped).To(HaveKey(a), "%s %s: %s on every resource", role, s.Sid, a)
					}
				}
			}
		}
	})

	It("are what docs/security.md's \"Function permissions\" lists, role by role", func() {
		want := documented()
		for role, sts := range policies() {
			var got []string
			for _, s := range sts {
				got = append(got, s.Action...)
			}
			slices.Sort(got)
			got = slices.Compact(got)
			doc := slices.Clone(want[role])
			slices.Sort(doc)
			doc = slices.Compact(doc)
			Expect(doc).To(Equal(got), "policies/%s.json against its row in docs/security.md", role)
			delete(want, role)
		}
		Expect(want).To(BeEmpty(), "docs/security.md lists a role with no policy")
	})
})
