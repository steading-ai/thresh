package contract_test

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	surfacev1 "github.com/steading-ai/workshop/gen/steading/surface/v1"
	"github.com/steading-ai/workshop/surface"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// root is the repository root, from this package's directory.
const root = "../../.."

// tables holds every generated surface table, by service.
var tables = map[string]surface.Table{
	"thresh.v1.BuildService":    threshv1.BuildServiceSurface,
	"thresh.v1.JobService":      threshv1.JobServiceSurface,
	"thresh.v1.LogService":      threshv1.LogServiceSurface,
	"thresh.v1.EventService":    threshv1.EventServiceSurface,
	"thresh.v1.ArtifactService": threshv1.ArtifactServiceSurface,
	"thresh.v1.ReportService":   threshv1.ReportServiceSurface,
	"thresh.v1.CapacityService": threshv1.CapacityServiceSurface,
	"thresh.v1.OperatorService": threshv1.OperatorServiceSurface,
}

// methods returns every method of every service in package thresh.v1.
func methods() []protoreflect.MethodDescriptor {
	var all []protoreflect.MethodDescriptor
	protoregistry.GlobalFiles.RangeFilesByPackage("thresh.v1", func(f protoreflect.FileDescriptor) bool {
		for i := range f.Services().Len() {
			s := f.Services().Get(i)
			for j := range s.Methods().Len() {
				all = append(all, s.Methods().Get(j))
			}
		}
		return true
	})
	return all
}

func options(m protoreflect.MethodDescriptor) *descriptorpb.MethodOptions {
	o, _ := m.Options().(*descriptorpb.MethodOptions)
	return o
}

func scope(m protoreflect.MethodDescriptor) threshv1.Scope {
	s, _ := proto.GetExtension(options(m), threshv1.E_RequiredScope).(threshv1.Scope)
	return s
}

func readOnly(m protoreflect.MethodDescriptor) bool {
	return options(m).GetIdempotencyLevel() == descriptorpb.MethodOptions_NO_SIDE_EFFECTS
}

func destructive(m protoreflect.MethodDescriptor) bool {
	s, _ := proto.GetExtension(options(m), surfacev1.E_Method).(*surfacev1.MethodSurface)
	return s.GetDestructive()
}

// singular returns the message's singular field of the kind named, or nil.
func singular(msg protoreflect.MessageDescriptor, name string, kind protoreflect.Kind) protoreflect.FieldDescriptor {
	f := msg.Fields().ByName(protoreflect.Name(name))
	if f == nil || f.Cardinality() == protoreflect.Repeated || f.Kind() != kind {
		return nil
	}
	return f
}

var _ = Describe("the native API contract", Label(testsupport.Unit), func() {
	It("has the services ADR 0006 and docs/api.md name, each with RPCs", Label(testsupport.Req(29)), func() {
		services := map[string]bool{}
		for _, m := range methods() {
			services[string(m.Parent().FullName())] = true
		}
		Expect(services).To(HaveLen(len(tables)))
		for name := range tables {
			Expect(services).To(HaveKey(name))
		}
	})

	It("declares the scope a token needs on every RPC", Label(testsupport.Req(31)), func() {
		var missing []string
		for _, m := range methods() {
			if scope(m) == threshv1.Scope_SCOPE_UNSPECIFIED {
				missing = append(missing, string(m.FullName()))
			}
		}
		Expect(missing).To(BeEmpty(), "RPCs without (thresh.v1.required_scope)")
	})

	It("requires the scope ADR 0006's rules give each RPC", Label(testsupport.Req(31)), func() {
		wrong := map[string]string{}
		for _, m := range methods() {
			want := threshv1.Scope_SCOPE_SUBMIT
			switch {
			case m.Parent().Name() == "OperatorService":
				want = threshv1.Scope_SCOPE_OPERATE
			case readOnly(m):
				want = threshv1.Scope_SCOPE_READ
			}
			if got := scope(m); got != want {
				wrong[string(m.FullName())] = fmt.Sprintf("%s, want %s", got, want)
			}
		}
		Expect(wrong).To(BeEmpty())
	})

	It("gives every mutating RPC a request_id", Label(testsupport.Req(31), testsupport.Req(32)), func() {
		var missing []string
		for _, m := range methods() {
			if !readOnly(m) && singular(m.Input(), "request_id", protoreflect.StringKind) == nil {
				missing = append(missing, string(m.FullName()))
			}
		}
		Expect(missing).To(BeEmpty(), "mutating RPCs without a string request_id")
	})

	It("pages every List RPC and declares its maximum page size", Label(testsupport.Req(32)), func() {
		var lists int
		for _, m := range methods() {
			if !strings.HasPrefix(string(m.Name()), "List") {
				continue
			}
			lists++
			name := string(m.FullName())
			size := singular(m.Input(), "page_size", protoreflect.Int32Kind)
			Expect(size).NotTo(BeNil(), "%s has no int32 page_size", name)
			Expect(singular(m.Input(), "page_token", protoreflect.StringKind)).NotTo(BeNil(), "%s has no string page_token", name)
			Expect(singular(m.Output(), "next_page_token", protoreflect.StringKind)).NotTo(BeNil(), "%s has no string next_page_token", name)
			field, _ := proto.GetExtension(size.Options(), surfacev1.E_Field).(*surfacev1.FieldSurface)
			Expect(field.GetMaxPageSize()).To(BeNumerically(">", 0), "%s declares no max_page_size", name)
		}
		Expect(lists).To(BeNumerically(">", 0))
	})

	It("puts every RPC in its service's generated surface table", Label(testsupport.Req(29)), func() {
		var missing []string
		for _, m := range methods() {
			table, ok := tables[string(m.Parent().FullName())]
			Expect(ok).To(BeTrue(), "no surface table for %s", m.Parent().FullName())
			found := false
			for _, sm := range table.Methods {
				if sm.Name == string(m.Name()) {
					found = true
				}
			}
			if !found {
				missing = append(missing, string(m.FullName()))
			}
		}
		Expect(missing).To(BeEmpty())
	})

	It("lists every RPC in docs/api.md with its scope, streaming and destructive marker", Label(testsupport.Req(29), testsupport.Req(31)), func() {
		documented, err := apiTable(filepath.Join(root, "docs", "api.md"))
		Expect(err).NotTo(HaveOccurred())

		want := map[string]string{}
		for _, m := range methods() {
			streaming, marked := "no", "no"
			if m.IsStreamingServer() {
				streaming = "server"
			}
			if destructive(m) {
				marked = "yes"
			}
			key := fmt.Sprintf("%s.%s", m.Parent().Name(), m.Name())
			want[key] = fmt.Sprintf("%s | %s | %s", scopeNames[scope(m)], streaming, marked)
		}
		Expect(documented).To(Equal(want))
	})

	It("refuses an RPC that breaks a naming convention in buf lint", Label(testsupport.Req(29)), func() {
		dir := GinkgoT().TempDir()
		for _, p := range []string{"buf.yaml", "buf.lock"} {
			copyFile(filepath.Join(root, p), filepath.Join(dir, p))
		}
		copyTree(filepath.Join(root, "proto"), filepath.Join(dir, "proto"))
		copyTree(filepath.Join(root, "third_party"), filepath.Join(dir, "third_party"))
		service := filepath.Join(dir, "proto", "thresh", "v1", "build_service.proto")
		body, err := os.ReadFile(service)
		Expect(err).NotTo(HaveOccurred())
		broken := strings.Replace(string(body), "rpc GetBuild(GetBuildRequest) returns (GetBuildResponse)", "rpc FetchBuild(FetchBuildRequest) returns (FetchBuildResponse)", 1)
		broken = strings.Replace(broken, "message GetBuildRequest {", "message FetchBuildRequest {", 1)
		broken = strings.Replace(broken, "message GetBuildResponse {", "message FetchBuildResponse {", 1)
		Expect(broken).NotTo(Equal(string(body)))
		Expect(os.WriteFile(service, []byte(broken), 0o600)).To(Succeed())

		// buf runs the conventions plugin with go tool, which resolves the
		// plugin from the go.mod of the directory buf runs in.
		lint := exec.Command("buf", "lint", "--error-format=json", dir)
		lint.Dir = root
		out, err := lint.Output()
		var exit *exec.ExitError
		Expect(errors.As(err, &exit)).To(BeTrue(), "buf lint passed: %s", out)

		var rules []string
		scanner := bufio.NewScanner(strings.NewReader(string(out)))
		for scanner.Scan() {
			var finding struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			}
			Expect(json.Unmarshal(scanner.Bytes(), &finding)).To(Succeed())
			if strings.Contains(finding.Message, "FetchBuild") {
				rules = append(rules, finding.Type)
			}
		}
		Expect(rules).To(ContainElement("API_NAMING"))
	})
})

var scopeNames = map[threshv1.Scope]string{
	threshv1.Scope_SCOPE_READ:    "read",
	threshv1.Scope_SCOPE_SUBMIT:  "submit",
	threshv1.Scope_SCOPE_OPERATE: "operate",
}

// apiRow matches a row of docs/api.md's RPC table.
var apiRow = regexp.MustCompile("^\\| `([A-Za-z]+\\.[A-Za-z]+)` \\| ([a-z]+) \\| ([a-z]+) \\| ([a-z]+) \\|$")

// apiTable reads docs/api.md's RPC table into "scope | streaming |
// destructive" by Service.Method.
func apiTable(path string) (map[string]string, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	rows := map[string]string{}
	for line := range strings.SplitSeq(string(body), "\n") {
		if m := apiRow.FindStringSubmatch(line); m != nil {
			if _, dup := rows[m[1]]; dup {
				return nil, fmt.Errorf("%s is listed twice", m[1])
			}
			rows[m[1]] = fmt.Sprintf("%s | %s | %s", m[2], m[3], m[4])
		}
	}
	return rows, nil
}

func copyFile(from, to string) {
	GinkgoHelper()
	body, err := os.ReadFile(from)
	Expect(err).NotTo(HaveOccurred())
	Expect(os.MkdirAll(filepath.Dir(to), 0o700)).To(Succeed())
	Expect(os.WriteFile(to, body, 0o600)).To(Succeed())
}

func copyTree(from, to string) {
	GinkgoHelper()
	Expect(filepath.WalkDir(from, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		copyFile(path, filepath.Join(to, rel))
		return nil
	})).To(Succeed())
}
