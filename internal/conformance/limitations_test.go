package conformance_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// standIns names, for the repository of each image the Compose files
// run, what docs/local-limitations.md calls it, or "" for an image that
// stands in for no AWS service.
var standIns = map[string]string{
	"extenddb/extenddb-dev":          "ExtendDB",
	"softwaremill/elasticmq-native":  "ElasticMQ",
	"versity/versitygw":              "versitygw",
	"motoserver/moto":                "Moto",
	"public.ecr.aws/lambda/provided": "Runtime Interface Emulator",
	// The fixture repository the agents clone, a Git host's stand-in.
	"buildpack-deps": "",
	// The offline stack's forwarder from loopback ports to its network.
	"nginx": "",
}

// shims names, for each package under internal/shim, what
// docs/local-limitations.md calls the shim.
var shims = map[string]string{
	"gateway": "gateway shim",
	"sqs":     "SQS shim",
	"streams": "Streams shim",
	"timers":  "Scheduler shim",
}

var (
	image      = regexp.MustCompile(`(?m)^\s*image:\s*([^@:\s]+)`)
	webSource  = regexp.MustCompile(`<https://[^>\s]+>|\]\(https://[^)\s]+\)`)
	repoPath   = regexp.MustCompile("`((?:docs|internal|cmd|test|images|contrib)/[^`\\s]*)`")
	sectionRef = regexp.MustCompile(`(?m)^## (.+)$`)
)

// sections splits doc into its level-two sections, by heading.
func sections(doc string) map[string]string {
	out := map[string]string{}
	locs := sectionRef.FindAllStringSubmatchIndex(doc, -1)
	for i, l := range locs {
		end := len(doc)
		if i+1 < len(locs) {
			end = locs[i+1][0]
		}
		out[doc[l[2]:l[3]]] = doc[l[1]:end]
	}
	return out
}

var _ = Describe("docs/local-limitations.md", Label(testsupport.Unit, testsupport.Docs, testsupport.Req(35)), func() {
	var doc string
	BeforeEach(func() {
		data, err := os.ReadFile("../../docs/local-limitations.md")
		Expect(err).NotTo(HaveOccurred())
		doc = string(data)
	})

	It("names every stand-in for an AWS service that the Compose files run", func() {
		files, err := filepath.Glob("../../compose*.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect(files).NotTo(BeEmpty())
		for _, f := range files {
			data, err := os.ReadFile(f)
			Expect(err).NotTo(HaveOccurred())
			for _, m := range image.FindAllStringSubmatch(string(data), -1) {
				name, known := standIns[m[1]]
				Expect(known).To(BeTrue(), "%s runs %s: say in standIns what it stands in for and, if for an AWS service, what the local stack can't show of it", f, m[1])
				if name != "" {
					Expect(doc).To(ContainSubstring(name), "%s runs %s", f, m[1])
				}
			}
		}
	})

	It("names every shim", func() {
		entries, err := os.ReadDir("../shim")
		Expect(err).NotTo(HaveOccurred())
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			name, known := shims[e.Name()]
			Expect(known).To(BeTrue(), "internal/shim/%s: add it to shims and say what the local stack can't show of what it stands in for", e.Name())
			Expect(doc).To(ContainSubstring(name))
		}
	})

	It("cites a source in every section, and says what proves it beyond the local stack", func() {
		secs := sections(doc)
		Expect(secs).NotTo(BeEmpty())
		for title, body := range secs {
			cited := webSource.MatchString(body)
			for _, m := range repoPath.FindAllStringSubmatch(body, -1) {
				if _, err := os.Stat(filepath.Join("../..", strings.TrimSuffix(m[1], "/"))); err == nil {
					cited = true
				}
			}
			Expect(cited).To(BeTrue(), "%q cites no web page and no repository path that exists", title)
			Expect(body).To(ContainSubstring("epic"), "%q doesn't say which epic proves it", title)
		}
	})

	It("cites only repository paths that exist", func() {
		for _, m := range repoPath.FindAllStringSubmatch(doc, -1) {
			Expect(filepath.Join("../..", strings.TrimSuffix(m[1], "/"))).To(BeAnExistingFile(), m[1])
		}
	})
})
