package main

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/infra/defs/routes"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The Terraform inputs", Label(testsupport.Unit, testsupport.Req(34)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	// rendered is the generated file, read back as the module reads it.
	rendered := func() Doc {
		b, err := Render(Build())
		Expect(err).NotTo(HaveOccurred())
		var d Doc
		Expect(json.Unmarshal(b, &d)).To(Succeed())
		return d
	}

	It("carries every index, item, bucket, queue, mapping, function and route in defs, whole", func() {
		d := rendered()
		Expect(d.Table.Name).To(Equal(defs.Thresh.Name))
		Expect(d.Table.PartitionKey).To(Equal(defs.Thresh.PartitionKey))
		Expect(d.Table.SortKey).To(Equal(defs.Thresh.SortKey))
		Expect(d.Table.StreamView).To(Equal(defs.Thresh.StreamView))
		Expect(d.Table.TTLAttribute).To(Equal(defs.Thresh.TTLAttribute))
		var indexes []index
		for _, x := range defs.Thresh.Indexes {
			indexes = append(indexes, index(x))
		}
		Expect(d.Table.Indexes).To(Equal(indexes))
		var items []itemKey
		for _, x := range defs.Items {
			items = append(items, itemKey(x))
		}
		Expect(d.Table.Items).To(Equal(items))

		var buckets []bucket
		for _, b := range defs.Buckets {
			out := bucket{Name: b.Name, AbortUploadsAfterDays: b.AbortUploadsAfter, JobReached: b.JobReached}
			for _, e := range b.Expiry {
				out.Expiry = append(out.Expiry, expiry(e))
			}
			buckets = append(buckets, out)
		}
		Expect(d.Buckets).To(Equal(buckets))

		Expect(d.Queues).To(HaveLen(len(defs.Queues)))
		for i, q := range defs.Queues {
			want := queue(q)
			if want.VisibilityTimeout == 0 {
				want.VisibilityTimeout = defs.DefaultVisibilityTimeout
			}
			Expect(d.Queues[i]).To(Equal(want), q.Name)
		}

		var streams []streamMapping
		for _, m := range defs.StreamMappings {
			streams = append(streams, streamMapping{
				Function: m.Function, Table: m.Table, StartingPosition: m.StartingPosition, BatchSize: m.BatchSize,
				MaximumBatchingWindowInSeconds: m.MaximumBatchingWindowInSeconds, ParallelizationFactor: m.ParallelizationFactor,
				BisectBatchOnFunctionError: m.BisectBatchOnFunctionError, MaximumRetryAttempts: m.MaximumRetryAttempts,
				MaximumRecordAgeInSeconds: m.MaximumRecordAgeInSeconds, ReportBatchItemFailures: m.ReportBatchItemFailures,
				OnFailure: m.OnFailure, FilterCriteria: m.FilterCriteria(),
			})
		}
		Expect(d.StreamMappings).To(Equal(streams))
		var queues []queueMapping
		for _, m := range defs.QueueMappings {
			queues = append(queues, queueMapping(m))
		}
		Expect(d.QueueMappings).To(Equal(queues))

		var functions []function
		for _, f := range defs.Functions {
			functions = append(functions, function{Name: f.Name, Timeout: f.DeployedTimeout(), Memory: f.Memory})
		}
		Expect(d.Functions).To(Equal(functions))

		var rs []route
		for _, r := range routes.Routes {
			rs = append(rs, route{Mapping: r.Mapping, Method: r.Method, Path: r.Path, Integration: string(r.Integration), Function: r.Function})
		}
		Expect(d.Ingress.Routes).To(Equal(rs))
		Expect(d.Ingress.HTTPAPITimeout).To(Equal(int(routes.HTTPAPITimeout.Seconds())))
		Expect(d.Ingress.MaxPayload).To(Equal(routes.MaxPayload))
		Expect(d.Ingress.StreamIdle).To(Equal(int(routes.StreamIdle.Seconds())))
		Expect(d.Ingress.StreamMax).To(Equal(int(routes.StreamMax.Seconds())))
		Expect(d.Ingress.BinaryMedia).To(Equal(routes.BinaryMediaTypes))
		Expect(d.JobRunnerRole).To(Equal(defs.JobRunner.Name))
	})

	It("lists every mapping defs declares, found in its source rather than its lists", func() {
		declared := map[string]int{}
		fset := token.NewFileSet()
		files, err := filepath.Glob(filepath.Join("..", "..", "infra", "defs", "*.go"))
		Expect(err).NotTo(HaveOccurred())
		for _, name := range files {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(fset, name, nil, 0)
			Expect(err).NotTo(HaveOccurred())
			ast.Inspect(f, func(n ast.Node) bool {
				lit, ok := n.(*ast.CompositeLit)
				if !ok {
					return true
				}
				if id, ok := lit.Type.(*ast.Ident); ok && (id.Name == "EventSourceMapping" || id.Name == "QueueMapping") {
					declared[id.Name]++
				}
				return true
			})
		}
		Expect(declared["EventSourceMapping"]).To(Equal(len(defs.StreamMappings)), "add the mapping to defs.StreamMappings")
		Expect(declared["QueueMapping"]).To(Equal(len(defs.QueueMappings)), "add the mapping to defs.QueueMappings")
	})

	It("renders every list, empty or not, as a list", func() {
		b, err := Render(Build())
		Expect(err).NotTo(HaveOccurred())
		Expect(string(b)).NotTo(ContainSubstring("null"))
	})

	It("maps every queue a mapping or dead-letter setting names, and every mapping's function", func() {
		d := rendered()
		queues := map[string]bool{}
		for _, q := range d.Queues {
			queues[q.Name] = true
		}
		functions := map[string]bool{}
		for _, f := range d.Functions {
			functions[f.Name] = true
		}
		for _, q := range d.Queues {
			if q.DeadLetter != "" {
				Expect(queues).To(HaveKey(q.DeadLetter), q.Name)
			}
		}
		for _, m := range d.QueueMappings {
			Expect(queues).To(HaveKey(m.Queue))
			Expect(functions).To(HaveKey(m.Function))
		}
		for _, m := range d.StreamMappings {
			Expect(queues).To(HaveKey(m.OnFailure))
			Expect(functions).To(HaveKey(m.Function))
		}
		for _, r := range d.Ingress.Routes {
			Expect(functions).To(HaveKey(r.Function))
		}
	})

	It("renders the same bytes each time, with sorted keys and a final newline", func() {
		a, err := Render(Build())
		Expect(err).NotTo(HaveOccurred())
		b, err := Render(Build())
		Expect(err).NotTo(HaveOccurred())
		Expect(a).To(Equal(b))
		Expect(string(a)).To(HavePrefix("{\n  \"buckets\": ["))
		Expect(string(a)).To(HaveSuffix("}\n"))
		Expect(string(a)).To(ContainSubstring(`"max_payload_bytes": 10485760`))
	})

	It("is what contrib/terraform/defs.json holds", func() {
		committed, err := os.ReadFile(filepath.Join("..", "..", "..", Path))
		Expect(err).NotTo(HaveOccurred())
		want, err := Render(Build())
		Expect(err).NotTo(HaveOccurred())
		Expect(string(committed)).To(Equal(string(want)), "run mise run generate")
	})
})
