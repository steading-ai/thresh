package main

import (
	"encoding/json"
	"os"
	"path/filepath"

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

	It("carries every index, bucket, queue, mapping, function and route in defs", func() {
		d := rendered()
		Expect(d.Table.Name).To(Equal(defs.Thresh.Name))
		Expect(d.Table.StreamView).To(Equal(defs.Thresh.StreamView))
		Expect(d.Table.TTLAttribute).To(Equal(defs.Thresh.TTLAttribute))
		Expect(d.Table.Indexes).To(HaveLen(len(defs.Thresh.Indexes)))
		for i, x := range defs.Thresh.Indexes {
			Expect(d.Table.Indexes[i]).To(Equal(index(x)))
		}
		Expect(d.Table.Items).To(HaveLen(len(defs.Items)))

		Expect(d.Buckets).To(HaveLen(len(defs.Buckets)))
		for i, b := range defs.Buckets {
			Expect(d.Buckets[i].Name).To(Equal(b.Name))
			Expect(d.Buckets[i].AbortUploadsAfterDays).To(Equal(b.AbortUploadsAfter))
			Expect(d.Buckets[i].Expiry).To(HaveLen(len(b.Expiry)))
		}

		Expect(d.Queues).To(HaveLen(len(defs.Queues)))
		for i, q := range defs.Queues {
			Expect(d.Queues[i]).To(Equal(queue(q)))
		}

		Expect(d.StreamMappings).To(HaveLen(len(defs.StreamMappings)))
		for i, m := range defs.StreamMappings {
			Expect(d.StreamMappings[i].Function).To(Equal(m.Function))
			Expect(d.StreamMappings[i].ParallelizationFactor).To(Equal(m.ParallelizationFactor))
			Expect(d.StreamMappings[i].OnFailure).To(Equal(m.OnFailure))
			Expect(d.StreamMappings[i].FilterCriteria).To(Equal(m.FilterCriteria()))
		}
		Expect(d.QueueMappings).To(HaveLen(len(defs.QueueMappings)))
		for i, m := range defs.QueueMappings {
			Expect(d.QueueMappings[i]).To(Equal(queueMapping(m)))
		}

		Expect(d.Functions).To(HaveLen(len(defs.Functions)))
		for i, f := range defs.Functions {
			Expect(d.Functions[i]).To(Equal(function{Name: f.Name, Timeout: f.Timeout}))
		}

		Expect(d.Ingress.Routes).To(HaveLen(len(routes.Routes)))
		for i, r := range routes.Routes {
			Expect(d.Ingress.Routes[i].Path).To(Equal(r.Path))
			Expect(d.Ingress.Routes[i].Function).To(Equal(r.Function))
			Expect(d.Ingress.Routes[i].Integration).To(Equal(string(r.Integration)))
		}
		Expect(d.Ingress.HTTPAPITimeout).To(Equal(30))
		Expect(d.JobRunnerRole).To(Equal(defs.JobRunner.Name))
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
