package e2e_test

import (
	"encoding/json"
	"maps"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// The edge's multipart threshold and part size in the suite's stack: a
// 20 MiB artifact goes up in two parts.
const (
	multipartThreshold = 16 << 20
	partSize           = 8 << 20
)

// artifactUpdate is one line of the recorder's artifacts file.
type artifactUpdate struct {
	JobID string `json:"job_id"`
	Body  struct {
		Artifacts []struct {
			ID             string            `json:"id"`
			State          string            `json:"state"`
			MultipartETags []json.RawMessage `json:"multipart_etags"`
		} `json:"artifacts"`
	} `json:"body"`
}

var _ = Describe("Artifacts", Label(testsupport.E2E, testsupport.Req(7)), func() {
	It("carries a small file and one above the multipart threshold from one job to a later one, byte for byte",
		Label(testsupport.Op("artifacts.batch.create"), testsupport.Op("artifacts.batch.update"), testsupport.Op("artifacts.search"),
			testsupport.Op("artifacts.storage.upload"), testsupport.Op("artifacts.storage.download")),
		func(ctx SpecContext) {
			b := submit(ctx, "artifacts.yml")
			Expect(b.Jobs).To(HaveLen(2))
			// By artifact, since the agent sends an update again when an
			// answer is lost.
			var uploader string
			parts := map[string]int{}
			for _, u := range recorded[artifactUpdate](ctx, artifactsFile) {
				for _, a := range u.Body.Artifacts {
					if a.State == "finished" && (u.JobID == b.Jobs[0].ID || u.JobID == b.Jobs[1].ID) {
						uploader = u.JobID
						parts[a.ID] = len(a.MultipartETags)
					}
				}
			}
			Expect(uploader).NotTo(BeEmpty(), "no artifact of the build was finished")
			Expect(slices.Collect(maps.Values(parts))).To(ConsistOf(0, 2, 0), "the large file in two parts, the others in a form each")

			downloader := b.Jobs[0].ID
			if downloader == uploader {
				downloader = b.Jobs[1].ID
			}
			log := string(output(ctx, downloader))
			Expect(b.State).To(Equal("passed"), "the downloading job's log:\n%s", log)
			Expect(log).To(ContainSubstring("dist/small.txt: OK"))
			Expect(log).To(ContainSubstring("dist/large.bin: OK"))
		}, SpecTimeout(10*time.Minute))
})
