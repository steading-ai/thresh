package artifact_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/domain/artifact/artifacttest"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Artifacts", Label(testsupport.Unit, testsupport.Req(7)), func() {
	var (
		ctx   context.Context
		store *artifacttest.Store
		blobs *artifacttest.Storage
		svc   *artifact.Service
		ids   int
		clock time.Time
		own   = artifact.Caller{JobID: "job-1"}
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		store, blobs = artifacttest.NewStore(), artifacttest.NewStorage()
		store.JobsByID["job-1"] = artifact.Job{ID: "job-1", BuildID: "b1", StepID: "s1", EnvID: "env-1"}
		store.JobsByID["job-2"] = artifact.Job{ID: "job-2", BuildID: "b1", StepID: "s2", EnvID: "env-2"}
		store.JobsByID["job-9"] = artifact.Job{ID: "job-9", BuildID: "b9", StepID: "s9", EnvID: "env-9"}
		store.EnvJobs["env-1"] = "job-1"
		store.StepsOf["b1"] = []artifact.Step{{ID: "s1", Key: "build", Label: ":hammer: Build"}, {ID: "s2", Key: "test"}}
		ids, clock = 0, time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
		svc = &artifact.Service{
			Store: store, Storage: blobs, Threshold: 16 << 20, PartSize: 8 << 20,
			NewID: func() string { ids++; return fmt.Sprintf("a%02d", ids) },
			Now:   func() time.Time { clock = clock.Add(time.Second); return clock },
		}
	})

	request := func(batch string, sizes ...int64) artifact.CreateRequest {
		r := artifact.CreateRequest{BatchID: batch, MultipartSupported: true}
		for i, n := range sizes {
			r.Artifacts = append(r.Artifacts, artifact.NewArtifact{
				Path: fmt.Sprintf("dist/f%02d.bin", i), FileSize: n, ContentType: "application/octet-stream",
				Sha256Sum: fmt.Sprintf("%064x", i),
			})
		}
		return r
	}
	create := func(c artifact.Caller, job string, r artifact.CreateRequest) artifact.Created {
		GinkgoHelper()
		out, err := svc.Create(ctx, c, job, r)
		Expect(err).NotTo(HaveOccurred())
		return out
	}
	finish := func(ids ...string) {
		GinkgoHelper()
		var us []artifact.StateUpdate
		for _, id := range ids {
			us = append(us, artifact.StateUpdate{ID: id, State: artifact.Finished})
		}
		Expect(svc.Update(ctx, own, "job-1", us)).To(Succeed())
	}

	Describe("creating", Label(testsupport.Op("artifacts.batch.create")), func() {
		It("answers one ID per artifact in request order, each with a form of its own key and size", func() {
			sizes := make([]int64, artifact.MaxBatch)
			for i := range sizes {
				sizes[i] = int64(i + 1)
			}
			out := create(own, "job-1", request("batch-1", sizes...))
			Expect(out.ArtifactIDs).To(HaveLen(artifact.MaxBatch))
			for i, id := range out.ArtifactIDs {
				a, err := store.Artifact(ctx, "b1", id)
				Expect(err).NotTo(HaveOccurred())
				Expect(a.Path).To(Equal(fmt.Sprintf("dist/f%02d.bin", i)))
				Expect(a.State).To(Equal(artifact.New))
				Expect(a.Key).To(Equal(artifact.Key("b1", "job-1", id)))
				Expect(out.Instructions[id].Form.Fields).To(HaveKeyWithValue("key", a.Key))
				Expect(out.Instructions[id].Form.Fields).To(HaveKeyWithValue("size", fmt.Sprint(i+1)))
			}
		})

		It("answers a repeated batch ID with the same artifacts and fresh instructions, creating nothing", Label(testsupport.Req(8)), func() {
			first := create(own, "job-1", request("batch-1", 1, 20<<20))
			again := create(own, "job-1", request("batch-1", 1, 20<<20))
			Expect(again.ArtifactIDs).To(Equal(first.ArtifactIDs))
			Expect(again.Instructions).To(Equal(first.Instructions))
			Expect(store.Order).To(HaveLen(2))
			Expect(blobs.Uploads).To(Equal(1), "the multipart upload is reused")
		})

		It("answers a create that loses to a concurrent one with the winner's artifacts, aborting its own uploads", Label(testsupport.Req(8)), func() {
			var winner artifact.Created
			store.BeforeCreate = func() { winner = create(own, "job-1", request("batch-1", 20<<20)) }
			loser := create(own, "job-1", request("batch-1", 20<<20))
			Expect(loser.ArtifactIDs).To(Equal(winner.ArtifactIDs))
			Expect(loser.Instructions).To(Equal(winner.Instructions))
			Expect(blobs.Uploads).To(Equal(2))
			Expect(blobs.Aborted).To(Equal(map[string]int{"upload-1": 1}), "the loser's upload, not the winner's upload-2")
		})

		It("keeps the uploads of a create whose commit's answer was lost, and answers its repeat with them", Label(testsupport.Req(8)), func() {
			store.LoseCommit = true
			_, err := svc.Create(ctx, own, "job-1", request("batch-1", 20<<20))
			Expect(err).To(MatchError(artifacttest.ErrLost))
			again := create(own, "job-1", request("batch-1", 20<<20))
			Expect(blobs.Aborted).To(BeEmpty())
			Expect(again.Instructions[again.ArtifactIDs[0]].Parts[0].URL).To(ContainSubstring("uploadId=upload-1"))
		})

		It("refuses a repeated batch ID with other artifacts", Label(testsupport.Req(8)), func() {
			create(own, "job-1", request("batch-1", 1))
			_, err := svc.Create(ctx, own, "job-1", request("batch-1", 2))
			Expect(err).To(MatchError(artifact.ErrConflict))
		})

		It("plans parts of at least the part size above the threshold, and only for an agent that takes them", func() {
			out := create(own, "job-1", request("batch-1", 16<<20, 16<<20+1, 20<<20, 40<<20-1))
			Expect(out.Instructions[out.ArtifactIDs[0]].Form).NotTo(BeNil(), "at the threshold, a form")
			for i, parts := range map[int]int{1: 2, 2: 2, 3: 4} {
				in := out.Instructions[out.ArtifactIDs[i]]
				Expect(in.Form).To(BeNil())
				Expect(in.Parts).To(HaveLen(parts))
				for n, p := range in.Parts {
					Expect(p.Number).To(Equal(n + 1))
				}
			}
			r := request("batch-2", 20<<20)
			r.MultipartSupported = false
			out = create(own, "job-1", r)
			Expect(out.Instructions[out.ArtifactIDs[0]].Form).NotTo(BeNil())
		})

		It("signs each part for the length the agent's even split gives it", func() {
			out := create(own, "job-1", request("batch-1", 20<<20+1))
			parts := out.Instructions[out.ArtifactIDs[0]].Parts
			Expect(parts).To(HaveLen(2))
			Expect(parts[0].URL).To(HaveSuffix(fmt.Sprintf("size=%d", 10<<20+1)))
			Expect(parts[1].URL).To(HaveSuffix(fmt.Sprintf("size=%d", 10<<20)))
			Expect(artifact.PartLen(18, 3, 1)).To(Equal(int64(6)))
			Expect(artifact.PartLen(20, 3, 2)).To(Equal(int64(7)))
			Expect(artifact.PartLen(20, 3, 3)).To(Equal(int64(6)))
		})

		It("records a custom destination's artifacts and their URLs, with no instructions", func() {
			r := request("batch-1", 1)
			r.UploadDestination = "s3://bucket/prefix"
			r.Artifacts[0].URL = "https://bucket.s3.amazonaws.com/prefix/dist/f00.bin"
			out := create(own, "job-1", r)
			Expect(out.Instructions).To(BeEmpty())
			a, err := store.Artifact(ctx, "b1", out.ArtifactIDs[0])
			Expect(err).NotTo(HaveOccurred())
			Expect(a.Hosted()).To(BeFalse())
			Expect(a.URL).To(Equal(r.Artifacts[0].URL))
		})

		It("refuses what it wouldn't record: an empty or oversized batch or artifact, a bad id, content type or destination", func() {
			formOnly := request("batch-1", artifact.MaxFormSize+1)
			formOnly.MultipartSupported = false
			badType := request("batch-1", 1)
			badType.Artifacts[0].ContentType = "text/plain\r\nX-Injected: 1"
			longPath := request("batch-1", 1)
			longPath.Artifacts[0].Path = strings.Repeat("a", 1025)
			nonASCII := request("batch-1", 1)
			nonASCII.Artifacts[0].ContentType = "text/plain; charset=ü"
			bareContainer := request("batch-1", 1)
			bareContainer.UploadDestination = "https://acct.blob.core.windows.net/container"
			unknown := request("batch-1", 1)
			unknown.UploadDestination = "weird"
			unknown.Artifacts[0].URL = "http://internal.example/secret"
			for _, r := range []artifact.CreateRequest{
				request("batch-1"), request("batch-1", make([]int64, artifact.MaxBatch+1)...), request("batch-1", artifact.MaxSize+1), request("", 1),
				request(strings.Repeat("b", 129), 1), formOnly, badType, nonASCII, longPath, bareContainer, unknown,
			} {
				_, err := svc.Create(ctx, own, "job-1", r)
				Expect(err).To(MatchError(artifact.ErrInvalid))
			}
			for i, dest := range []string{"s3://bucket/prefix", "gs://bucket", "rt://repo/prefix", "https://acct.blob.core.windows.net/container/", "https://acct.blob.core.windows.net/container/prefix"} {
				r := request(fmt.Sprintf("batch-%d", i), 1)
				r.UploadDestination = dest
				create(own, "job-1", r)
			}
		})

		It("refuses another job's job token, and the agent token of another environment", Label(testsupport.Req(25)), func() {
			_, err := svc.Create(ctx, own, "job-2", request("batch-1", 1))
			Expect(err).To(MatchError(artifact.ErrForbidden))
			_, err = svc.Create(ctx, artifact.Caller{EnvID: "env-1"}, "job-2", request("batch-1", 1))
			Expect(err).To(MatchError(artifact.ErrForbidden))
			create(artifact.Caller{EnvID: "env-1"}, "job-1", request("batch-1", 1))
		})
	})

	Describe("updating", Label(testsupport.Op("artifacts.batch.update"), testsupport.Req(8)), func() {
		It("finishes an artifact once, and accepts the same finish again", func() {
			out := create(own, "job-1", request("batch-1", 1))
			finish(out.ArtifactIDs...)
			finish(out.ArtifactIDs...)
			Expect(store.State(out.ArtifactIDs[0])).To(Equal(artifact.Finished))
		})

		It("completes a multipart upload from its parts in order, once", func() {
			out := create(own, "job-1", request("batch-1", 20<<20))
			id := out.ArtifactIDs[0]
			u := artifact.StateUpdate{ID: id, State: artifact.Finished, Parts: []artifact.Part{{Number: 2, ETag: `"e2"`}, {Number: 1, ETag: `"e1"`}}}
			Expect(svc.Update(ctx, own, "job-1", []artifact.StateUpdate{u})).To(Succeed())
			Expect(svc.Update(ctx, own, "job-1", []artifact.StateUpdate{u})).To(Succeed())
			Expect(blobs.Completed).To(HaveKeyWithValue("upload-1", []artifact.Part{{Number: 1, ETag: `"e1"`}, {Number: 2, ETag: `"e2"`}}))
			Expect(store.State(id)).To(Equal(artifact.Finished))
		})

		It("refuses a multipart finish that lacks a part", func() {
			out := create(own, "job-1", request("batch-1", 20<<20))
			err := svc.Update(ctx, own, "job-1", []artifact.StateUpdate{{ID: out.ArtifactIDs[0], State: artifact.Finished, Parts: []artifact.Part{{Number: 1, ETag: `"e1"`}}}})
			Expect(err).To(MatchError(artifact.ErrInvalid))
			Expect(store.State(out.ArtifactIDs[0])).To(Equal(artifact.New))
		})

		It("records a finish whose upload an earlier attempt completed without recording it", func() {
			out := create(own, "job-1", request("batch-1", 20<<20))
			id := out.ArtifactIDs[0]
			parts := []artifact.Part{{Number: 1, ETag: `"e1"`}, {Number: 2, ETag: `"e2"`}}
			Expect(blobs.Complete(ctx, artifact.Key("b1", "job-1", id), "upload-1", parts)).To(Succeed())
			Expect(svc.Update(ctx, own, "job-1", []artifact.StateUpdate{{ID: id, State: artifact.Finished, Parts: parts}})).To(Succeed())
			Expect(store.State(id)).To(Equal(artifact.Finished))
		})

		It("refuses to finish an artifact whose upload was aborted", func() {
			out := create(own, "job-1", request("batch-1", 20<<20))
			id := out.ArtifactIDs[0]
			Expect(blobs.Abort(ctx, artifact.Key("b1", "job-1", id), "upload-1")).To(Succeed())
			err := svc.Update(ctx, own, "job-1", []artifact.StateUpdate{{ID: id, State: artifact.Finished, Parts: []artifact.Part{{Number: 1, ETag: `"e1"`}, {Number: 2, ETag: `"e2"`}}}})
			Expect(err).To(MatchError(artifact.ErrConflict))
			Expect(store.State(id)).To(Equal(artifact.New))
		})

		It("aborts a failed multipart upload once, however many errors arrive", func() {
			out := create(own, "job-1", request("batch-1", 20<<20))
			u := []artifact.StateUpdate{{ID: out.ArtifactIDs[0], State: artifact.Error, Parts: []artifact.Part{{Number: 1, ETag: `"e1"`}}}}
			Expect(svc.Update(ctx, own, "job-1", u)).To(Succeed())
			Expect(svc.Update(ctx, own, "job-1", u)).To(Succeed())
			Expect(blobs.Aborted).To(Equal(map[string]int{"upload-1": 1}))
			Expect(store.State(out.ArtifactIDs[0])).To(Equal(artifact.Error))
		})

		It("leaves a finished artifact finished on an error, and refuses to finish a failed one", func() {
			out := create(own, "job-1", request("batch-1", 1, 1))
			finish(out.ArtifactIDs[0])
			Expect(svc.Update(ctx, own, "job-1", []artifact.StateUpdate{{ID: out.ArtifactIDs[0], State: artifact.Error}})).To(Succeed())
			Expect(store.State(out.ArtifactIDs[0])).To(Equal(artifact.Finished))
			Expect(svc.Update(ctx, own, "job-1", []artifact.StateUpdate{{ID: out.ArtifactIDs[1], State: artifact.Error}})).To(Succeed())
			Expect(svc.Update(ctx, own, "job-1", []artifact.StateUpdate{{ID: out.ArtifactIDs[1], State: artifact.Finished}})).To(MatchError(artifact.ErrConflict))
		})

		It("answers a finish that loses to a concurrent one as a repeat", func() {
			out := create(own, "job-1", request("batch-1", 1))
			store.Stale[out.ArtifactIDs[0]] = artifact.Finished
			finish(out.ArtifactIDs...)
		})

		It("refuses an artifact of another job, an unknown one, and a state other than finished or error", Label(testsupport.Req(25)), func() {
			theirs := create(artifact.Caller{JobID: "job-2"}, "job-2", request("batch-1", 1))
			Expect(svc.Update(ctx, own, "job-1", []artifact.StateUpdate{{ID: theirs.ArtifactIDs[0], State: artifact.Finished}})).To(MatchError(artifact.ErrForbidden))
			Expect(svc.Update(ctx, own, "job-2", []artifact.StateUpdate{{ID: theirs.ArtifactIDs[0], State: artifact.Finished}})).To(MatchError(artifact.ErrForbidden))
			Expect(svc.Update(ctx, own, "job-1", []artifact.StateUpdate{{ID: "nope", State: artifact.Finished}})).To(MatchError(artifact.ErrForbidden))
			Expect(svc.Update(ctx, own, "job-1", []artifact.StateUpdate{{ID: "x", State: artifact.New}})).To(MatchError(artifact.ErrInvalid))
			Expect(store.State(theirs.ArtifactIDs[0])).To(Equal(artifact.New))
		})
	})

	Describe("searching", Label(testsupport.Op("artifacts.search")), func() {
		paths := func(fs []artifact.Found) []string {
			var out []string
			for _, f := range fs {
				out = append(out, f.Path)
			}
			return out
		}
		search := func(q artifact.Query) []artifact.Found {
			GinkgoHelper()
			fs, err := svc.Search(ctx, own, "b1", q)
			Expect(err).NotTo(HaveOccurred())
			return fs
		}
		upload := func(c artifact.Caller, job, batch string, ps ...string) []string {
			GinkgoHelper()
			r := artifact.CreateRequest{BatchID: batch}
			for _, p := range ps {
				r.Artifacts = append(r.Artifacts, artifact.NewArtifact{Path: p, FileSize: 1})
			}
			out := create(c, job, r)
			var us []artifact.StateUpdate
			for _, id := range out.ArtifactIDs {
				us = append(us, artifact.StateUpdate{ID: id, State: artifact.Finished})
			}
			Expect(svc.Update(ctx, c, job, us)).To(Succeed())
			return out.ArtifactIDs
		}

		It("finds no artifact created but never updated", func() {
			create(own, "job-1", request("batch-1", 1))
			Expect(search(artifact.Query{Query: "dist/f00.bin", State: artifact.Finished})).To(BeEmpty())
		})

		It("matches * and ? within a segment and ** across them, with a presigned URL for each finished one", func() {
			upload(own, "job-1", "batch-1", "a.txt", "dist/app.tgz", "dist/sub/x.tgz", "b.txt")
			Expect(paths(search(artifact.Query{Query: "*.txt", State: artifact.Finished}))).To(Equal([]string{"a.txt", "b.txt"}))
			Expect(paths(search(artifact.Query{Query: "dist/*.tgz"}))).To(Equal([]string{"dist/app.tgz"}))
			Expect(paths(search(artifact.Query{Query: "dist/**.tgz"}))).To(Equal([]string{"dist/app.tgz", "dist/sub/x.tgz"}))
			Expect(paths(search(artifact.Query{Query: "?.txt"}))).To(Equal([]string{"a.txt", "b.txt"}))
			Expect(paths(search(artifact.Query{Query: "dist/app.tgz"}))).To(Equal([]string{"dist/app.tgz"}))
			for _, f := range search(artifact.Query{Query: "**"}) {
				Expect(f.DownloadURL).To(ContainSubstring(f.Key))
			}
		})

		It("scopes by job ID, step key or step label", func() {
			upload(own, "job-1", "batch-1", "one.txt")
			upload(artifact.Caller{JobID: "job-2"}, "job-2", "batch-2", "two.txt")
			Expect(paths(search(artifact.Query{Query: "*", Scope: "job-2"}))).To(Equal([]string{"two.txt"}))
			Expect(paths(search(artifact.Query{Query: "*", Scope: "build"}))).To(Equal([]string{"one.txt"}))
			Expect(paths(search(artifact.Query{Query: "*", Scope: ":hammer: Build"}))).To(Equal([]string{"one.txt"}))
			Expect(paths(search(artifact.Query{Query: "*", Scope: "nothing"}))).To(BeEmpty())
		})

		It("answers the most recent artifact of a path unless duplicates are asked for", func() {
			first := upload(own, "job-1", "batch-1", "out.txt")
			second := upload(own, "job-1", "batch-2", "out.txt")
			Expect(search(artifact.Query{Query: "out.txt"})).To(HaveExactElements(HaveField("ID", second[0])))
			Expect(search(artifact.Query{Query: "out.txt", IncludeDuplicates: true})).To(HaveExactElements(HaveField("ID", first[0]), HaveField("ID", second[0])))
		})

		It("leaves out the artifacts of a retried attempt unless they are asked for", func() {
			upload(artifact.Caller{JobID: "job-2"}, "job-2", "batch-1", "old.txt")
			j := store.JobsByID["job-2"]
			j.RetriedBy = "job-3"
			store.JobsByID["job-2"] = j
			Expect(search(artifact.Query{Query: "*"})).To(BeEmpty())
			Expect(paths(search(artifact.Query{Query: "*", IncludeRetried: true}))).To(Equal([]string{"old.txt"}))
		})

		It("answers a custom destination's artifact with the URL the agent sent", func() {
			r := artifact.CreateRequest{BatchID: "batch-1", UploadDestination: "s3://bucket/p", Artifacts: []artifact.NewArtifact{{Path: "c.txt", URL: "https://bucket.s3.amazonaws.com/p/c.txt"}}}
			out := create(own, "job-1", r)
			finish(out.ArtifactIDs...)
			Expect(search(artifact.Query{Query: "c.txt"})).To(HaveExactElements(And(
				HaveField("DownloadURL", "https://bucket.s3.amazonaws.com/p/c.txt"), HaveField("UploadDestination", "s3://bucket/p"))))
		})

		It("leaves out of a finished search a hosted artifact past the retention, answering it expired with no URL, and keeps a newer one and a custom destination's", func() {
			svc.Retention = 30 * 24 * time.Hour
			upload(own, "job-1", "batch-1", "old.txt")
			out := create(own, "job-1", artifact.CreateRequest{
				BatchID: "batch-2", UploadDestination: "s3://bucket/p",
				Artifacts: []artifact.NewArtifact{{Path: "c.txt", URL: "https://bucket.s3.amazonaws.com/p/c.txt"}},
			})
			finish(out.ArtifactIDs...)
			clock = clock.Add(30 * 24 * time.Hour)
			upload(own, "job-1", "batch-3", "new.txt")

			Expect(paths(search(artifact.Query{Query: "*", State: artifact.Finished}))).To(Equal([]string{"c.txt", "new.txt"}))
			Expect(search(artifact.Query{Query: "old.txt"})).To(HaveExactElements(And(
				HaveField("State", artifact.Expired), HaveField("DownloadURL", ""))))
			Expect(search(artifact.Query{Query: "old.txt", State: artifact.Expired})).To(HaveLen(1))
		})

		It("reads its own build, through a job token or its environment's agent token, and no other", Label(testsupport.Req(25)), func() {
			upload(own, "job-1", "batch-1", "x.txt")
			fs, err := svc.Search(ctx, artifact.Caller{EnvID: "env-1"}, "b1", artifact.Query{Query: "*"})
			Expect(err).NotTo(HaveOccurred())
			Expect(fs).To(HaveLen(1))
			_, err = svc.Search(ctx, own, "b9", artifact.Query{Query: "*"})
			Expect(err).To(MatchError(artifact.ErrForbidden))
		})

		// bg triggered b1, which triggered bc (docs/security.md
		// "Isolation", item 3).
		Describe("across triggered builds", Label(testsupport.Req(25)), func() {
			child := artifact.Caller{JobID: "job-c"}

			BeforeEach(func() {
				store.JobsByID["job-g"] = artifact.Job{ID: "job-g", BuildID: "bg", StepID: "sg", EnvID: "env-g"}
				store.JobsByID["job-c"] = artifact.Job{ID: "job-c", BuildID: "bc", StepID: "sc", EnvID: "env-c"}
				store.EnvJobs["env-c"] = "job-c"
				store.Parents["b1"] = "bg"
				store.Parents["bc"] = "b1"
			})

			It("lets a triggered build's job find and download its parent build's artifacts", func() {
				upload(own, "job-1", "batch-1", "dist/app.tgz")
				for _, c := range []artifact.Caller{child, {EnvID: "env-c"}} {
					fs, err := svc.Search(ctx, c, "b1", artifact.Query{Query: "dist/*", State: artifact.Finished})
					Expect(err).NotTo(HaveOccurred())
					Expect(paths(fs)).To(Equal([]string{"dist/app.tgz"}))
					Expect(fs[0].DownloadURL).To(ContainSubstring(fs[0].Key))
				}
			})

			It("refuses it writes to its parent build's jobs and artifacts", Label(testsupport.Op("artifacts.batch.create"), testsupport.Op("artifacts.batch.update")), func() {
				ids := upload(own, "job-1", "batch-1", "dist/app.tgz")
				_, err := svc.Create(ctx, child, "job-1", request("batch-c", 1))
				Expect(err).To(MatchError(artifact.ErrForbidden))
				Expect(svc.Update(ctx, child, "job-c", []artifact.StateUpdate{{ID: ids[0], State: artifact.Error}})).To(MatchError(artifact.ErrForbidden))
				Expect(store.State(ids[0])).To(Equal(artifact.Finished))
			})

			It("refuses it its grandparent build, and the parent's job its child build", func() {
				upload(artifact.Caller{JobID: "job-g"}, "job-g", "batch-g", "g.txt")
				upload(child, "job-c", "batch-c", "c.txt")
				_, err := svc.Search(ctx, child, "bg", artifact.Query{Query: "*"})
				Expect(err).To(MatchError(artifact.ErrForbidden))
				_, err = svc.Search(ctx, own, "bc", artifact.Query{Query: "*"})
				Expect(err).To(MatchError(artifact.ErrForbidden))
				_, err = svc.Search(ctx, artifact.Caller{JobID: "job-g"}, "b1", artifact.Query{Query: "*"})
				Expect(err).To(MatchError(artifact.ErrForbidden))
			})
		})
	})

	It("ages a finished hosted artifact into expired from the moment it is the retention old, and nothing else", func() {
		created := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
		day := 24 * time.Hour
		hosted := artifact.Artifact{State: artifact.Finished, CreatedAt: created}
		Expect(artifact.Aged(hosted, 7*day, created.Add(7*day-time.Nanosecond)).State).To(Equal(artifact.Finished))
		Expect(artifact.Aged(hosted, 7*day, created.Add(7*day)).State).To(Equal(artifact.Expired))
		Expect(artifact.Aged(hosted, 0, created.Add(365*day)).State).To(Equal(artifact.Finished), "a zero retention keeps every artifact")
		custom := hosted
		custom.UploadDestination = "s3://bucket/p"
		Expect(artifact.Aged(custom, 7*day, created.Add(8*day)).State).To(Equal(artifact.Finished), "the job's own storage keeps it")
		for _, s := range []artifact.State{artifact.New, artifact.Error} {
			a := hosted
			a.State = s
			Expect(artifact.Aged(a, 7*day, created.Add(8*day)).State).To(Equal(s))
		}
	})

	It("refuses a threshold or part size S3 can't honour", func() {
		Expect(artifact.CheckConfig(artifact.DefaultThreshold, artifact.DefaultPartSize)).To(Succeed())
		Expect(artifact.CheckConfig(artifact.MinPartSize-1, artifact.DefaultPartSize)).NotTo(Succeed())
		Expect(artifact.CheckConfig(artifact.MaxFormSize+1, artifact.DefaultPartSize)).NotTo(Succeed())
		Expect(artifact.CheckConfig(artifact.DefaultThreshold, artifact.MinPartSize-1)).NotTo(Succeed())
		Expect(artifact.CheckConfig(artifact.DefaultThreshold, artifact.MaxPartSize/2+1)).NotTo(Succeed())
	})
})
