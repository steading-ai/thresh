package items_test

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	adapters "github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/artifact"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("Artifacts in the table", Ordered, Label(testsupport.Integration, testsupport.Req(7), testsupport.Op("artifacts.batch.create")), func() {
	var (
		table *store.Table
		arts  items.Artifacts
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := dynamodb.NewFromConfig(aws.Config{
			Region:      devstack.Region,
			Credentials: credentials.NewStaticCredentialsProvider(devstack.AccessKeyID, devstack.SecretAccessKey, ""),
		}, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(e.DynamoDB) })
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-artifact-items")
		_, err := adapters.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := db.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(def.Name)})
			Expect(err).NotTo(HaveOccurred())
		})
		table = store.New(db, def.Name)
		arts = items.Artifacts{Table: table}
	})

	put := func(ctx SpecContext, v items.Keyed) {
		GinkgoHelper()
		it, err := items.Encode(v)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Create(ctx, it)).To(Succeed())
	}
	// build seeds a build with a step and a job in it, and returns their
	// IDs.
	build := func(ctx SpecContext) (buildID, jobID string) {
		buildID, jobID = testkit.RunName("build"), testkit.RunName("job")
		def, err := json.Marshal(pipeline.Step{Kind: pipeline.KindCommand, Key: "build", Label: ":hammer:", Command: &pipeline.Command{Command: "make"}})
		Expect(err).NotTo(HaveOccurred())
		put(ctx, items.Step{ID: "s1", BuildID: buildID, Definition: string(def)})
		put(ctx, items.Job{ID: jobID, BuildID: buildID, StepID: "s1", EnvID: "env-" + jobID, State: state.JobRunning, Version: state.First, RetriedBy: "job-next"})
		put(ctx, items.Environment{ID: "env-" + jobID, JobID: jobID, State: state.EnvBound, Version: state.First})
		return buildID, jobID
	}
	batchOf := func(buildID, jobID, batchID string, n int) (artifact.Batch, []artifact.Artifact) {
		b := artifact.Batch{ID: batchID, BuildID: buildID, JobID: jobID, Hash: "h"}
		var as []artifact.Artifact
		for i := range n {
			a := artifact.Artifact{
				ID: fmt.Sprintf("%s-a%02d", batchID, i), BuildID: buildID, JobID: jobID, StepID: "s1", BatchID: batchID,
				Path: fmt.Sprintf("out/%02d.txt", i), FileSize: int64(i), Sha256Sum: fmt.Sprintf("%064x", i), ContentType: "text/plain",
				State: artifact.New, CreatedAt: time.Date(2026, 12, 4, 12, 0, i, 0, time.UTC),
			}
			if i == 0 {
				a.Key, a.UploadID, a.Parts = artifact.Key(buildID, jobID, a.ID), "upload-1", 3
			} else {
				a.UploadDestination, a.URL = "s3://bucket/p", "https://bucket.s3.amazonaws.com/p/"+a.Path
			}
			as = append(as, a)
			b.ArtifactIDs = append(b.ArtifactIDs, a.ID)
		}
		return b, as
	}

	It("writes a batch of 30 artifacts whole, reads them back in order, and refuses the batch again", func(ctx SpecContext) {
		buildID, jobID := build(ctx)
		b, as := batchOf(buildID, jobID, "batch-1", artifact.MaxBatch)
		Expect(arts.CreateBatch(ctx, b, as)).To(Succeed())
		gotB, gotAs, err := arts.Batch(ctx, buildID, "batch-1")
		Expect(err).NotTo(HaveOccurred())
		Expect(gotB).To(Equal(b))
		Expect(gotAs).To(Equal(as))

		again, _ := batchOf(buildID, jobID, "batch-1", 1)
		again.ArtifactIDs = []string{"other"}
		Expect(arts.CreateBatch(ctx, again, []artifact.Artifact{{ID: "other", BuildID: buildID, JobID: jobID, Path: "x", State: artifact.New, CreatedAt: time.Now()}})).
			To(MatchError(artifact.ErrExists))
		_, err = arts.Artifact(ctx, buildID, "other")
		Expect(err).To(MatchError(artifact.ErrNotFound), "the refused batch wrote nothing")
		_, _, err = arts.Batch(ctx, buildID, "never")
		Expect(err).To(MatchError(artifact.ErrNotFound))
	})

	It("moves a new artifact to its state once, and lists a build's artifacts without its batches", Label(testsupport.Op("artifacts.batch.update")), func(ctx SpecContext) {
		buildID, jobID := build(ctx)
		b, as := batchOf(buildID, jobID, "batch-1", 2)
		Expect(arts.CreateBatch(ctx, b, as)).To(Succeed())
		Expect(arts.SetState(ctx, buildID, as[0].ID, artifact.Finished)).To(Succeed())
		Expect(arts.SetState(ctx, buildID, as[0].ID, artifact.Error)).To(MatchError(artifact.ErrStale))
		Expect(arts.SetState(ctx, buildID, "never", artifact.Finished)).To(MatchError(artifact.ErrNotFound))

		all, err := arts.Artifacts(ctx, buildID)
		Expect(err).NotTo(HaveOccurred())
		Expect(all).To(HaveLen(2))
		Expect(all).To(ContainElement(And(HaveField("ID", as[0].ID), HaveField("State", artifact.Finished))))
	})

	It("reads the job, the environment's job, the steps' keys and labels, and the jobs that exist", Label(testsupport.Op("artifacts.search")), func(ctx SpecContext) {
		buildID, jobID := build(ctx)
		j, err := arts.Job(ctx, jobID)
		Expect(err).NotTo(HaveOccurred())
		Expect(j).To(Equal(artifact.Job{ID: jobID, BuildID: buildID, StepID: "s1", EnvID: "env-" + jobID, RetriedBy: "job-next"}))
		got, err := arts.EnvJob(ctx, "env-"+jobID)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(jobID))
		steps, err := arts.Steps(ctx, buildID)
		Expect(err).NotTo(HaveOccurred())
		Expect(steps).To(Equal([]artifact.Step{{ID: "s1", Key: "build", Label: ":hammer:"}}))
		jobs, err := arts.Jobs(ctx, []string{jobID, "never"})
		Expect(err).NotTo(HaveOccurred())
		Expect(jobs).To(HaveLen(1))
		_, err = arts.Job(ctx, "never")
		Expect(err).To(MatchError(artifact.ErrNotFound))
	})
})
