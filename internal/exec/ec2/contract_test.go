package ec2_test

import (
	. "github.com/onsi/ginkgo/v2"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/contract"
	"github.com/steading-ai/thresh/internal/exec/ec2"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// spec is a valid environment for the fake's image.
func spec(id, image string) exec.EnvSpec {
	return exec.EnvSpec{
		ID: id, JobID: "job-" + id, Queue: "default", Endpoint: "https://ci.example.com",
		BootstrapCredential: "/thresh/env/" + id + "/acquisition-token",
		Template: exec.Template{Backend: ec2.Name, Image: image, Resources: exec.Resources{
			MilliCPU: 2000, MemoryMiB: 4096, DiskMiB: 50 * 1024, Arch: "arm64",
		}},
	}
}

var contractEC2 *fakeEC2

var _ = contract.Describe("ec2",
	func(sink exec.Sink) exec.Backend {
		contractEC2 = newFakeEC2()
		return contractEC2.attach(ec2.New(ec2.Config{API: contractEC2, Limits: exec.Limits{Rate: 2, Burst: 3}}, sink))
	},
	contract.Options{
		Spec: func(_ exec.Backend, id string, s contract.Scenario) exec.EnvSpec {
			image := imageBoots
			switch s {
			case contract.StaysBooting:
				image = imageStaysBooting
			case contract.FailsToLaunch:
				image = imageMissing
			}
			return spec(id, image)
		},
		Close:  func(exec.Backend) { contractEC2.close() },
		Labels: Labels{testsupport.Unit},
	},
)
