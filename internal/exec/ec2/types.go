package ec2

import (
	"fmt"
	"slices"

	"github.com/steading-ai/thresh/internal/exec"
)

// InstanceType is an instance type an environment may run on, with its
// size (https://aws.amazon.com/ec2/instance-types/).
type InstanceType struct {
	Name      string
	Arch      string
	VCPUs     int
	MemoryGiB int
}

// InstanceTypes are the types the backend chooses from: Graviton and
// Intel compute- and general-purpose types, and no burstable ones, whose
// CPU credits make a job's duration erratic.
var InstanceTypes = []InstanceType{
	{"c7g.large", "arm64", 2, 4},
	{"m7g.large", "arm64", 2, 8},
	{"c7g.xlarge", "arm64", 4, 8},
	{"m7g.xlarge", "arm64", 4, 16},
	{"c7i.large", "amd64", 2, 4},
	{"c7i.xlarge", "amd64", 4, 8},
	{"m7i.xlarge", "amd64", 4, 16},
	{"c7i.2xlarge", "amd64", 8, 16},
}

// Types returns the instance types an environment of r may run on: those
// of its architecture large enough for it, up to twice the vCPUs of the
// smallest, so a fleet chooses among several pools without paying for
// far more than the job asked.
func Types(r exec.Resources) ([]string, error) {
	var fit []InstanceType
	for _, t := range InstanceTypes {
		if t.Arch == r.Arch && t.VCPUs*1000 >= r.MilliCPU && t.MemoryGiB*1024 >= r.MemoryMiB {
			fit = append(fit, t)
		}
	}
	if len(fit) == 0 {
		return nil, fmt.Errorf("ec2: no instance type of arch %q has %d millicpu and %d MiB", r.Arch, r.MilliCPU, r.MemoryMiB)
	}
	smallest := slices.MinFunc(fit, func(a, b InstanceType) int { return a.VCPUs - b.VCPUs }).VCPUs
	var out []string
	for _, t := range fit {
		if t.VCPUs <= 2*smallest {
			out = append(out, t.Name)
		}
	}
	return out, nil
}

// MinDiskGiB is the smallest root volume: the environment image's own.
const MinDiskGiB = 8

// DiskGiB is the root volume a template's disk needs, in whole GiB.
func DiskGiB(mib int) int {
	return max(MinDiskGiB, (mib+1023)/1024)
}
