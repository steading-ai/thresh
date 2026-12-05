package local

import (
	"github.com/moby/moby/client"

	"github.com/steading-ai/thresh/internal/exec"
)

// CreateOptions is the container a backend configured by cfg creates for
// spec.
func CreateOptions(cfg Config, spec exec.EnvSpec) client.ContainerCreateOptions {
	return (&Backend{cfg: cfg}).createOptions(spec)
}

// Validate is validate.
var Validate = validate
