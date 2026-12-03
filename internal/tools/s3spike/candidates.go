package s3spike

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	region = "us-east-1"
	bucket = "artifacts"
)

// creds are the credentials one run starts its store with, fresh each
// run. Garage requires a key ID of GK and 24 hex digits and a secret of
// 64 hex digits, and the other stores accept that shape.
type creds struct{ access, secret string }

func newCreds() creds {
	return creds{access: "GK" + randomHex(12), secret: randomHex(32)}
}

// Candidate is one S3-compatible store under test.
type Candidate struct {
	Name    string
	Image   string // name@sha256:digest
	License string
	// Port is the S3 port inside the container.
	Port int
	// start returns the extra docker run arguments (before the image) and
	// the command (after it), given a directory for config files and the
	// run's credentials.
	start func(dir string, cr creds) (flags, cmd []string, err error)
	// setup prepares the started store: credentials, if the store needs
	// them set after start, and the bucket.
	setup func(ctx context.Context, h *harness) error
}

// Candidates are the stores the spike compares, each pinned by digest.
var Candidates = []Candidate{
	{
		Name: "garage", License: "AGPL-3.0", Port: 3900,
		Image: "dxflrs/garage:v2.6.0@sha256:4b5a318fc9fe2fbec5d3af590eeafe05d83492e6411266fa0b9e215c20264013",
		start: func(dir string, cr creds) ([]string, []string, error) {
			conf := `metadata_dir = "/var/lib/garage/meta"
data_dir = "/var/lib/garage/data"
db_engine = "sqlite"
replication_factor = 1
rpc_bind_addr = "[::]:3901"
rpc_public_addr = "127.0.0.1:3901"
rpc_secret = "` + randomHex(32) + `"

[s3_api]
s3_region = "` + region + `"
api_bind_addr = "[::]:3900"
`
			path := filepath.Join(dir, "garage.toml")
			if err := os.WriteFile(path, []byte(conf), 0o644); err != nil {
				return nil, nil, err
			}
			return []string{"-v", path + ":/etc/garage.toml:ro"}, nil, nil
		},
		setup: func(ctx context.Context, h *harness) error {
			g := func(args ...string) (string, error) {
				return h.exec(ctx, append([]string{"/garage"}, args...)...)
			}
			id, err := g("node", "id", "-q")
			if err != nil {
				return err
			}
			node, _, _ := strings.Cut(strings.TrimSpace(id), "@")
			for _, args := range [][]string{
				{"layout", "assign", "-z", "dc1", "-c", "1G", node},
				{"layout", "apply", "--version", "1"},
				{"key", "import", "--yes", "-n", "spike", h.signer.access, h.signer.secret},
				{"bucket", "create", bucket},
				{"bucket", "allow", "--read", "--write", "--owner", bucket, "--key", h.signer.access},
			} {
				if out, err := g(args...); err != nil {
					return fmt.Errorf("garage %s: %w: %s", strings.Join(args, " "), err, out)
				}
			}
			return nil
		},
	},
	{
		Name: "versitygw", License: "Apache-2.0", Port: 7070,
		Image: "versity/versitygw:v1.11.0@sha256:8319a530d08d537426e2f855bae5280709795dc73a3f0c347973ef915d6343c5",
		start: func(_ string, cr creds) ([]string, []string, error) {
			return []string{"--entrypoint", "sh"}, []string{
				"-c",
				"mkdir -p /data && exec versitygw --access " + cr.access + " --secret " + cr.secret + " --port :7070 posix /data",
			}, nil
		},
		setup: func(ctx context.Context, h *harness) error { return h.createBucket(ctx) },
	},
	{
		Name: "seaweedfs", License: "Apache-2.0", Port: 8333,
		Image: "chrislusf/seaweedfs:4.56@sha256:01e431db4f26c46be5c9a038e52931e7a067066b4d1fa3cbf08f720481f8466d",
		start: func(dir string, cr creds) ([]string, []string, error) {
			conf := `{"identities":[{"name":"spike","credentials":[{"accessKey":"` + cr.access + `","secretKey":"` + cr.secret + `"}],"actions":["Admin","Read","Write","List","Tagging"]}]}`
			path := filepath.Join(dir, "s3.json")
			if err := os.WriteFile(path, []byte(conf), 0o644); err != nil {
				return nil, nil, err
			}
			return []string{"-v", path + ":/etc/seaweedfs/s3.json:ro"},
				[]string{"server", "-dir=/data", "-s3", "-s3.port=8333", "-s3.config=/etc/seaweedfs/s3.json"}, nil
		},
		setup: func(ctx context.Context, h *harness) error { return h.createBucket(ctx) },
	},
	{
		Name: "s3proxy", License: "Apache-2.0", Port: 80,
		Image: "andrewgaul/s3proxy:s3proxy-4.3.0@sha256:5158d3f0ffb7412b44017819219e2b261bfad2ea2e94d845ce6306a40a30fc1b",
		start: func(_ string, cr creds) ([]string, []string, error) {
			return []string{
				"-e", "S3PROXY_AUTHORIZATION=aws-v2-or-v4",
				"-e", "S3PROXY_IDENTITY=" + cr.access,
				"-e", "S3PROXY_CREDENTIAL=" + cr.secret,
				"-e", "JCLOUDS_PROVIDER=filesystem",
				"-e", "JCLOUDS_FILESYSTEM_BASEDIR=/data",
			}, nil, nil
		},
		setup: func(ctx context.Context, h *harness) error { return h.createBucket(ctx) },
	},
}

// Chosen is the store docs/adr/0007-local-emulation.md "S3 store" records.
const Chosen = "versitygw"

// Lookup finds a candidate by name.
func Lookup(name string) (Candidate, bool) {
	for _, c := range Candidates {
		if c.Name == name {
			return c, true
		}
	}
	return Candidate{}, false
}
