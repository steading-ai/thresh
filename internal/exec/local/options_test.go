package local_test

import (
	"github.com/moby/moby/api/types/mount"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/local"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("An environment container's trust and STS settings", Label(testsupport.Unit, testsupport.Req(28)), func() {
	spec := exec.EnvSpec{
		ID: "env-1", JobID: "job-1", Queue: "deploy", Endpoint: "http://edge.invalid/v3",
		Template: exec.Template{Image: "thresh-agent:local"},
	}

	It("mounts only the trust directory of the CA volume, read-only, and points the SDKs at STS", func() {
		o := local.CreateOptions(local.Config{SSMRegion: "us-east-1", STSEndpoint: "http://moto:5000", TrustVolume: "p_gateway-tls"}, spec)
		Expect(o.HostConfig.Mounts).To(HaveExactElements(mount.Mount{
			Type: mount.TypeVolume, Source: "p_gateway-tls", Target: local.TrustPath, ReadOnly: true,
			VolumeOptions: &mount.VolumeOptions{NoCopy: true, Subpath: "trust"},
		}))
		Expect(o.Config.Env).To(ContainElements(
			"SSL_CERT_DIR=/etc/ssl/certs:"+local.TrustPath, "AWS_ENDPOINT_URL_STS=http://moto:5000", "AWS_REGION=us-east-1",
		))
	})

	It("adds neither without a trust volume or an STS endpoint, and no AWS credentials ever", func() {
		o := local.CreateOptions(local.Config{SSMRegion: "us-east-1"}, spec)
		Expect(o.HostConfig.Mounts).To(BeEmpty())
		for _, kv := range o.Config.Env {
			Expect(kv).NotTo(Or(HavePrefix("SSL_CERT_DIR="), HavePrefix("AWS_")))
		}
	})

	DescribeTable("refuses a spec that overrides a variable the backend sets",
		func(name string) {
			s := spec
			s.Env = map[string]string{name: "x"}
			Expect(local.Validate(s)).To(MatchError(ContainSubstring(name)))
		},
		Entry("SSL_CERT_DIR", "SSL_CERT_DIR"),
		Entry("AWS_ENDPOINT_URL_STS", "AWS_ENDPOINT_URL_STS"),
		Entry("AWS_REGION", "AWS_REGION"),
	)
})
