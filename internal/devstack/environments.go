package devstack

// StandInImage is the image the container backend's specs start in place
// of the agent image, so they need no agent: busybox 1.38.0, as of
// 2026-12-03.
const StandInImage = "busybox@sha256:a46257e06c82ad85242d0d38077d0a52d9896389ca60a1a59d3463db586e5fa4"

// InNetworkSSM is the SSM endpoint as a container on the stack's network
// reaches it, by Compose service name.
const InNetworkSSM = "http://moto:5000"

// Network returns the Compose network environment containers join to reach
// the stack's services by name. In offline mode it has no outbound route.
func (e Endpoints) Network() string {
	return e.Project + "_default"
}
