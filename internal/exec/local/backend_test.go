package local_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/contract"
	"github.com/steading-ai/thresh/internal/exec/local"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = contract.Describe("local containers",
	func(sink exec.Sink) exec.Backend {
		b, err := local.New(standInConfig(newRunID()), sink)
		Expect(err).NotTo(HaveOccurred())
		return b
	},
	contract.Options{
		Spec: func(_ exec.Backend, id string, s contract.Scenario) exec.EnvSpec { return standInSpec(id, s) },
		Close: func(b exec.Backend) {
			Expect(b.(*local.Backend).Close()).To(Succeed())
		},
		Within: 30 * time.Second,
		Settle: time.Second,
		Labels: Labels{testsupport.Integration, testsupport.Req(1)},
	},
)

var _ = Describe("The container backend", Label(testsupport.Integration, testsupport.Req(1), testsupport.Req(5)), func() {
	const within = 30 * time.Second

	kinds := func(rec *contract.Recorder, id string) func() []exec.EventKind {
		return func() []exec.EventKind { return rec.Kinds(id) }
	}

	It("removes the container on Terminate, leaving nothing labelled with the environment", func(ctx SpecContext) {
		b, rec := start(standInConfig(newRunID()))
		spec := standInSpec(newRunID(), contract.Boots)
		_, err := b.Provision(ctx, spec)
		Expect(err).NotTo(HaveOccurred())
		Eventually(kinds(rec, spec.ID)).WithTimeout(within).Should(ContainElement(exec.Running))
		Expect(containersOf(ctx, spec.ID)).To(HaveLen(1))

		Expect(b.Terminate(ctx, spec.ID)).To(Succeed())
		Eventually(kinds(rec, spec.ID)).WithTimeout(within).Should(ContainElement(exec.Terminated))
		Expect(containersOf(ctx, spec.ID)).To(BeEmpty())
		Expect(contract.CheckOrder(rec.For(spec.ID))).To(Succeed())
	})

	It("reports a container killed from outside as exited with its code, and terminated once reaped", func(ctx SpecContext) {
		b, rec := start(standInConfig(newRunID()))
		spec := standInSpec(newRunID(), contract.Boots)
		_, err := b.Provision(ctx, spec)
		Expect(err).NotTo(HaveOccurred())
		Eventually(kinds(rec, spec.ID)).WithTimeout(within).Should(ContainElement(exec.Running))

		docker(ctx, "kill", local.ContainerName(spec.ID))
		Eventually(kinds(rec, spec.ID)).WithTimeout(within).Should(ContainElement(exec.Exited))
		exited := rec.For(spec.ID)[slices.Index(rec.Kinds(spec.ID), exec.Exited)]
		Expect(exited.Code).To(Equal(137))
		Expect(containersOf(ctx, spec.ID)).To(HaveLen(1), "the control plane, not the exit, removes the container (R1)")

		reaped, err := b.Reap(ctx, func(_ context.Context, id string) (bool, error) { return id == spec.ID, nil })
		Expect(err).NotTo(HaveOccurred())
		Expect(reaped).To(Equal([]string{spec.ID}))
		Eventually(kinds(rec, spec.ID)).WithTimeout(within).Should(ContainElement(exec.Terminated))
		Expect(containersOf(ctx, spec.ID)).To(BeEmpty())
		Expect(contract.CheckOrder(rec.For(spec.ID))).To(Succeed())
	})

	It("reaps a container of its deployment whose environment is terminal, and leaves the rest", func(ctx SpecContext) {
		runID := newRunID()
		b, rec := start(standInConfig(runID))
		orphan, live := newRunID(), newRunID()
		for _, id := range []string{orphan, live} {
			docker(ctx, "run", "-d", "--name", local.ContainerName(id),
				"--label", local.LabelRunID+"="+runID, "--label", local.LabelEnvID+"="+id,
				devstack.StandInImage, "sleep", "600")
		}
		DeferCleanup(func(ctx SpecContext) { docker(ctx, "rm", "-f", local.ContainerName(live)) })

		reaped, err := b.Reap(ctx, func(_ context.Context, id string) (bool, error) { return id == orphan, nil })
		Expect(err).NotTo(HaveOccurred())
		Expect(reaped).To(Equal([]string{orphan}))
		Expect(containersOf(ctx, orphan)).To(BeEmpty())
		Expect(containersOf(ctx, live)).To(HaveLen(1))
		Eventually(kinds(rec, orphan)).WithTimeout(within).Should(ContainElement(exec.Terminated))
	})

	It("keeps deployments apart: neither sees nor reaps the other's containers", func(ctx SpecContext) {
		type deployment struct {
			b   *local.Backend
			rec *contract.Recorder
			ids []string
		}
		deployments := make([]*deployment, 2)
		for i := range deployments {
			b, rec := start(standInConfig(newRunID()))
			deployments[i] = &deployment{b: b, rec: rec}
		}
		var wg sync.WaitGroup
		for _, d := range deployments {
			for range 2 {
				d.ids = append(d.ids, newRunID())
			}
			wg.Add(1)
			go func() {
				defer GinkgoRecover()
				defer wg.Done()
				for _, id := range d.ids {
					_, err := d.b.Provision(ctx, standInSpec(id, contract.Boots))
					Expect(err).NotTo(HaveOccurred())
				}
			}()
		}
		wg.Wait()
		for _, d := range deployments {
			for _, id := range d.ids {
				Eventually(kinds(d.rec, id)).WithTimeout(within).Should(ContainElement(exec.Running))
			}
		}

		for i, d := range deployments {
			other := deployments[1-i]
			for _, e := range d.rec.All() {
				Expect(other.ids).NotTo(ContainElement(e.EnvID))
			}
			for _, id := range other.ids {
				_, err := d.b.Describe(ctx, id)
				Expect(err).To(MatchError(exec.ErrUnknown))
			}
		}
		reaped, err := deployments[0].b.Reap(ctx, func(context.Context, string) (bool, error) { return true, nil })
		Expect(err).NotTo(HaveOccurred())
		Expect(reaped).To(ConsistOf(deployments[0].ids))
		for _, id := range deployments[1].ids {
			Expect(containersOf(ctx, id)).To(HaveLen(1))
		}
	})

	It("reports a Terminate that overtakes Provision in order, never running after terminated", func(ctx SpecContext) {
		cfg := standInConfig(newRunID())
		cfg.Limits = exec.Limits{Rate: 20, Burst: 20}
		b, rec := start(cfg)
		var ids []string
		for range 5 {
			spec := standInSpec(newRunID(), contract.Boots)
			ids = append(ids, spec.ID)
			_, err := b.Provision(ctx, spec)
			Expect(err).NotTo(HaveOccurred())
			Expect(b.Terminate(ctx, spec.ID)).To(Succeed())
		}
		for _, id := range ids {
			Eventually(kinds(rec, id)).WithTimeout(within).Should(ContainElement(exec.Terminated))
			Consistently(kinds(rec, id)).WithTimeout(time.Second).ShouldNot(ContainElement(exec.Running))
			Expect(contract.CheckOrder(rec.For(id))).To(Succeed())
			Expect(containersOf(ctx, id)).To(BeEmpty())
		}
	})

	It("answers concurrent repeat Terminates during a launch with one terminated", func(ctx SpecContext) {
		cfg := standInConfig(newRunID())
		cfg.Limits = exec.Limits{Rate: 20, Burst: 20}
		b, rec := start(cfg)
		var ids []string
		for range 8 {
			spec := standInSpec(newRunID(), contract.Boots)
			ids = append(ids, spec.ID)
			_, err := b.Provision(ctx, spec)
			Expect(err).NotTo(HaveOccurred())
			var wg sync.WaitGroup
			for range 4 {
				wg.Add(1)
				go func() {
					defer GinkgoRecover()
					defer wg.Done()
					Expect(b.Terminate(ctx, spec.ID)).To(Succeed())
				}()
			}
			wg.Wait()
		}
		for _, id := range ids {
			Eventually(kinds(rec, id)).WithTimeout(within).Should(ContainElement(exec.Terminated))
			Consistently(func() int { return rec.Count(id, exec.Terminated) }).WithTimeout(time.Second).Should(Equal(1))
			Expect(contract.CheckOrder(rec.For(id))).To(Succeed())
			Expect(containersOf(ctx, id)).To(BeEmpty())
		}
	})

	It("refuses Provision once closed", func(ctx SpecContext) {
		b, err := local.New(standInConfig(newRunID()), &contract.Recorder{})
		Expect(err).NotTo(HaveOccurred())
		Expect(b.Close()).To(Succeed())
		_, err = b.Provision(ctx, standInSpec(newRunID(), contract.Boots))
		Expect(err).To(MatchError(ContainSubstring("closed")))
	})

	It("refuses a spec that overrides a variable the backend sets, or whose ID can't name a container", func(ctx SpecContext) {
		b, _ := start(standInConfig(newRunID()))
		spec := standInSpec(newRunID(), contract.Boots)
		spec.Env["THRESH_ENDPOINT"] = "http://elsewhere.invalid"
		_, err := b.Provision(ctx, spec)
		Expect(err).To(MatchError(ContainSubstring("THRESH_ENDPOINT")))
		var capErr *exec.CapacityError
		Expect(err).NotTo(BeAssignableToTypeOf(capErr))

		spec = standInSpec("bad/id", contract.Boots)
		_, err = b.Provision(ctx, spec)
		Expect(err).To(MatchError(ContainSubstring("can't name a container")))
	})
})

var _ = Describe("The container backend's acquisition token", Label(testsupport.Integration, testsupport.Req(27), testsupport.Op("agent.register")), func() {
	const token = "bkjat_local-backend-sentinel-token.0123456789abcdef"

	It("reaches the agent by reference, and never the container's configuration or any log", func(ctx SpecContext) {
		registers := make(chan string, 8)
		listener, err := net.Listen("tcp", "0.0.0.0:0")
		Expect(err).NotTo(HaveOccurred())
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/v3/register" {
				registers <- r.Header.Get("Authorization")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = w.Write([]byte(`{"message":"Job is not eligible for job acquisition registration"}`))
				return
			}
			http.NotFound(w, r)
		}))
		server.Listener = listener
		server.Start()
		DeferCleanup(server.Close)

		logs := &logBuffer{}
		cfg := local.Config{
			RunID:       newRunID(),
			Network:     endpoints.Network(),
			SSMEndpoint: devstack.InNetworkSSM,
			SSMRegion:   devstack.Region,
			ExtraHosts:  []string{"host.docker.internal:host-gateway"},
			StopGrace:   2 * time.Second,
			Log:         logs.logger(),
		}
		b, rec := start(cfg)

		id := newRunID()
		parameter := "/thresh/env/" + id + "/acquisition-token"
		putParameter(ctx, parameter, token)
		_, err = b.Provision(ctx, exec.EnvSpec{
			ID:                  id,
			JobID:               "0190d1a0-0000-7000-8000-000000000049",
			Queue:               "default",
			Template:            exec.Template{Image: agentImage()},
			Endpoint:            "http://host.docker.internal:" + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port) + "/v3",
			BootstrapCredential: parameter,
		})
		Expect(err).NotTo(HaveOccurred())

		Eventually(registers).WithTimeout(time.Minute).Should(Receive(Equal("Token " + token)))
		Eventually(func() []exec.EventKind { return rec.Kinds(id) }).WithTimeout(time.Minute).Should(ContainElement(exec.Exited))
		exited := rec.For(id)[slices.Index(rec.Kinds(id), exec.Exited)]
		Expect(exited.Code).To(Equal(27), "the agent exits 27 on the eligibility refusal")

		var inspected []struct {
			Config struct {
				Env    []string
				Cmd    []string
				Labels map[string]string
			}
		}
		Expect(json.Unmarshal([]byte(docker(ctx, "inspect", local.ContainerName(id))), &inspected)).To(Succeed())
		Expect(inspected).To(HaveLen(1))
		Expect(inspected[0].Config.Env).To(ContainElement("THRESH_BOOTSTRAP_CREDENTIAL=" + parameter))
		for _, v := range append(append(inspected[0].Config.Env, inspected[0].Config.Cmd...), maps(inspected[0].Config.Labels)...) {
			Expect(v).NotTo(ContainSubstring(token))
		}
		Expect(docker(ctx, "logs", local.ContainerName(id))).NotTo(ContainSubstring(token))
		Expect(logs.String()).To(ContainSubstring(id), "the backend logged the environment")
		Expect(logs.String()).NotTo(ContainSubstring(token))
	})
})

// maps flattens labels to key=value strings.
func maps(m map[string]string) []string {
	var out []string
	for k, v := range m {
		out = append(out, k+"="+v)
	}
	return out
}
