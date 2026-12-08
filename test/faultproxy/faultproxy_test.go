package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The fault proxy's rules", Label(testsupport.Unit, testsupport.Req(8), testsupport.Req(10)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	It("parses a rules file, refusing an unknown field and an incomplete rule", func() {
		r, err := Parse([]byte(`
seed: 7
rules:
  - {name: lost, method: PUT, path: '^/v3/jobs/[^/]+/finish$', action: drop-response, times: 1}
  - {name: slow, path: '/chunks$', action: delay, delay: 250ms, probability: 0.5}
`))
		Expect(err).NotTo(HaveOccurred())
		Expect(r.Seed).To(Equal(uint64(7)))
		Expect(r.Rules).To(HaveLen(2))
		Expect(r.Rules[1].Delay).To(Equal(250 * time.Millisecond))

		_, err = Parse([]byte("rules:\n  - {name: x, path: /, action: drop-request, colour: red}\n"))
		Expect(err).To(MatchError(ContainSubstring("colour")))
		_, err = Parse([]byte(`rules:
  - {name: a, path: '(', action: drop-request}
  - {name: b, path: /, action: explode}
  - {name: c, path: /, action: status, status: 200}
  - {name: d, path: /, action: duplicate}
  - {name: e, path: /, action: delay}
  - {name: f, path: /, action: drop-request, probability: 1.5}
`))
		for _, want := range []string{"rule 0 (a)", "rule 1 (b)", "rule 2 (c)", "rule 3 (d)", "rule 4 (e)", "rule 5 (f)"} {
			Expect(err).To(MatchError(ContainSubstring(want)))
		}
	})

	It("acts on a matching request until its times run out, by method and path", func() {
		f := newFaults(Rules{Rules: []Rule{{Name: "lost", Method: http.MethodPut, Path: "^/v3/jobs/[^/]+/finish$", Action: DropResponse, Times: 2}}})
		_, ok := f.decide(http.MethodPost, "/v3/jobs/j1/finish")
		Expect(ok).To(BeFalse(), "another method")
		_, ok = f.decide(http.MethodPut, "/v3/jobs/j1/start")
		Expect(ok).To(BeFalse(), "another path")
		for range 2 {
			r, ok := f.decide(http.MethodPut, "/v3/jobs/j1/finish")
			Expect(ok).To(BeTrue())
			Expect(r.Name).To(Equal("lost"))
		}
		_, ok = f.decide(http.MethodPut, "/v3/jobs/j1/finish")
		Expect(ok).To(BeFalse(), "spent")
	})

	It("decides probabilistic rules the same way for the same seed, and falls through to the next rule", func() {
		rules := Rules{Seed: 42, Rules: []Rule{
			{Name: "refuse", Path: "/chunks$", Action: Status, Status: 503, Probability: 0.2},
			{Name: "repeat", Path: "/chunks$", Action: Duplicate, Copies: 1, Probability: 0.1},
		}}
		run := func() []string {
			f := newFaults(rules)
			var out []string
			for range 200 {
				r, _ := f.decide(http.MethodPost, "/v3/jobs/j1/chunks")
				out = append(out, r.Name)
			}
			return out
		}
		first := run()
		Expect(run()).To(Equal(first))
		count := func(name string) (n int) {
			for _, s := range first {
				if s == name {
					n++
				}
			}
			return n
		}
		Expect(count("refuse")).To(BeNumerically("~", 40, 20))
		Expect(count("repeat")).To(BeNumerically("~", 16, 12))
		Expect(count("")).To(BeNumerically(">", 100))
	})
})

var _ = Describe("The fault proxy", Label(testsupport.Unit, testsupport.Req(8), testsupport.Req(9), testsupport.Req(10)), func() {
	var (
		received atomic.Int32
		upstream *httptest.Server
		p        *proxy
		front    *httptest.Server
		ctl      *httptest.Server
	)

	BeforeEach(func() {
		received.Store(0)
		upstream = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/dev/v1/jobs/") {
				Expect(r.Header.Get("Authorization")).To(Equal("Bearer dev"))
				_, _ = w.Write([]byte(`{"version":7}`))
				return
			}
			received.Add(1)
			body, _ := io.ReadAll(r.Body)
			w.Header().Set("X-Upstream", "yes")
			_, _ = w.Write(append([]byte("echo:"), body...))
		}))
		DeferCleanup(upstream.Close)
		p = &proxy{upstream: upstream.URL, devToken: "dev", client: newClient(), faults: newFaults(Rules{})}
		front = httptest.NewServer(p)
		DeferCleanup(front.Close)
		ctl = httptest.NewServer(p.controls())
		DeferCleanup(ctl.Close)
	})

	put := func(rules string) {
		GinkgoHelper()
		req, err := http.NewRequest(http.MethodPut, ctl.URL+"/rules", strings.NewReader(rules))
		Expect(err).NotTo(HaveOccurred())
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusOK), "%s", body)
	}
	hits := func() []Hit {
		GinkgoHelper()
		resp, err := http.Get(ctl.URL + "/hits")
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = resp.Body.Close() }()
		var out []Hit
		dec := json.NewDecoder(resp.Body)
		for dec.More() {
			var h Hit
			Expect(dec.Decode(&h)).To(Succeed())
			out = append(out, h)
		}
		return out
	}
	call := func(method, path, body string) (*http.Response, string, error) {
		req, err := http.NewRequest(method, front.URL+path, strings.NewReader(body))
		Expect(err).NotTo(HaveOccurred())
		// A fresh connection each time, so a hang-up isn't retried on
		// a reused one by the transport.
		resp, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(req)
		if err != nil {
			return nil, "", err
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp, string(b), nil
	}

	It("forwards a request no rule matches unchanged", func() {
		resp, body, err := call(http.MethodPost, "/v3/register", "hello")
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(resp.Header.Get("X-Upstream")).To(Equal("yes"))
		Expect(body).To(Equal("echo:hello"))
		Expect(hits()).To(BeEmpty())
	})

	It("drops a response after the upstream acted on the request, recording the job's version", func() {
		put("rules: [{name: lost, method: PUT, path: '/finish$', action: drop-response, times: 1}]")
		_, _, err := call(http.MethodPut, "/v3/jobs/j1/finish", "{}")
		Expect(err).To(HaveOccurred())
		Expect(received.Load()).To(BeEquivalentTo(1))
		Expect(hits()).To(ConsistOf(Hit{Rule: "lost", Action: DropResponse, Method: http.MethodPut, Path: "/v3/jobs/j1/finish", JobID: "j1", Status: 200, Version: 7}))

		resp, _, err := call(http.MethodPut, "/v3/jobs/j1/finish", "{}")
		Expect(err).NotTo(HaveOccurred(), "the retry passes")
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(received.Load()).To(BeEquivalentTo(2))
	})

	It("retries a request whose answer it drops with the copies, before hanging up", func() {
		put("rules: [{name: lost, method: PUT, path: '/finish$', action: drop-response, copies: 2, times: 1}]")
		_, _, err := call(http.MethodPut, "/v3/jobs/j1/finish", "{}")
		Expect(err).To(HaveOccurred())
		Expect(received.Load()).To(BeEquivalentTo(3))
		Expect(hits()).To(ConsistOf(HaveField("Copies", []int{200, 200})))
	})

	It("drops a request without forwarding it", func() {
		put("rules: [{name: gone, path: '/start$', action: drop-request}]")
		_, _, err := call(http.MethodPut, "/v3/jobs/j1/start", "{}")
		Expect(err).To(HaveOccurred())
		Expect(received.Load()).To(BeZero())
		Expect(hits()).To(ConsistOf(HaveField("Rule", "gone")))
	})

	It("answers a status without forwarding, and delays before forwarding", func() {
		put(`rules:
  - {name: busy, path: '/chunks$', action: status, status: 503, times: 1}
  - {name: slow, path: '/chunks$', action: delay, delay: 300ms}
`)
		resp, body, err := call(http.MethodPost, "/v3/jobs/j1/chunks", "x")
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusServiceUnavailable))
		Expect(body).To(ContainSubstring("busy"))
		Expect(received.Load()).To(BeZero())

		start := time.Now()
		resp, _, err = call(http.MethodPost, "/v3/jobs/j1/chunks", "x")
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(time.Since(start)).To(BeNumerically(">=", 300*time.Millisecond))
		Expect(hits()).To(HaveExactElements(HaveField("Status", 503), HaveField("Status", 200)))
	})

	It("sends a request and its copies at once, answering with the request's answer", func() {
		var mu sync.Mutex
		var inFlight, most int
		upstream.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/dev/") {
				_, _ = w.Write([]byte(`{"version":3}`))
				return
			}
			mu.Lock()
			inFlight++
			most = max(most, inFlight)
			mu.Unlock()
			time.Sleep(200 * time.Millisecond)
			mu.Lock()
			inFlight--
			mu.Unlock()
			received.Add(1)
			_, _ = w.Write([]byte(`{"id":"j1"}`))
		})
		put("rules: [{name: fan, method: POST, path: '/acquire$', action: duplicate, copies: 4, times: 1}]")
		resp, body, err := call(http.MethodPost, "/v3/jobs/j1/acquire", "{}")
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(body).To(Equal(`{"id":"j1"}`))
		Expect(received.Load()).To(BeEquivalentTo(5))
		Expect(most).To(Equal(5), "all five in flight together")
		Expect(hits()).To(ConsistOf(Hit{Rule: "fan", Action: Duplicate, Method: http.MethodPost, Path: "/v3/jobs/j1/acquire", JobID: "j1", Status: 200, Copies: []int{200, 200, 200, 200}, Version: 3}))
	})

	It("refuses rules it can't parse, and forgets the hits when the rules change", func() {
		put("rules: [{name: gone, path: '/start$', action: drop-request}]")
		_, _, _ = call(http.MethodPut, "/v3/jobs/j1/start", "{}")
		Expect(hits()).To(HaveLen(1))

		resp, err := http.Post(ctl.URL+"/rules", "application/yaml", bytes.NewReader(nil))
		Expect(err).NotTo(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusMethodNotAllowed))
		req, _ := http.NewRequest(http.MethodPut, ctl.URL+"/rules", strings.NewReader("rules: [{name: x}]"))
		resp, err = http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusUnprocessableEntity))
		Expect(hits()).To(HaveLen(1), "a refused file changes nothing")

		req, _ = http.NewRequest(http.MethodDelete, ctl.URL+"/rules", nil)
		resp, err = http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		_ = resp.Body.Close()
		Expect(hits()).To(BeEmpty())
		_, _, err = call(http.MethodPut, "/v3/jobs/j1/start", "{}")
		Expect(err).NotTo(HaveOccurred())
	})
})
