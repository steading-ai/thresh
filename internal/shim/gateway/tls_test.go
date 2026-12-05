package gateway_test

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/shim/gateway"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("The gateway's HTTPS", Label(testsupport.Unit, testsupport.Req(28)), func() {
	It("makes a CA once, keeps its key out of the trust directory, and serves names a client trusting the CA verifies", func() {
		dir := GinkgoT().TempDir()
		now := time.Now()
		first, err := gateway.LoadTLS(dir, []string{"shim-gateway", "127.0.0.1"}, now)
		Expect(err).NotTo(HaveOccurred())
		caPEM, err := os.ReadFile(filepath.Join(dir, gateway.TrustDir, gateway.CAFile))
		Expect(err).NotTo(HaveOccurred())
		trust, err := os.ReadDir(filepath.Join(dir, gateway.TrustDir))
		Expect(err).NotTo(HaveOccurred())
		Expect(trust).To(HaveExactElements(HaveField("Name()", gateway.CAFile)))
		key, err := os.Stat(filepath.Join(dir, gateway.PrivateDir, gateway.CAKeyFile))
		Expect(err).NotTo(HaveOccurred())
		Expect(key.Mode().Perm()).To(Equal(os.FileMode(0o600)))

		second, err := gateway.LoadTLS(dir, []string{"shim-gateway"}, now)
		Expect(err).NotTo(HaveOccurred())
		again, err := os.ReadFile(filepath.Join(dir, gateway.TrustDir, gateway.CAFile))
		Expect(err).NotTo(HaveOccurred())
		Expect(again).To(Equal(caPEM), "a restart keeps the CA environments already trust")
		Expect(second.Certificates[0].Certificate[1]).To(Equal(first.Certificates[0].Certificate[1]))

		pool := x509.NewCertPool()
		Expect(pool.AppendCertsFromPEM(caPEM)).To(BeTrue())
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
		srv.TLS = first
		srv.StartTLS()
		DeferCleanup(srv.Close)
		client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}}
		resp, err := client.Get(srv.URL)
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.Body.Close()).To(Succeed())
		Expect(resp.StatusCode).To(Equal(http.StatusNoContent))

		untrusting := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS12}}}
		_, err = untrusting.Get(srv.URL)
		Expect(err).To(MatchError(ContainSubstring("certificate")))
	})

	It("refuses a CA whose key is gone rather than replace the one environments trust", func() {
		dir := GinkgoT().TempDir()
		_, err := gateway.LoadTLS(dir, []string{"shim-gateway"}, time.Now())
		Expect(err).NotTo(HaveOccurred())
		ca, err := os.ReadFile(filepath.Join(dir, gateway.TrustDir, gateway.CAFile))
		Expect(err).NotTo(HaveOccurred())
		Expect(os.Remove(filepath.Join(dir, gateway.PrivateDir, gateway.CAKeyFile))).To(Succeed())
		_, err = gateway.LoadTLS(dir, []string{"shim-gateway"}, time.Now())
		Expect(err).To(MatchError(ContainSubstring("has no key")))
		after, err := os.ReadFile(filepath.Join(dir, gateway.TrustDir, gateway.CAFile))
		Expect(err).NotTo(HaveOccurred())
		Expect(after).To(Equal(ca))
	})

	It("needs a directory and names when it is asked to listen", func() {
		env := map[string]string{gateway.EnvTLSListen: ":8443"}
		_, err := gateway.FromEnv(func(k string) string { return env[k] })
		Expect(err).To(MatchError(ContainSubstring(gateway.EnvTLSDir)))
		env[gateway.EnvTLSDir], env[gateway.EnvTLSNames] = "/tls", "shim-gateway, localhost"
		c, err := gateway.FromEnv(func(k string) string { return env[k] })
		Expect(err).NotTo(HaveOccurred())
		Expect(c.TLSNames).To(Equal([]string{"shim-gateway", "localhost"}))
	})
})
