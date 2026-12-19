package apiserver_test

import (
	"net/http"
	"net/http/httptest"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/cmd/api/apiserver"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// getenv looks k up in vars, with the schedule group every deployment
// sets unless vars names THRESH_SCHEDULE_GROUP itself.
func getenv(vars map[string]string) func(string) string {
	return func(k string) string {
		if v, ok := vars[k]; ok || k != "THRESH_SCHEDULE_GROUP" {
			return v
		}
		return "thresh"
	}
}

var _ = Describe("the api function's configuration", Label(testsupport.Unit, testsupport.Req(30), testsupport.Op("pipeline.upload")), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("refuses to start with the development route where THRESH_ENV is aws", func() {
		_, err := apiserver.Load(nil, getenv(map[string]string{"THRESH_DEV_ROUTES": "true", "THRESH_DEV_TOKEN": "t", "THRESH_ENV": "aws"}))
		Expect(err).To(MatchError(ContainSubstring("refused where THRESH_ENV is aws")))
	})

	It("refuses the development route without its token", func() {
		_, err := apiserver.Load(nil, getenv(map[string]string{"THRESH_DEV_ROUTES": "true"}))
		Expect(err).To(MatchError(ContainSubstring("needs THRESH_DEV_TOKEN")))
	})

	It("starts in a deployment without the development route", func() {
		s, err := apiserver.Load(nil, getenv(map[string]string{"THRESH_ENV": "aws", "THRESH_KMS_HASH_KEYS": "alias/thresh-request-hash"}))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.DevRoutes).To(BeFalse())
	})

	It("keeps pipeline schedules in the group THRESH_SCHEDULE_GROUP names, and refuses none or one Scheduler can't name", func() {
		s, err := apiserver.Load(nil, getenv(map[string]string{"THRESH_SCHEDULE_GROUP": "thresh-stead"}))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.ScheduleGroup).To(Equal("thresh-stead"))
		_, err = apiserver.Load(nil, getenv(map[string]string{"THRESH_SCHEDULE_GROUP": ""}))
		Expect(err).To(MatchError(ContainSubstring("THRESH_SCHEDULE_GROUP is required")), "not the account's default group")
		for _, bad := range []string{"thresh/stead", "thresh stead", strings.Repeat("g", 65)} {
			_, err = apiserver.Load(nil, getenv(map[string]string{"THRESH_SCHEDULE_GROUP": bad}))
			Expect(err).To(MatchError(ContainSubstring("THRESH_SCHEDULE_GROUP")), bad)
		}
	})

	It("refuses to start in a deployment without a request-hash key, current first", Label(testsupport.Req(27)), func() {
		_, err := apiserver.Load(nil, getenv(map[string]string{"THRESH_ENV": "aws"}))
		Expect(err).To(MatchError(ContainSubstring("THRESH_KMS_HASH_KEYS is required")))
		s, err := apiserver.Load(nil, getenv(map[string]string{"THRESH_ENV": "aws", "THRESH_KMS_HASH_KEYS": "alias/new,alias/old"}))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.KMSHashKeys).To(Equal([]string{"alias/new", "alias/old"}))
	})

	It("answers 404 on the development route when it isn't enabled", func(ctx SpecContext) {
		s, err := apiserver.Load(nil, getenv(nil))
		Expect(err).NotTo(HaveOccurred())
		h, err := apiserver.Wire(ctx, s)
		Expect(err).NotTo(HaveOccurred())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/dev/v1/builds", nil))
		Expect(rec.Code).To(Equal(http.StatusNotFound))
	})

	It("refuses a streaming procedure on the HTTP API entry and serves it on the stream entry", Label(testsupport.Req(33)), func(ctx SpecContext) {
		for entry, code := range map[string]int{"http": http.StatusNotFound, "stream": http.StatusOK, "any": http.StatusOK} {
			s, err := apiserver.Load(nil, getenv(map[string]string{"THRESH_ENTRY": entry}))
			Expect(err).NotTo(HaveOccurred())
			h, err := apiserver.Wire(ctx, s)
			Expect(err).NotTo(HaveOccurred())
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/thresh.v1.LogService/WatchLog", strings.NewReader("{}"))
			req.Header.Set("Content-Type", "application/connect+json")
			h.ServeHTTP(rec, req)
			Expect(rec.Code).To(Equal(code), entry)
			if entry != "http" {
				Expect(rec.Body.String()).To(ContainSubstring("unauthenticated"), "it reaches the handler, which wants a token")
			}
		}
	})

	It("gives the any entry a buffered handler that refuses a streaming procedure and a streamed one that serves it", Label(testsupport.Req(33)), func(ctx SpecContext) {
		s, err := apiserver.Load(nil, getenv(nil))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Entry).To(Equal("any"), "the default, so one function serves the HTTP API and the stream mapping")
		buffered, streamed, err := apiserver.Handlers(ctx, s)
		Expect(err).NotTo(HaveOccurred())
		for _, c := range []struct {
			h    http.Handler
			code int
		}{{buffered, http.StatusNotFound}, {streamed, http.StatusOK}} {
			h, code := c.h, c.code
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/thresh.v1.LogService/WatchLog", strings.NewReader("{}"))
			req.Header.Set("Content-Type", "application/connect+json")
			h.ServeHTTP(rec, req)
			Expect(rec.Code).To(Equal(code))
		}
	})

	It("answers a native API call without a token unauthenticated, before reading any state", Label(testsupport.Req(31)), func(ctx SpecContext) {
		s, err := apiserver.Load(nil, getenv(nil))
		Expect(err).NotTo(HaveOccurred())
		h, err := apiserver.Wire(ctx, s)
		Expect(err).NotTo(HaveOccurred())
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/thresh.v1.OperatorService/ListTokens", strings.NewReader("{}"))
		req.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(rec, req)
		Expect(rec.Code).To(Equal(http.StatusUnauthorized))
		Expect(rec.Body.String()).To(ContainSubstring(`"code":"unauthenticated"`))
	})
})
