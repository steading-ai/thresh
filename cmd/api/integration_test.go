package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/cli"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/log"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/adapters/kms"
	adaptsecrets "github.com/steading-ai/thresh/internal/adapters/secrets"
	"github.com/steading-ai/thresh/internal/api"
	"github.com/steading-ai/thresh/internal/api/webhook"
	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/secret"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/nativecli"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("The native API through the gateway", Ordered, Label(testsupport.Integration, testsupport.Req(31), testsupport.Req(34)), func() {
	var (
		operate   string
		operateID string
		gateway   string
		table     *store.Table
		operator  threshv1connect.OperatorServiceClient
		builds    threshv1connect.BuildServiceClient
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx, "api")
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			GinkgoT().Setenv(k, v)
		}
		var err error
		table, err = store.Open(ctx, store.Options{Table: defs.Thresh.Name})
		Expect(err).NotTo(HaveOccurred())
		tokens := &apitoken.Service{Store: items.APITokens{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
		bootstrap, bearer, err := tokens.Issue(ctx, apitoken.Token{Description: "the bootstrap token", Scope: apitoken.Operate}, nil)
		Expect(err).NotTo(HaveOccurred())
		operate, operateID = bearer, bootstrap.ID
		gateway = e.Gateway
		client := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, e.Gateway))
		operator = threshv1connect.NewOperatorServiceClient(client)
		builds = threshv1connect.NewBuildServiceClient(client)
	})

	as := func(ctx context.Context, bearer string) context.Context {
		ctx, info := connect.NewClientContext(ctx)
		if bearer != "" {
			info.RequestHeader().Set("Authorization", "Bearer "+bearer)
		}
		return ctx
	}

	It("admits the bootstrap operator token to operate procedures, such as creating a queue", func(ctx SpecContext) {
		_, err := operator.CreateQueue(as(ctx, operate), &threshv1.CreateQueueRequest{})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument), "admitted, and refused only for the empty queue: %v", err)
		_, err = operator.ListTokens(as(ctx, operate), &threshv1.ListTokensRequest{})
		Expect(err).NotTo(HaveOccurred())
	})

	It("hashes a receipt's request under the key derived from the stack's KMS key, never unkeyed", Label(testsupport.Req(27)), func(ctx SpecContext) {
		req := &threshv1.CreateTokenRequest{
			Token: &threshv1.Token{Description: "hashed under a key", Scope: threshv1.Scope_SCOPE_READ}, RequestId: ids.ULID(time.Now()),
		}
		_, err := operator.CreateToken(as(ctx, operate), req)
		Expect(err).NotTo(HaveOccurred())
		procedure := threshv1connect.OperatorServiceCreateTokenProcedure
		r, ok, err := store.Receipts{Table: table}.Lookup(ctx, idempotency.Key{Principal: "token:" + operateID, Procedure: procedure, RequestID: req.GetRequestId()})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
		keys, err := kms.OpenHashKeys(ctx, defs.RequestHash.Alias())
		Expect(err).NotTo(HaveOccurred())
		Expect(r.Hash).To(Equal(idempotency.KeyedHash(keys[0], procedure, req)))
		Expect(r.Hash).NotTo(Equal(idempotency.Hash(procedure, req)))
	})

	It("changes a secret's value through the thresh CLI's secret update, from flags or a file", Label(testsupport.Req(29)), func(ctx SpecContext) {
		suffix := strings.ToLower(ids.ULID(time.Now()))
		cl, err := operator.CreateCluster(as(ctx, operate), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: "secrets-" + suffix}})
		Expect(err).NotTo(HaveOccurred())
		pl, err := operator.CreatePipeline(as(ctx, operate), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: "secrets-" + suffix, ClusterId: cl.GetCluster().GetClusterId(), Repository: "https://github.com/thresh-test/secrets.git", DefaultBranch: "main",
		}})
		Expect(err).NotTo(HaveOccurred())

		thresh := func(stdin string, args ...string) {
			GinkgoHelper()
			env := map[string]string{"THRESH_ENDPOINT": gateway, "THRESH_TOKEN": operate}
			root, err := nativecli.Root(func(k string) string { return env[k] }, "v0.0.0")
			Expect(err).NotTo(HaveOccurred())
			var out, errOut bytes.Buffer
			Expect(cli.Run(root, args, strings.NewReader(stdin), &out, &errOut)).To(Equal(0), "thresh %v: %s", args, errOut.String())
		}
		stored, err := items.Config{Table: table}.PipelineSlugged(ctx, pl.GetPipeline().GetSlug())
		Expect(err).NotTo(HaveOccurred())
		params, err := adaptsecrets.Open(ctx)
		Expect(err).NotTo(HaveOccurred())
		value := func() string {
			GinkgoHelper()
			v, err := params.Get(ctx, secret.Name(secret.Scope{Kind: secret.Pipeline, ID: stored.ID}, "GHCR_TOKEN"))
			Expect(err).NotTo(HaveOccurred())
			return v
		}
		named := fmt.Sprintf(`{"pipeline_slug":%q,"key":"GHCR_TOKEN"}`, pl.GetPipeline().GetSlug())

		slug := pl.GetPipeline().GetSlug()
		thresh("", "secret", "create", "--pipeline-slug", slug, "--key", "GHCR_TOKEN", "--value", "first")
		Expect(value()).To(Equal("first"))
		thresh("", "secret", "update", "--pipeline-slug", slug, "--key", "GHCR_TOKEN", "--value", "second")
		Expect(value()).To(Equal("second"))
		thresh(fmt.Sprintf(`{"secret":%s,"value":"third"}`, named), "secret", "update", "--file", "-")
		Expect(value()).To(Equal("third"))
	})

	It("creates and updates a cluster, a queue and a pipeline through the thresh CLI's flag per field", Label(testsupport.Req(29)), func(ctx SpecContext) {
		thresh := func(args ...string) map[string]any {
			GinkgoHelper()
			env := map[string]string{"THRESH_ENDPOINT": gateway, "THRESH_TOKEN": operate}
			root, err := nativecli.Root(func(k string) string { return env[k] }, "v0.0.0")
			Expect(err).NotTo(HaveOccurred())
			var out, errOut bytes.Buffer
			Expect(cli.Run(root, append(args, "-o", "json"), strings.NewReader(""), &out, &errOut, cli.WithContext(ctx))).To(Equal(0), "thresh %v: %s", args, errOut.String())
			var got map[string]any
			Expect(json.Unmarshal(out.Bytes(), &got)).To(Succeed())
			return got
		}
		field := func(m map[string]any, resource, name string) any {
			GinkgoHelper()
			Expect(m).To(HaveKey(resource))
			return m[resource].(map[string]any)[name]
		}
		suffix := strings.ToLower(ids.ULID(time.Now()))

		cluster := field(thresh("cluster", "create", "--name", "flags-"+suffix), "cluster", "cluster_id").(string)
		Expect(field(thresh("cluster", "update", "--cluster-id", cluster, "--description", "renamed"), "cluster", "description")).To(Equal("renamed"))

		queue := field(thresh("queue", "create", "--cluster-id", cluster, "--key", "flags-"+suffix,
			"--template", `{"image":"i","vcpu_millis":1000,"memory_mib":2048,"disk_mib":10240,"arch":"arm64"}`), "queue", "queue_id").(string)
		Expect(field(thresh("queue", "update", "--queue-id", queue, "--description", "more"), "queue", "description")).To(Equal("more"))

		slug := "flags-" + suffix
		thresh("pipeline", "create", "--slug", slug, "--cluster-id", cluster, "--repository", "https://github.com/thresh-test/flags.git", "--default-branch", "main")
		updated := thresh("pipeline", "update", "--slug", slug, "--cancel-running-branch-builds", "--cancel-running-branch-builds-filter", "!main")
		Expect(field(updated, "pipeline", "cancel_running_branch_builds")).To(BeTrue())
		Expect(field(updated, "pipeline", "cancel_running_branch_builds_filter")).To(Equal("!main"))
		Expect(field(updated, "pipeline", "repository")).To(Equal("https://github.com/thresh-test/flags.git"), "a field the flags don't name is kept")
	})

	It("builds a signed push of a pipeline's repository once per delivery, and refuses an unsigned one", Label(testsupport.Req(30)), func(ctx SpecContext) {
		secrets, err := adaptsecrets.Open(ctx)
		Expect(err).NotTo(HaveOccurred())
		const webhookSecret = "integration_test.go's webhook secret"
		Expect(secrets.Put(ctx, webhook.SecretParameter, webhookSecret)).To(Succeed())

		suffix := strings.ToLower(ids.ULID(time.Now()))
		cl, err := operator.CreateCluster(as(ctx, operate), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: "hook-" + suffix}})
		Expect(err).NotTo(HaveOccurred())
		_, err = operator.CreateQueue(as(ctx, operate), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{
			ClusterId: cl.GetCluster().GetClusterId(), Key: "default", ClusterDefault: true,
			Template: &threshv1.EnvironmentTemplate{Backend: "synthetic", Image: "synthetic", VcpuMillis: 100, MemoryMib: 64, Arch: "arm64", ExpectedMinutes: 10},
		}})
		Expect(err).NotTo(HaveOccurred())
		repo := "thresh-test/hook-" + suffix
		_, err = operator.CreatePipeline(as(ctx, operate), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: "hook-" + suffix, ClusterId: cl.GetCluster().GetClusterId(), Repository: "git@github.com:" + repo + ".git", DefaultBranch: "main",
		}})
		Expect(err).NotTo(HaveOccurred())
		// The webhook finds a repository's pipelines through the table's
		// parent index, which a new pipeline reaches eventually; until it
		// does a delivery builds nothing, so the spec waits as a sender
		// would have to.
		Eventually(ctx, func(g Gomega) {
			listed, err := operator.ListPipelines(as(ctx, operate), &threshv1.ListPipelinesRequest{ClusterId: cl.GetCluster().GetClusterId()})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(listed.GetPipelines()).To(HaveLen(1))
		}).WithTimeout(30 * time.Second).WithPolling(200 * time.Millisecond).Should(Succeed())

		body := fmt.Appendf(nil, `{"ref":"refs/heads/main","after":"0123456789abcdef0123456789abcdef01234567","deleted":false,
			"head_commit":{"message":"from a webhook"},"repository":{"full_name":%q,"clone_url":"https://github.com/%s.git"}}`, repo, repo)
		deliver := func(delivery, signature string) (int, webhook.Response) {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, gateway+webhook.Path, bytes.NewReader(body))
			Expect(err).NotTo(HaveOccurred())
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-GitHub-Event", "push")
			req.Header.Set("X-GitHub-Delivery", delivery)
			if signature != "" {
				req.Header.Set("X-Hub-Signature-256", signature)
			}
			res, err := http.DefaultClient.Do(req)
			Expect(err).NotTo(HaveOccurred())
			defer func() { _ = res.Body.Close() }()
			var out webhook.Response
			if res.StatusCode == http.StatusAccepted {
				Expect(json.NewDecoder(res.Body).Decode(&out)).To(Succeed())
			}
			return res.StatusCode, out
		}
		m := hmac.New(sha256.New, []byte(webhookSecret))
		m.Write(body)
		signed := "sha256=" + hex.EncodeToString(m.Sum(nil))

		code, first := deliver("delivery-"+suffix, signed)
		Expect(code).To(Equal(http.StatusAccepted))
		Expect(first.Builds).To(HaveLen(1))
		Expect(first.Builds[0].PipelineSlug).To(Equal("hook-" + suffix))
		got, err := builds.GetBuild(as(ctx, operate), &threshv1.GetBuildRequest{BuildId: first.Builds[0].BuildID})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetBuild().GetCommit()).To(Equal("0123456789abcdef0123456789abcdef01234567"))
		Expect(got.GetBuild().GetBranch()).To(Equal("main"))
		Expect(got.GetBuild().GetMessage()).To(Equal("from a webhook"))

		code, again := deliver("delivery-"+suffix, signed)
		Expect(code).To(Equal(http.StatusAccepted))
		Expect(again).To(Equal(first), "a redelivery answers the first delivery's build")
		listed, err := builds.ListBuilds(as(ctx, operate), &threshv1.ListBuildsRequest{PipelineSlug: "hook-" + suffix})
		Expect(err).NotTo(HaveOccurred())
		Expect(listed.GetBuilds()).To(HaveLen(1), "and builds nothing again")

		code, _ = deliver("unsigned-"+suffix, "")
		Expect(code).To(Equal(http.StatusUnauthorized))
	})

	It("issues a read token that reads, can't submit, and stops working once revoked", func(ctx SpecContext) {
		res, err := operator.CreateToken(as(ctx, operate), &threshv1.CreateTokenRequest{
			Token: &threshv1.Token{Description: "a reader", Scope: threshv1.Scope_SCOPE_READ}, RequestId: ids.ULID(time.Now()),
		})
		Expect(err).NotTo(HaveOccurred())
		read := res.GetBearer()
		Expect(read).To(HavePrefix(apitoken.Prefix))

		_, err = builds.GetBuild(as(ctx, read), &threshv1.GetBuildRequest{BuildId: "b"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound), "admitted, to a build that doesn't exist: %v", err)
		_, err = builds.SubmitBuild(as(ctx, read), &threshv1.SubmitBuildRequest{})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodePermissionDenied), "%v", err)
		Expect(err.Error()).To(ContainSubstring(`needs scope "submit"`))

		_, err = operator.RevokeToken(as(ctx, operate), &threshv1.RevokeTokenRequest{TokenId: res.GetToken().GetTokenId()})
		Expect(err).NotTo(HaveOccurred())
		_, err = builds.GetBuild(as(ctx, read), &threshv1.GetBuildRequest{BuildId: "b"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnauthenticated), "the very next request: %v", err)
	})

	It("refuses a call with no token, and a job token, as unauthenticated", Label(testsupport.Req(24)), func(ctx SpecContext) {
		job, err := creds.Opaque(creds.PrefixJob)
		Expect(err).NotTo(HaveOccurred())
		for _, bearer := range []string{"", job} {
			_, err := builds.GetBuild(as(ctx, bearer), &threshv1.GetBuildRequest{BuildId: "b"})
			Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnauthenticated), "%q: %v", bearer, err)
		}
	})
})

var _ = Describe("The token procedures over the table", Ordered, Label(testsupport.Integration, testsupport.Req(31), testsupport.Req(27)), func() {
	var (
		table    *store.Table
		base     string
		operate  string
		operator threshv1connect.OperatorServiceClient
		ownerID  string
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx)
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			GinkgoT().Setenv(k, v)
		}
		var err error
		table, err = store.Open(ctx, store.Options{Table: defs.Thresh.Name})
		Expect(err).NotTo(HaveOccurred())
		tokens := &apitoken.Service{Store: items.APITokens{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
		var owner apitoken.Token
		owner, operate, err = tokens.Issue(ctx, apitoken.Token{Description: "the operator", Scope: apitoken.Operate}, nil)
		Expect(err).NotTo(HaveOccurred())
		ownerID = owner.ID
		mux := http.NewServeMux()
		connecthttp.Mount(mux, api.NewServer(api.Options{
			Tokens: tokens, Receipts: store.Receipts{Table: table}, Logger: log.Open(log.Options{Writer: io.Discard}),
		}))
		srv := httptest.NewServer(mux)
		DeferCleanup(srv.Close)
		base = srv.URL
		operator = threshv1connect.NewOperatorServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, base)))
	})

	as := func(ctx context.Context, bearer string) context.Context {
		ctx, info := connect.NewClientContext(ctx)
		info.RequestHeader().Set("Authorization", "Bearer "+bearer)
		return ctx
	}

	create := func(ctx context.Context, rid string) *threshv1.CreateTokenResponse {
		GinkgoHelper()
		res, err := operator.CreateToken(as(ctx, operate), &threshv1.CreateTokenRequest{
			Token: &threshv1.Token{Description: "a reader", Scope: threshv1.Scope_SCOPE_READ}, RequestId: rid,
		})
		Expect(err).NotTo(HaveOccurred())
		return res
	}

	It("commits CreateToken's receipt with the token, and the receipt never holds the bearer", func(ctx SpecContext) {
		rid := ids.ULID(time.Now())
		first := create(ctx, rid)
		Expect(first.GetBearer()).NotTo(BeEmpty())
		again := create(ctx, rid)
		Expect(again.GetToken().GetTokenId()).To(Equal(first.GetToken().GetTokenId()))
		Expect(again.GetBearer()).To(BeEmpty())
		it, err := table.Get(ctx, store.ReceiptKey(idempotency.Key{
			Principal: "token:" + ownerID, Procedure: threshv1connect.OperatorServiceCreateTokenProcedure, RequestID: rid,
		}), true)
		Expect(err).NotTo(HaveOccurred())
		Expect(fmt.Sprint(it)).NotTo(ContainSubstring(strings.TrimPrefix(first.GetBearer(), apitoken.Prefix)))
		Expect(fmt.Sprint(it)).To(ContainSubstring("response"))
	})

	It("answers concurrent revocations of one token alike, with one request_id or several", func(ctx SpecContext) {
		for _, shared := range []bool{true, false} {
			id := create(ctx, "").GetToken().GetTokenId()
			rid := ids.ULID(time.Now())
			var (
				wg  sync.WaitGroup
				mu  sync.Mutex
				ats []time.Time
			)
			for i := range 4 {
				wg.Go(func() {
					defer GinkgoRecover()
					r := rid
					if !shared {
						r = fmt.Sprintf("%s-%d", rid, i)
					}
					res, err := operator.RevokeToken(as(ctx, operate), &threshv1.RevokeTokenRequest{TokenId: id, RequestId: r})
					Expect(err).NotTo(HaveOccurred(), "shared request_id %v", shared)
					mu.Lock()
					defer mu.Unlock()
					ats = append(ats, res.GetToken().GetRevokedAt().AsTime())
				})
			}
			wg.Wait()
			Expect(ats).To(HaveLen(4))
			for _, at := range ats {
				Expect(at).To(Equal(ats[0]), "shared request_id %v", shared)
			}
		}
	})

	It("serves ListTokens by Connect GET, to an operate token and not a read token", func(ctx SpecContext) {
		read := create(ctx, "").GetBearer()
		get := func(bearer string) int {
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet,
				base+threshv1connect.OperatorServiceListTokensProcedure+"?connect=v1&encoding=json&message=%7B%7D", nil)
			req.Header.Set("Authorization", "Bearer "+bearer)
			resp, err := http.DefaultClient.Do(req)
			Expect(err).NotTo(HaveOccurred())
			_ = resp.Body.Close()
			return resp.StatusCode
		}
		Expect(get(operate)).To(Equal(http.StatusOK))
		Expect(get(read)).To(Equal(http.StatusForbidden))
	})
})
