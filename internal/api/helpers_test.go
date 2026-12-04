package api_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/log"
	"google.golang.org/protobuf/proto"

	"github.com/steading-ai/thresh/internal/api"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/creds/apitoken/apitokentest"
)

// receipts is an in-memory idempotency.Store: a receipt becomes visible
// when the token store commits the write that holds it.
type receipts struct {
	mu   sync.Mutex
	byID map[idempotency.Key]idempotency.Receipt
}

type pending struct {
	key     idempotency.Key
	receipt idempotency.Receipt
}

func (r *receipts) Lookup(_ context.Context, k idempotency.Key) (idempotency.Receipt, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	got, ok := r.byID[k]
	return got, ok, nil
}

func (r *receipts) ReceiptWrite(k idempotency.Key, hash [32]byte, response []byte, expiresAt time.Time) (idempotency.Write, error) {
	return pending{key: k, receipt: idempotency.Receipt{Hash: hash, Response: response, ExpiresAt: expiresAt}}, nil
}

func (r *receipts) commit(w idempotency.Write) {
	p := w.(pending)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byID == nil {
		r.byID = map[idempotency.Key]idempotency.Receipt{}
	}
	r.byID[p.key] = p.receipt
}

// id is the nth token ID the world issues, a valid ULID.
func id(n int) string { return fmt.Sprintf("%026d", n) }

// world is a native API server over in-memory stores.
type world struct {
	tokens   *apitoken.Service
	store    *apitokentest.Memory
	receipts *receipts
	server   *connect.Server
	now      time.Time
	logs     *syncBuffer
}

// syncBuffer is a bytes.Buffer safe for concurrent writes.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newWorld() *world {
	w := &world{store: &apitokentest.Memory{}, receipts: &receipts{}, now: time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC), logs: &syncBuffer{}}
	w.store.Committed = w.receipts.commit
	n := 0
	w.tokens = &apitoken.Service{
		Store: w.store,
		NewID: func() string { n++; return id(n) },
		Now:   func() time.Time { return w.now },
	}
	w.server = api.NewServer(api.Options{
		Tokens: w.tokens, Receipts: w.receipts,
		Logger: log.Open(log.Options{Writer: w.logs, Format: log.JSON}),
	})
	return w
}

// issue issues a token of scope and returns its ID and bearer.
func (w *world) issue(ctx context.Context, t apitoken.Token) (string, string) {
	if t.Description == "" {
		t.Description = "a spec"
	}
	issued, bearer, err := w.tokens.Issue(ctx, t, nil)
	Expect(err).NotTo(HaveOccurred())
	return issued.ID, bearer
}

// stream is a server stream holding one request message.
type stream struct {
	req  proto.Message
	read bool
	sent []any
}

func (s *stream) Receive(msg any) error {
	if s.read {
		return io.EOF
	}
	s.read = true
	dst := msg.(proto.Message)
	proto.Reset(dst)
	if s.req != nil {
		proto.Merge(dst, s.req)
	}
	return nil
}

func (s *stream) SendHeaders() error { return nil }

func (s *stream) Send(msg any) error {
	s.sent = append(s.sent, msg)
	return nil
}

// call calls procedure with req, presenting authorization as the
// Authorization header when it isn't empty, and returns what it sent.
func (w *world) call(ctx context.Context, procedure, authorization string, req proto.Message) ([]any, error) {
	info := &connect.CallInfo{}
	if authorization != "" {
		info.RequestHeader().Set("Authorization", authorization)
	}
	s := &stream{req: req}
	err := w.server.Call(ctx, procedure, info, s)
	return s.sent, err
}
