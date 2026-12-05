package items

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"

	"github.com/steading-ai/thresh/internal/domain/cache"
	"github.com/steading-ai/thresh/internal/store"
)

// The sort key prefix of a scope's cache entries, and the sort key of a
// cache upload.
const (
	cacheEntryPrefix = "ENTRY#"
	cacheUploadSK    = "CACHEUPLOAD"
)

// cacheHash is the first 64 bits of s's SHA-256, in hex. Keys hold these
// rather than the values, which may hold anything and run to
// cache.MaxValue bytes; the item holds the values, which a read compares,
// so a collision reads as a miss.
func cacheHash(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:8])
}

// CacheScopeKey is the partition of the entries of a scope:
// `CACHE#<clusterID>#<registry>#<pipelineID>`.
func CacheScopeKey(s cache.Scope) string {
	return "CACHE#" + s.ClusterID + "#" + s.Registry + "#" + s.PipelineID
}

// cachePathsHash is the hash of a sorted set of target paths, each
// length-prefixed so no two sets share an encoding.
func cachePathsHash(paths []string) string {
	var b strings.Builder
	for _, p := range paths {
		fmt.Fprintf(&b, "%d:%s", len(p), p)
	}
	return cacheHash(b.String())
}

// cacheSKPrefix is the sort key prefix every entry with paths and a key
// starting with values shares: the paths' hash, then each value's hash
// followed by `/`.
func cacheSKPrefix(paths, values []string) string {
	var b strings.Builder
	b.WriteString(cacheEntryPrefix + cachePathsHash(paths) + "#")
	for _, v := range values {
		b.WriteString(cacheHash(v) + "/")
	}
	return b.String()
}

// CacheEntryKey is the item key of the entry at a in s.
func CacheEntryKey(s cache.Scope, a cache.Address) store.Key {
	return store.Key{PK: CacheScopeKey(s), SK: cacheSKPrefix(a.Paths, a.Values())}
}

// CacheUploadKey is the item key of the upload id: `CACHEUPLOAD#<id>` /
// `CACHEUPLOAD`. A commit names only the upload, so it has its own
// partition.
func CacheUploadKey(id string) store.Key {
	return store.Key{PK: "CACHEUPLOAD#" + id, SK: cacheUploadSK}
}

// CacheKeyPart is one part of a cache key.
type CacheKeyPart struct {
	Value     string `dynamodbav:"value"`
	Mandatory bool   `dynamodbav:"mandatory"`
}

// CacheEntry is a committed cache entry: `CACHE#<cluster>#<registry>#<pipeline>`
// / `ENTRY#<paths hash>#<value hash>/…`. The table's TTL removes it after
// expires_at, and reads ignore it from then.
type CacheEntry struct {
	ClusterID    string         `dynamodbav:"cluster_id"`
	Registry     string         `dynamodbav:"registry"`
	PipelineID   string         `dynamodbav:"pipeline_id"`
	PipelineSlug string         `dynamodbav:"pipeline_slug"`
	Paths        []string       `dynamodbav:"target_paths"`
	CacheKey     []CacheKeyPart `dynamodbav:"cache_key"`
	Algorithm    string         `dynamodbav:"algorithm"`
	Digest       string         `dynamodbav:"digest"`
	FileSize     int64          `dynamodbav:"file_size"`
	Compression  string         `dynamodbav:"compression,omitempty"`
	Platform     string         `dynamodbav:"platform,omitempty"`
	UploadID     string         `dynamodbav:"upload_id"`
	CommittedAt  string         `dynamodbav:"committed_at"`
	// ExpiresAt is when the entry expires, in epoch seconds: the table's
	// TTL attribute.
	ExpiresAt int64 `dynamodbav:"expires_at"`
}

// Key implements Keyed.
func (e CacheEntry) Key() store.Key { return CacheEntryKey(e.scope(), e.address()) }

func (e CacheEntry) scope() cache.Scope {
	return cache.Scope{ClusterID: e.ClusterID, Registry: e.Registry, PipelineID: e.PipelineID, PipelineSlug: e.PipelineSlug}
}

func (e CacheEntry) address() cache.Address {
	a := cache.Address{Paths: e.Paths}
	for _, p := range e.CacheKey {
		a.Key = append(a.Key, cache.KeyPart{Value: p.Value, Mandatory: p.Mandatory})
	}
	return a
}

// CacheUpload is a created cache entry waiting for its commit, kept after
// it until expires_at so a repeated commit is recognised.
type CacheUpload struct {
	ID string `dynamodbav:"id"`
	CacheEntry
	CreatedAt string `dynamodbav:"created_at"`
	Committed bool   `dynamodbav:"committed"`
}

// Key implements Keyed.
func (u CacheUpload) Key() store.Key { return CacheUploadKey(u.ID) }

func cacheFields(s cache.Scope, a cache.Address, b cache.Blob, platform, uploadID string, expires time.Time) CacheEntry {
	e := CacheEntry{
		ClusterID: s.ClusterID, Registry: s.Registry, PipelineID: s.PipelineID, PipelineSlug: s.PipelineSlug,
		Paths: a.Paths, Algorithm: b.Algorithm, Digest: b.Digest, FileSize: b.FileSize, Compression: b.Compression,
		Platform: platform, UploadID: uploadID, ExpiresAt: expires.Unix(),
	}
	for _, p := range a.Key {
		e.CacheKey = append(e.CacheKey, CacheKeyPart{Value: p.Value, Mandatory: p.Mandatory})
	}
	return e
}

func (e CacheEntry) domain() (cache.Entry, error) {
	committed, err := parseTime(e.CommittedAt)
	if err != nil {
		return cache.Entry{}, err
	}
	return cache.Entry{
		Scope: e.scope(), Address: e.address(),
		Blob:     cache.Blob{Algorithm: e.Algorithm, Digest: e.Digest, FileSize: e.FileSize, Compression: e.Compression},
		Platform: e.Platform, UploadID: e.UploadID, CommittedAt: committed, ExpiresAt: time.Unix(e.ExpiresAt, 0).UTC(),
	}, nil
}

// Caches implements cache.Store on the table.
type Caches struct {
	Table *store.Table
}

var _ cache.Store = Caches{}

// cacheGet reads the item at key into a T, strongly consistent, wrapping
// cache.ErrNotFound when there is none.
func cacheGet[T any](ctx context.Context, t *store.Table, key store.Key) (T, error) {
	var zero T
	it, err := t.Get(ctx, key, true)
	if errors.Is(err, store.ErrNotFound) {
		return zero, fmt.Errorf("items: %s: %w", key, cache.ErrNotFound)
	}
	if err != nil {
		return zero, err
	}
	return Decode[T](it)
}

// Job implements cache.Store: the job's pipeline, and the pipeline's
// cluster, which is the job's.
func (c Caches) Job(ctx context.Context, id string) (cache.Job, error) {
	j, err := cacheGet[Job](ctx, c.Table, JobKey(id))
	if err != nil {
		return cache.Job{}, err
	}
	p, err := cacheGet[Pipeline](ctx, c.Table, PipelineKey(j.PipelineID))
	if err != nil {
		return cache.Job{}, err
	}
	return cache.Job{ID: j.ID, PipelineID: p.ID, PipelineSlug: p.Slug, ClusterID: p.ClusterID}, nil
}

// Entry implements cache.Store.
func (c Caches) Entry(ctx context.Context, s cache.Scope, a cache.Address) (cache.Entry, error) {
	e, err := cacheGet[CacheEntry](ctx, c.Table, CacheEntryKey(s, a))
	if err != nil {
		return cache.Entry{}, err
	}
	if !e.address().Same(a) {
		return cache.Entry{}, fmt.Errorf("items: cache entry %s holds another address: %w", e.Key(), cache.ErrNotFound)
	}
	return e.domain()
}

// Prefix implements cache.Store, reading the range of sort keys the
// prefix's hashes share.
func (c Caches) Prefix(ctx context.Context, s cache.Scope, paths, values []string, at time.Time, limit int) ([]cache.Entry, bool, error) {
	from := cacheSKPrefix(paths, values)
	var out []cache.Entry
	more := false
	// Hex digits and `/` all sort before `~`.
	err := c.Table.Pages(ctx, CacheScopeKey(s), from, from+"~", true, 0, func(its []store.Item) (bool, error) {
		for _, it := range its {
			e, err := Decode[CacheEntry](it)
			if err != nil {
				return false, err
			}
			v := e.address().Values()
			// An expired entry stays until the table's TTL removes it,
			// which may be days later.
			if e.ExpiresAt <= at.Unix() || !slices.Equal(e.Paths, paths) || len(v) < len(values) || !slices.Equal(v[:len(values)], values) {
				continue
			}
			if len(out) == limit {
				more = true
				return false, nil
			}
			d, err := e.domain()
			if err != nil {
				return false, err
			}
			out = append(out, d)
		}
		return true, nil
	})
	return out, more, err
}

// PutUpload implements cache.Store.
func (c Caches) PutUpload(ctx context.Context, u cache.Upload) error {
	it, err := Encode(CacheUpload{
		ID: u.ID, CacheEntry: cacheFields(u.Scope, u.Address, u.Blob, u.Platform, u.ID, u.ExpiresAt), CreatedAt: Time(u.CreatedAt),
	})
	if err != nil {
		return err
	}
	return c.Table.Create(ctx, it)
}

// Upload implements cache.Store.
func (c Caches) Upload(ctx context.Context, id string) (cache.Upload, error) {
	u, err := cacheGet[CacheUpload](ctx, c.Table, CacheUploadKey(id))
	if err != nil {
		return cache.Upload{}, err
	}
	created, err := parseTime(u.CreatedAt)
	if err != nil {
		return cache.Upload{}, err
	}
	return cache.Upload{
		ID: u.ID, Scope: u.scope(), Address: u.address(),
		Blob:     cache.Blob{Algorithm: u.Algorithm, Digest: u.Digest, FileSize: u.FileSize, Compression: u.Compression},
		Platform: u.Platform, CreatedAt: created, ExpiresAt: time.Unix(u.ExpiresAt, 0).UTC(), Committed: u.Committed,
	}, nil
}

// Commit implements cache.Store: the entry, replacing any, and the
// upload's mark, in one transaction conditioned on the upload not being
// committed. Only that condition failing is ErrConflict; a transaction
// cancelled for another reason, such as throttling or a conflict with
// another transaction, is returned as it is, for the agent to retry.
func (c Caches) Commit(ctx context.Context, u cache.Upload, e cache.Entry) error {
	fields := cacheFields(e.Scope, e.Address, e.Blob, e.Platform, e.UploadID, e.ExpiresAt)
	fields.CommittedAt = Time(e.CommittedAt)
	it, err := Encode(fields)
	if err != nil {
		return err
	}
	tx := new(store.Tx).Put(it, expression.ConditionBuilder{}).Update(CacheUploadKey(u.ID),
		expression.Set(expression.Name("committed"), expression.Value(true)),
		expression.Name("committed").Equal(expression.Value(false)))
	err = c.Table.Write(ctx, tx)
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed {
		return fmt.Errorf("items: cache upload %s: %w: %w", u.ID, cache.ErrConflict, err)
	}
	return err
}

// cacheGuard is the condition that an entry exists and, when uploadID isn't
// empty, has it.
func cacheGuard(uploadID string) expression.ConditionBuilder {
	c := expression.AttributeExists(expression.Name("pk"))
	if uploadID != "" {
		c = c.And(expression.Name("upload_id").Equal(expression.Value(uploadID)))
	}
	return c
}

// Delete implements cache.Store.
func (c Caches) Delete(ctx context.Context, s cache.Scope, a cache.Address, uploadID string) (bool, error) {
	if _, err := c.Entry(ctx, s, a); errors.Is(err, cache.ErrNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	err := c.Table.Write(ctx, new(store.Tx).Delete(CacheEntryKey(s, a), cacheGuard(uploadID)))
	var txErr *store.TxError
	if errors.As(err, &txErr) && txErr.Code == store.CodeConditionalCheckFailed {
		return false, nil
	}
	return err == nil, err
}

// Refresh implements cache.Store.
func (c Caches) Refresh(ctx context.Context, s cache.Scope, a cache.Address, uploadID string, expires time.Time) (bool, error) {
	if _, err := c.Entry(ctx, s, a); errors.Is(err, cache.ErrNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	_, err := c.Table.Update(ctx, CacheEntryKey(s, a),
		expression.Set(expression.Name("expires_at"), expression.Value(expires.Unix())), cacheGuard(uploadID))
	var cond *store.ConditionError
	if errors.Is(err, store.ErrNotFound) || errors.As(err, &cond) {
		return false, nil
	}
	return err == nil, err
}
