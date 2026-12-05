package logs

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"container/heap"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"time"
)

// InlineLimit is the largest gzip body stored in a chunk's item; a larger
// one goes to an object (docs/adr/0008-log-storage.md "Write").
const InlineLimit = 7 << 10

// DefaultMaxChunkSize caps a chunk's uncompressed size when Service sets
// none: the agent's chunks are at most chunks_max_size_bytes, 1 MiB by
// default (docs/adr/0008-log-storage.md "Defaults"), and this leaves room
// for a core client's unsplit chunk while bounding what one request can
// make the edge decompress.
const DefaultMaxChunkSize = 8 << 20

// MaxSequence is the largest sequence a chunk may have: sequences are
// keyed in ten digits, which sort in order only below 10^10.
const MaxSequence = 9_999_999_999

// DefaultMaxChunks caps a log's sequences, and so its chunks, when
// Service sets none (docs/adr/0008-log-storage.md "Defaults").
const DefaultMaxChunks = 1 << 18

// ExpiryMargin is the compactor's window past the longest a job may run
// (docs/adr/0008-log-storage.md "Write").
const ExpiryMargin = 48 * time.Hour

// Service holds the log use cases.
type Service struct {
	Store Store
	Blobs Blobs
	// MaxJobRuntime is the longest a job may run, which with two days
	// sets when a chunk may expire.
	MaxJobRuntime time.Duration
	// MaxLogSize caps a log's length in bytes; 0 for no cap.
	MaxLogSize uint64
	// MaxChunkSize caps a chunk's uncompressed size; DefaultMaxChunkSize
	// when 0.
	MaxChunkSize uint64
	// MaxChunks is the highest sequence a chunk may have, so a log holds
	// at most MaxChunks+1 chunks, from sequence 0; DefaultMaxChunks when
	// 0.
	MaxChunks uint64
	// Now is the clock; time.Now when nil.
	Now func() time.Time
	// ClaimFor is how long a compaction's claim on a log lasts; it must
	// be at least the longest a compaction can run, so a claim outlives
	// the compaction holding it. DefaultClaimFor when 0.
	ClaimFor time.Duration
	// NewToken names a compaction's claim; 128 random bits in hex when
	// nil.
	NewToken func() string
}

// DefaultClaimFor is a compaction's claim when Service sets none.
const DefaultClaimFor = 15 * time.Minute

func (s *Service) token() string {
	if s.NewToken != nil {
		return s.NewToken()
	}
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Service) now() time.Time {
	if s.Now == nil {
		return time.Now()
	}
	return s.Now()
}

// ChunkKey is the object holding a large chunk's body.
func ChunkKey(jobID string, sequence uint64) string {
	return fmt.Sprintf("logs/%s/chunks/%010d.gz", jobID, sequence)
}

// LogKey is the object holding jobID's compacted log.
func LogKey(jobID string) string { return "logs/" + jobID + ".log.gz" }

// IndexKey is the object holding the offset table of jobID's compacted
// log.
func IndexKey(jobID string) string { return "logs/" + jobID + ".index" }

// Append stores a chunk of jobID's log that envID's agent uploaded: body
// is its gzip body, which must decompress to size bytes. A repeat of a
// stored chunk succeeds and changes nothing; another chunk under a stored
// sequence fails with ErrConflict. An empty chunk adds no bytes and isn't
// stored.
func (s *Service) Append(ctx context.Context, envID, jobID string, sequence, offset, size uint64, body []byte) error {
	j, err := s.Store.Job(ctx, jobID)
	if errors.Is(err, ErrNotFound) || err == nil && (j.EnvID == "" || j.EnvID != envID) {
		return ErrNotOwner
	}
	if err != nil {
		return err
	}
	if !Active(j.State) {
		return ErrInactive
	}
	if err := s.bounds(sequence, offset, size); err != nil {
		return err
	}
	digest, err := check(body, size)
	if err != nil {
		return err
	}
	if size == 0 {
		return nil
	}
	c := Chunk{Sequence: sequence, Offset: offset, Size: size, Sum: digest}
	if len(body) <= InlineLimit {
		c.Body = body
	} else {
		c.Key = ChunkKey(jobID, sequence)
		err := s.Blobs.Create(ctx, c.Key, body)
		if errors.Is(err, ErrExists) {
			// An earlier upload of the sequence wrote the object; its
			// bytes are kept, so they must be these.
			err = s.same(ctx, c)
		}
		if err != nil {
			return err
		}
	}
	expires := s.now().Add(s.MaxJobRuntime + ExpiryMargin)
	err = s.Store.PutChunk(ctx, jobID, c, expires)
	if errors.Is(err, ErrExists) {
		stored, err := s.Store.Chunk(ctx, jobID, sequence)
		if err != nil {
			return err
		}
		if stored.Offset != offset || stored.Size != size || stored.Sum != c.Sum {
			return ErrConflict
		}
	} else if err != nil {
		return err
	}
	// A repeat checks again, so an upload that failed after storing the
	// chunk and before checking is checked when the agent retries it.
	return s.order(ctx, jobID, c, expires)
}

// order marks the log unordered when c's bytes don't lie between those of
// the chunks either side of it in sequence order, which a live read by
// offset relies on (docs/adr/0008-log-storage.md "Read and tail"). It
// runs once c is stored, so of two neighbours stored at once, the one
// checked later sees the other.
func (s *Service) order(ctx context.Context, jobID string, c Chunk, expires time.Time) error {
	ordered := true
	prev, err := s.Store.ChunkBefore(ctx, jobID, c.Sequence)
	switch {
	case err == nil:
		ordered = prev.Offset+prev.Size <= c.Offset
	case !errors.Is(err, ErrNotFound):
		return err
	}
	if ordered {
		next, err := s.Store.ChunksFrom(ctx, jobID, c.Sequence+1, 1)
		if err != nil {
			return err
		}
		ordered = len(next) == 0 || c.Offset+c.Size <= next[0].Offset
	}
	if ordered {
		return nil
	}
	return s.Store.MarkUnordered(ctx, jobID, expires)
}

// bounds refuses a chunk whose sequence can't be keyed in order or is
// past the log's last, or whose bytes would pass the largest chunk, the
// log's maximum, or the largest offset there is.
func (s *Service) bounds(sequence, offset, size uint64) error {
	maxChunk := s.MaxChunkSize
	if maxChunk == 0 {
		maxChunk = DefaultMaxChunkSize
	}
	maxChunks := s.MaxChunks
	if maxChunks == 0 {
		maxChunks = DefaultMaxChunks
	}
	switch {
	case sequence > MaxSequence:
		return ErrOutOfRange
	case sequence > maxChunks:
		return ErrTooLarge
	case offset > math.MaxUint64-size:
		return ErrOutOfRange
	case size > maxChunk:
		return ErrTooLarge
	case s.MaxLogSize > 0 && (size > s.MaxLogSize || offset > s.MaxLogSize-size):
		return ErrTooLarge
	}
	return nil
}

// same checks that the object an earlier upload of c's sequence wrote
// holds c's bytes, and fails with ErrConflict when it doesn't.
func (s *Service) same(ctx context.Context, c Chunk) error {
	stored, err := s.Blobs.Get(ctx, c.Key)
	if err != nil {
		return err
	}
	digest, err := check(stored, c.Size)
	if err != nil || digest != c.Sum {
		return ErrConflict
	}
	return nil
}

// check reads a chunk's gzip body through, without holding its
// uncompressed bytes, and returns their SHA-256, failing with ErrBadChunk
// unless they are exactly size bytes.
func check(body []byte, size uint64) (string, error) {
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return "", ErrBadChunk
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(zr, int64(min(size, math.MaxInt64-1))+1))
	if err != nil || uint64(n) != size {
		return "", ErrBadChunk
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// gunzip decompresses a chunk's body, which must hold exactly size bytes.
func gunzip(body []byte, size uint64) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, ErrBadChunk
	}
	plain, err := io.ReadAll(io.LimitReader(zr, int64(min(size, math.MaxInt64-1))+1))
	if err != nil || uint64(len(plain)) != size {
		return nil, ErrBadChunk
	}
	return plain, nil
}

// Page is a read of a log: the bytes it holds in [From, Next), in offset
// order, with the gaps inside that range left out of Data and listed in
// Gaps.
type Page struct {
	Data []byte
	// Next is where the next read starts.
	Next uint64
	Gaps []Gap
	// Length is the end of the furthest chunk stored.
	Length uint64
	// Cursor resumes a read at Next, through ReadFrom, without searching
	// for where Next is.
	Cursor string
	// Final is set when the log is compacted: every chunk the edge
	// accepted is in it, and no more will come.
	Final bool
}

// A live read asks the store for firstPage chunks, then for twice as many
// each time, up to readPage: a page of a log usually needs a few chunks,
// and an item read is paid for whether the page uses it or not.
const (
	firstPage = 4
	readPage  = 100
)

// Read returns up to limit bytes of jobID's log from offset from. On a
// live log it finds the first chunk to read by binary search over
// sequences (docs/adr/0008-log-storage.md "Read and tail").
func (s *Service) Read(ctx context.Context, jobID string, from, limit uint64) (Page, error) {
	return s.read(ctx, jobID, from, limit, nil)
}

// ReadFrom returns up to limit bytes of jobID's log from where the read
// that returned cursor ended. It fails with ErrCursor for a cursor no
// read returned.
func (s *Service) ReadFrom(ctx context.Context, jobID, cursor string, limit uint64) (Page, error) {
	sequence, offset, err := decodeCursor(cursor)
	if err != nil {
		return Page{}, err
	}
	return s.read(ctx, jobID, offset, limit, &sequence)
}

// cursorVersion starts every cursor, so a later form can be told apart.
const cursorVersion = 1

// encodeCursor is a cursor naming the chunk sequence a read of offset
// may start from.
func encodeCursor(sequence, offset uint64) string {
	b := make([]byte, 17)
	b[0] = cursorVersion
	binary.BigEndian.PutUint64(b[1:], sequence)
	binary.BigEndian.PutUint64(b[9:], offset)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeCursor(cursor string) (sequence, offset uint64, err error) {
	b, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || len(b) != 17 || b[0] != cursorVersion {
		return 0, 0, ErrCursor
	}
	return binary.BigEndian.Uint64(b[1:]), binary.BigEndian.Uint64(b[9:]), nil
}

// read reads [from, from+limit) of jobID's log. A live read starts at the
// chunk hint names, when it starts at or before from.
func (s *Service) read(ctx context.Context, jobID string, from, limit uint64, hint *uint64) (Page, error) {
	end := from + min(limit, math.MaxUint64-from)
	l, err := s.Store.Log(ctx, jobID)
	switch {
	case err == nil:
		p, err := s.readCompacted(ctx, l, from, limit)
		p.Cursor, p.Final = encodeCursor(0, p.Next), true
		return p, err
	case !errors.Is(err, ErrNotFound):
		return Page{}, err
	}
	unordered, err := s.Store.Unordered(ctx, jobID)
	if err != nil {
		return Page{}, err
	}
	if unordered {
		chunks, err := s.Store.Chunks(ctx, jobID)
		if err != nil {
			return Page{}, err
		}
		segs := layout(chunks)
		var length uint64
		if n := len(segs); n > 0 {
			length = segs[n-1].end()
		}
		p, err := s.fill(ctx, segs, from, end, length)
		p.Cursor = encodeCursor(0, p.Next)
		return p, err
	}
	last, err := s.Store.ChunkBefore(ctx, jobID, MaxSequence+1)
	if errors.Is(err, ErrNotFound) {
		return Page{Next: from, Cursor: encodeCursor(0, from)}, nil
	}
	if err != nil {
		return Page{}, err
	}
	first, err := s.start(ctx, jobID, from, last, hint)
	if err != nil {
		return Page{}, err
	}
	var window []Chunk
	for at, n := first, firstPage; ; n = min(2*n, readPage) {
		page, err := s.Store.ChunksFrom(ctx, jobID, at, n)
		if err != nil {
			return Page{}, err
		}
		done := len(page) < n
		for _, c := range page {
			if c.Offset >= end {
				done = true
				break
			}
			window = append(window, c)
		}
		if done {
			break
		}
		at = page[len(page)-1].Sequence + 1
	}
	// In an ordered log the last chunk ends furthest.
	p, err := s.fill(ctx, layout(window), from, end, last.Offset+last.Size)
	if err != nil {
		return Page{}, err
	}
	resume := first
	for _, c := range window {
		if c.Offset <= p.Next {
			resume = c.Sequence
		}
	}
	p.Cursor = encodeCursor(resume, p.Next)
	return p, nil
}

// start returns the sequence a live read of an ordered log from offset
// from starts at: the last chunk that starts at or before from, or 0, for
// the first chunk, when none does. hint, when it names a stored chunk
// that starts at or before from, is taken as it is; otherwise the chunk is
// found by binary search over sequences, each probe reading the first
// chunk at or after a sequence, which lands on one that exists. In an
// ordered log offsets rise with sequences, so every chunk from a probe's
// on starts after from once the probe's does.
func (s *Service) start(ctx context.Context, jobID string, from uint64, last Chunk, hint *uint64) (uint64, error) {
	// A hint of 0 names no chunk: a read that found none starting at or
	// before its offset, which says nothing once the log has grown.
	if hint != nil && *hint != 0 {
		c, err := s.Store.Chunk(ctx, jobID, *hint)
		switch {
		case err == nil && c.Offset <= from:
			return c.Sequence, nil
		case err != nil && !errors.Is(err, ErrNotFound):
			return 0, err
		}
	}
	if last.Offset <= from {
		return last.Sequence, nil
	}
	var best uint64
	lo, hi := uint64(0), last.Sequence
	for lo < hi {
		mid := lo + (hi-lo)/2
		page, err := s.Store.ChunksFrom(ctx, jobID, mid, 1)
		if err != nil {
			return 0, err
		}
		if len(page) == 0 {
			return 0, fmt.Errorf("logs: no chunk of %s from sequence %d, before its last, %d", jobID, mid, last.Sequence)
		}
		c := page[0]
		switch {
		case c.Sequence >= hi, c.Offset > from:
			hi = mid
		default:
			best, lo = c.Sequence, c.Sequence+1
		}
	}
	return best, nil
}

// fill reads the bytes segs hold in [from, end) into a page of a log of
// length bytes. segs are in offset order, and cover every byte of the log
// in the range that any chunk does, so the bytes from their end to length
// are a gap.
func (s *Service) fill(ctx context.Context, segs []segment, from, end, length uint64) (Page, error) {
	p := Page{Length: length, Next: min(end, max(length, from))}
	for _, sg := range segs {
		if sg.end() <= from || sg.offset >= end {
			continue
		}
		plain, err := s.plain(ctx, sg.chunk, sg.chunk.Body)
		if err != nil {
			return Page{}, err
		}
		lo, hi := max(sg.offset, from), min(sg.end(), end)
		p.Data = append(p.Data, plain[lo-sg.chunk.Offset:hi-sg.chunk.Offset]...)
	}
	gs := gaps(segs)
	if n := len(segs); n == 0 || segs[n-1].end() < length {
		var at uint64
		if n > 0 {
			at = segs[n-1].end()
		}
		gs = append(gs, Gap{Offset: at, End: length})
	}
	p.Gaps = clip(gs, from, p.Next)
	return p, nil
}

// segment is the part of a chunk that a log holds: all of it, unless an
// earlier sequence claimed some of its bytes.
type segment struct {
	chunk Chunk
	// offset and size are the bytes the segment holds, within the
	// chunk's.
	offset, size uint64
}

func (sg segment) end() uint64 { return sg.offset + sg.size }

// whole reports whether the segment is its chunk entire.
func (sg segment) whole() bool { return sg.offset == sg.chunk.Offset && sg.size == sg.chunk.Size }

// layout returns the bytes each chunk holds, in offset order: where
// chunks claim the same bytes, the earliest sequence keeps them
// (docs/adr/0008-log-storage.md "Compaction"). It sweeps the chunks'
// edges in offset order, holding the chunks that cover the sweep in a
// heap by sequence, so n chunks take O(n log n) in any order.
func layout(chunks []Chunk) []segment {
	type edge struct {
		at    uint64
		i     int
		start bool
	}
	cs := make([]Chunk, 0, len(chunks))
	for _, c := range chunks {
		if c.Size > 0 {
			cs = append(cs, c)
		}
	}
	edges := make([]edge, 0, 2*len(cs))
	for i, c := range cs {
		edges = append(edges, edge{at: c.Offset, i: i, start: true}, edge{at: c.Offset + c.Size, i: i})
	}
	slices.SortFunc(edges, func(a, b edge) int { return cmp.Compare(a.at, b.at) })
	covering := &bySequence{chunks: cs}
	ended := make([]bool, len(cs))
	var out []segment
	for k := 0; k < len(edges); {
		at := edges[k].at
		for ; k < len(edges) && edges[k].at == at; k++ {
			if edges[k].start {
				heap.Push(covering, edges[k].i)
			} else {
				ended[edges[k].i] = true
			}
		}
		for covering.Len() > 0 && ended[covering.at[0]] {
			heap.Pop(covering)
		}
		if covering.Len() == 0 || k == len(edges) {
			continue
		}
		owner, next := cs[covering.at[0]], edges[k].at
		if n := len(out); n > 0 && out[n-1].chunk.Sequence == owner.Sequence && out[n-1].end() == at {
			out[n-1].size += next - at
			continue
		}
		out = append(out, segment{chunk: owner, offset: at, size: next - at})
	}
	return out
}

// bySequence is a heap of indexes into chunks, the lowest sequence first.
type bySequence struct {
	chunks []Chunk
	at     []int
}

func (h *bySequence) Len() int { return len(h.at) }
func (h *bySequence) Less(i, j int) bool {
	return h.chunks[h.at[i]].Sequence < h.chunks[h.at[j]].Sequence
}
func (h *bySequence) Swap(i, j int) { h.at[i], h.at[j] = h.at[j], h.at[i] }
func (h *bySequence) Push(x any)    { h.at = append(h.at, x.(int)) }
func (h *bySequence) Pop() any {
	x := h.at[len(h.at)-1]
	h.at = h.at[:len(h.at)-1]
	return x
}

// gaps returns the ranges before the end of the last segment that no
// segment covers.
func gaps(segs []segment) []Gap {
	var out []Gap
	var at uint64
	for _, sg := range segs {
		if sg.offset > at {
			out = append(out, Gap{Offset: at, End: sg.offset})
		}
		at = max(at, sg.end())
	}
	return out
}

// clip returns the parts of gs inside [from, to).
func clip(gs []Gap, from, to uint64) []Gap {
	var out []Gap
	for _, g := range gs {
		lo, hi := max(g.Offset, from), min(g.End, to)
		if lo < hi {
			out = append(out, Gap{Offset: lo, End: hi})
		}
	}
	return out
}

// plain returns a chunk's uncompressed bytes: those of its object, or of
// body when it is stored inline.
func (s *Service) plain(ctx context.Context, c Chunk, body []byte) ([]byte, error) {
	if c.Key != "" {
		var err error
		if body, err = s.Blobs.Get(ctx, c.Key); err != nil {
			return nil, err
		}
	}
	plain, err := gunzip(body, c.Size)
	if err != nil {
		return nil, fmt.Errorf("logs: stored chunk %d: %w", c.Sequence, err)
	}
	return plain, nil
}

// member is an offset-table row: one gzip member of a compacted log,
// holding bytes [Offset, Offset+Size) of the log at bytes [Start, End) of
// the object.
type member struct {
	Offset uint64 `json:"offset"`
	Size   uint64 `json:"size"`
	Start  uint64 `json:"start"`
	End    uint64 `json:"end"`
}

// Compact writes jobID's log as one object of gzip members in offset
// order, with its offset table beside it, and records the log as
// compacted, with its length and gaps. A log already compacted is left
// as it is. Chunks aren't removed: they expire.
//
// It holds the log's offset table, which grows with its number of
// chunks, but never the log itself: it reads the chunks a page at a time
// and streams the object. Chunks in sequence order whose offsets only
// rise, as the agent's do, are read once; otherwise the compaction reads
// them again, once for their layout and once for their bodies. A claim on
// the log keeps a second compaction from writing the objects or the
// record while one runs.
func (s *Service) Compact(ctx context.Context, jobID string) error {
	if _, err := s.Store.Log(ctx, jobID); !errors.Is(err, ErrNotFound) {
		return err
	}
	c := &compaction{s: s, jobID: jobID}
	err := c.inOrder(ctx)
	switch {
	case errors.Is(err, errUnordered):
		err = c.laidOut(ctx)
	case errors.Is(err, errNoChunks), errors.Is(err, ErrExists):
		// A job that wrote nothing, or never ran, has an empty log, which
		// reads the same live; a log compacted meanwhile is left as it is.
		return nil
	}
	if err != nil {
		return err
	}
	table, err := json.Marshal(c.index)
	if err != nil {
		return err
	}
	if err := s.Blobs.Put(ctx, IndexKey(jobID), table); err != nil {
		return err
	}
	return s.Store.PutLog(ctx, jobID, c.token, Log{Object: LogKey(jobID), Index: IndexKey(jobID), Length: c.length, Gaps: c.gaps})
}

var (
	// errUnordered: a chunk's bytes start before the end of an earlier
	// sequence's, so the chunks need laying out.
	errUnordered = errors.New("logs: chunks out of offset order")
	// errNoChunks: the log has no chunks.
	errNoChunks = errors.New("logs: no chunks")
)

// compaction is one compaction of a log: its claim, and the offset
// table, length and gaps of the object it writes.
type compaction struct {
	s      *Service
	jobID  string
	token  string
	index  []member
	length uint64
	gaps   []Gap
}

// claim takes the log for this compaction, once.
func (c *compaction) claim(ctx context.Context) error {
	if c.token != "" {
		return nil
	}
	token, now := c.s.token(), c.s.now()
	claimFor := c.s.ClaimFor
	if claimFor == 0 {
		claimFor = DefaultClaimFor
	}
	if err := c.s.Store.Claim(ctx, c.jobID, token, now.Add(claimFor), now); err != nil {
		return err
	}
	c.token = token
	return nil
}

// add appends a member holding [offset, offset+size) of the log, size
// bytes of which are gz, written at the object's end.
func (c *compaction) add(w io.Writer, offset, size uint64, gz []byte) error {
	if _, err := w.Write(gz); err != nil {
		return err
	}
	var at uint64
	if n := len(c.index); n > 0 {
		at = c.index[n-1].End
	}
	if offset > c.length {
		c.gaps = append(c.gaps, Gap{Offset: c.length, End: offset})
	}
	c.index = append(c.index, member{Offset: offset, Size: size, Start: at, End: at + uint64(len(gz))})
	c.length = offset + size
	return nil
}

// inOrder writes the log in one pass over its chunks, each one whole, and
// fails with errUnordered at the first chunk that starts before the end
// of the one before it, abandoning the upload.
func (c *compaction) inOrder(ctx context.Context) error {
	return c.s.Blobs.Upload(ctx, LogKey(c.jobID), func(w io.Writer) error {
		err := c.s.Store.ChunkPages(ctx, c.jobID, 0, func(page []Chunk) (bool, error) {
			for _, ch := range page {
				if ch.Size == 0 {
					continue
				}
				if err := c.claim(ctx); err != nil {
					return false, err
				}
				if len(c.index) > 0 && ch.Offset < c.length {
					return false, errUnordered
				}
				gz := ch.Body
				if ch.Key != "" {
					var err error
					if gz, err = c.s.Blobs.Get(ctx, ch.Key); err != nil {
						return false, err
					}
				}
				if err := c.add(w, ch.Offset, ch.Size, gz); err != nil {
					return false, err
				}
			}
			return true, nil
		})
		if err == nil && c.token == "" {
			err = errNoChunks
		}
		return err
	})
}

// laidOut writes the log from its layout: it reads the chunks' offsets
// and sizes, then their bodies a page at a time in offset order, where an
// earlier sequence keeps bytes two chunks claim.
func (c *compaction) laidOut(ctx context.Context) error {
	c.index, c.length, c.gaps = nil, 0, nil
	var heads []Chunk
	err := c.s.Store.ChunkPages(ctx, c.jobID, 0, func(page []Chunk) (bool, error) {
		for _, ch := range page {
			ch.Body, ch.Sum = nil, ""
			heads = append(heads, ch)
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	segs := layout(heads)
	bodies := &inline{store: c.s.Store, jobID: c.jobID}
	return c.s.Blobs.Upload(ctx, LogKey(c.jobID), func(w io.Writer) error {
		for _, sg := range segs {
			gz, err := c.s.member(ctx, sg, bodies)
			if err != nil {
				return err
			}
			if err := c.add(w, sg.offset, sg.size, gz); err != nil {
				return err
			}
		}
		return nil
	})
}

// inline reads the bodies of a log's inline chunks a page at a time,
// keeping only the last page read. Segments come in offset order, which
// for the agent's chunks is sequence order, so each page serves the
// segments that follow.
type inline struct {
	store Store
	jobID string
	page  map[uint64][]byte
}

// body returns the body of the inline chunk at sequence.
func (b *inline) body(ctx context.Context, sequence uint64) ([]byte, error) {
	if body, ok := b.page[sequence]; ok {
		return body, nil
	}
	b.page = map[uint64][]byte{}
	err := b.store.ChunkPages(ctx, b.jobID, sequence, func(page []Chunk) (bool, error) {
		for _, c := range page {
			if c.Key == "" {
				b.page[c.Sequence] = c.Body
			}
		}
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	body, ok := b.page[sequence]
	if !ok {
		// The first pass read the chunk; an eventually consistent read
		// can still miss it, and the compaction is tried again.
		return nil, fmt.Errorf("logs: chunk %d of %s not read back: %w", sequence, b.jobID, ErrBusy)
	}
	return body, nil
}

// member returns a segment as one gzip member: its chunk's body as
// received when the segment is the whole chunk, or its bytes compressed
// afresh when an earlier sequence claimed part of it.
func (s *Service) member(ctx context.Context, sg segment, bodies *inline) ([]byte, error) {
	var body []byte
	if sg.chunk.Key == "" {
		var err error
		if body, err = bodies.body(ctx, sg.chunk.Sequence); err != nil {
			return nil, err
		}
	}
	if sg.whole() {
		if sg.chunk.Key == "" {
			return body, nil
		}
		return s.Blobs.Get(ctx, sg.chunk.Key)
	}
	plain, err := s.plain(ctx, sg.chunk, body)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(plain[sg.offset-sg.chunk.Offset : sg.end()-sg.chunk.Offset]); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// readCompacted reads [from, from+limit) of a compacted log with one
// ranged read of the members covering it.
func (s *Service) readCompacted(ctx context.Context, l Log, from, limit uint64) (Page, error) {
	raw, err := s.Blobs.Get(ctx, l.Index)
	if err != nil {
		return Page{}, err
	}
	var index []member
	if err := json.Unmarshal(raw, &index); err != nil {
		return Page{}, fmt.Errorf("logs: offset table %s: %w", l.Index, err)
	}
	end := from + min(limit, math.MaxUint64-from)
	p := Page{Length: l.Length, Next: min(end, max(l.Length, from))}
	var covering []member
	for _, m := range index {
		if m.Offset+m.Size > from && m.Offset < end {
			covering = append(covering, m)
		}
	}
	if len(covering) > 0 {
		first, last := covering[0], covering[len(covering)-1]
		body, err := s.Blobs.GetRange(ctx, l.Object, first.Start, last.End-1)
		if err != nil {
			return Page{}, err
		}
		for _, m := range covering {
			plain, err := gunzip(body[m.Start-first.Start:m.End-first.Start], m.Size)
			if err != nil {
				return Page{}, fmt.Errorf("logs: compacted member at %d: %w", m.Offset, err)
			}
			lo, hi := max(m.Offset, from), min(m.Offset+m.Size, end)
			p.Data = append(p.Data, plain[lo-m.Offset:hi-m.Offset]...)
		}
	}
	p.Gaps = clip(l.Gaps, from, p.Next)
	return p, nil
}
