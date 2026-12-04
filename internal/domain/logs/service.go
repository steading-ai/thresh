package logs

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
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

// LogKey and IndexKey are a compacted log's object and offset table.
func LogKey(jobID string) string   { return "logs/" + jobID + ".log.gz" }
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
	err = s.Store.PutChunk(ctx, jobID, c, s.now().Add(s.MaxJobRuntime+ExpiryMargin))
	if !errors.Is(err, ErrExists) {
		return err
	}
	stored, err := s.Store.Chunk(ctx, jobID, sequence)
	if err != nil {
		return err
	}
	if stored.Offset != offset || stored.Size != size || stored.Sum != c.Sum {
		return ErrConflict
	}
	return nil
}

// bounds refuses a chunk whose sequence can't be keyed in order, or whose
// bytes would pass the largest chunk, the log's maximum, or the largest
// offset there is.
func (s *Service) bounds(sequence, offset, size uint64) error {
	maxChunk := s.MaxChunkSize
	if maxChunk == 0 {
		maxChunk = DefaultMaxChunkSize
	}
	switch {
	case sequence > MaxSequence:
		return ErrOutOfRange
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
}

// Read returns up to limit bytes of jobID's log from offset from.
func (s *Service) Read(ctx context.Context, jobID string, from, limit uint64) (Page, error) {
	l, err := s.Store.Log(ctx, jobID)
	switch {
	case err == nil:
		return s.readCompacted(ctx, l, from, limit)
	case !errors.Is(err, ErrNotFound):
		return Page{}, err
	}
	chunks, err := s.Store.Chunks(ctx, jobID)
	if err != nil {
		return Page{}, err
	}
	segs := layout(chunks)
	end := from + min(limit, math.MaxUint64-from)
	var p Page
	if n := len(segs); n > 0 {
		p.Length = segs[n-1].end()
	}
	p.Next = min(end, max(p.Length, from))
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
	p.Gaps = clip(gaps(segs), from, p.Next)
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

// layout returns the bytes each chunk holds, in offset order. Chunks come
// in sequence order, and where two claim the same bytes, the earlier
// sequence keeps them (docs/adr/0008-log-storage.md "Compaction"). The
// segments held so far stay sorted and disjoint, so a chunk is checked
// only against those it overlaps, found by binary search; chunks that
// arrive in offset order, as the agent's do, append at the end.
func layout(chunks []Chunk) []segment {
	var held []segment
	for _, c := range chunks {
		if c.Size == 0 {
			continue
		}
		pieces := []segment{{chunk: c, offset: c.Offset, size: c.Size}}
		first, _ := slices.BinarySearchFunc(held, c.Offset, func(sg segment, at uint64) int {
			if sg.end() <= at {
				return -1
			}
			return 1
		})
		for k := first; k < len(held) && held[k].offset < c.Offset+c.Size && len(pieces) > 0; k++ {
			var rest []segment
			for _, p := range pieces {
				rest = append(rest, subtract(p, held[k].offset, held[k].end())...)
			}
			pieces = rest
		}
		for _, p := range pieces {
			at, _ := slices.BinarySearchFunc(held, p.offset, func(sg segment, off uint64) int { return cmp.Compare(sg.offset, off) })
			held = slices.Insert(held, at, p)
		}
	}
	return held
}

// subtract returns what is left of p outside [lo, hi).
func subtract(p segment, lo, hi uint64) []segment {
	if hi <= p.offset || lo >= p.end() {
		return []segment{p}
	}
	var out []segment
	if lo > p.offset {
		out = append(out, segment{chunk: p.chunk, offset: p.offset, size: lo - p.offset})
	}
	if hi < p.end() {
		out = append(out, segment{chunk: p.chunk, offset: hi, size: p.end() - hi})
	}
	return out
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
