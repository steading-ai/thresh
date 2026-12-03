package logs

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"
)

// InlineLimit is the largest gzip body stored in a chunk's item; a larger
// one goes to an object (docs/adr/0008-log-storage.md "Write").
const InlineLimit = 7 << 10

// expiryMargin is the compactor's window past the longest a job may run
// (docs/adr/0008-log-storage.md "Write").
const expiryMargin = 48 * time.Hour

// Service holds the log use cases.
type Service struct {
	Store Store
	Blobs Blobs
	// MaxJobRuntime is the longest a job may run, which with two days
	// sets when a chunk may expire.
	MaxJobRuntime time.Duration
	// MaxLogSize caps a log's length in bytes; 0 for no cap.
	MaxLogSize uint64
	// Now is the clock; time.Now when nil.
	Now func() time.Time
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
	plain, err := gunzip(body, size)
	if err != nil {
		return err
	}
	if s.MaxLogSize > 0 && offset+size > s.MaxLogSize {
		return ErrTooLarge
	}
	if size == 0 {
		return nil
	}
	c := Chunk{Sequence: sequence, Offset: offset, Size: size, Sum: sum(plain)}
	if len(body) <= InlineLimit {
		c.Body = body
	} else {
		c.Key = ChunkKey(jobID, sequence)
		// A repeat finds the object the first upload wrote, and keeps it.
		if err := s.Blobs.Create(ctx, c.Key, body); err != nil && !errors.Is(err, ErrExists) {
			return err
		}
	}
	err = s.Store.PutChunk(ctx, jobID, c, s.now().Add(s.MaxJobRuntime+expiryMargin))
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

// gunzip decompresses a chunk's body, which must hold exactly size bytes.
func gunzip(body []byte, size uint64) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, ErrBadChunk
	}
	plain, err := io.ReadAll(io.LimitReader(zr, int64(size)+1))
	if err != nil || uint64(len(plain)) != size {
		return nil, ErrBadChunk
	}
	return plain, nil
}

func sum(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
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
	end := from + limit
	var p Page
	if n := len(segs); n > 0 {
		p.Length = segs[n-1].end()
	}
	p.Next = min(end, max(p.Length, from))
	for _, sg := range segs {
		if sg.end() <= from || sg.offset >= end {
			continue
		}
		plain, err := s.plain(ctx, sg)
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
// sequence keeps them (docs/adr/0008-log-storage.md "Compaction").
func layout(chunks []Chunk) []segment {
	var segs []segment
	for _, c := range chunks {
		pieces := []segment{{chunk: c, offset: c.Offset, size: c.Size}}
		for _, held := range segs {
			var rest []segment
			for _, p := range pieces {
				rest = append(rest, subtract(p, held.offset, held.end())...)
			}
			pieces = rest
		}
		segs = append(segs, pieces...)
	}
	slices.SortFunc(segs, func(a, b segment) int { return cmp.Compare(a.offset, b.offset) })
	return segs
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

// plain returns a segment's chunk's uncompressed bytes.
func (s *Service) plain(ctx context.Context, sg segment) ([]byte, error) {
	body := sg.chunk.Body
	if sg.chunk.Key != "" {
		var err error
		if body, err = s.Blobs.Get(ctx, sg.chunk.Key); err != nil {
			return nil, err
		}
	}
	plain, err := gunzip(body, sg.chunk.Size)
	if err != nil {
		return nil, fmt.Errorf("logs: stored chunk %d: %w", sg.chunk.Sequence, err)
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
func (s *Service) Compact(ctx context.Context, jobID string) error {
	if _, err := s.Store.Log(ctx, jobID); !errors.Is(err, ErrNotFound) {
		return err
	}
	chunks, err := s.Store.Chunks(ctx, jobID)
	if err != nil {
		return err
	}
	segs := layout(chunks)
	var object bytes.Buffer
	index := make([]member, 0, len(segs))
	for _, sg := range segs {
		gz, err := s.member(ctx, sg)
		if err != nil {
			return err
		}
		start := uint64(object.Len())
		object.Write(gz)
		index = append(index, member{Offset: sg.offset, Size: sg.size, Start: start, End: uint64(object.Len())})
	}
	table, err := json.Marshal(index)
	if err != nil {
		return err
	}
	l := Log{Object: LogKey(jobID), Index: IndexKey(jobID), Gaps: gaps(segs)}
	if n := len(segs); n > 0 {
		l.Length = segs[n-1].end()
	}
	if err := s.Blobs.Put(ctx, l.Object, object.Bytes()); err != nil {
		return err
	}
	if err := s.Blobs.Put(ctx, l.Index, table); err != nil {
		return err
	}
	return s.Store.PutLog(ctx, jobID, l)
}

// member returns a segment as one gzip member: its chunk's body as
// received when the segment is the whole chunk, or its bytes compressed
// afresh when an earlier sequence claimed part of it.
func (s *Service) member(ctx context.Context, sg segment) ([]byte, error) {
	if sg.whole() {
		if sg.chunk.Key == "" {
			return sg.chunk.Body, nil
		}
		return s.Blobs.Get(ctx, sg.chunk.Key)
	}
	plain, err := s.plain(ctx, sg)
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
	end := from + limit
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
