// Package ids makes the identifiers docs/data-model.md "Formats" names.
package ids

import (
	"crypto/rand"
	"crypto/sha256"
	"strings"
	"time"
)

// crockford is Crockford's base32 alphabet, which ULIDs are written in.
const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// ULID returns a new ULID for at: 48 bits of Unix milliseconds then 80
// random bits, as 26 characters of Crockford base32
// (https://github.com/ulid/spec). ULIDs made in different milliseconds
// sort as strings in time order; those made in one millisecond sort at
// random, since nothing makes them monotonic.
func ULID(at time.Time) string {
	var b [16]byte
	_, _ = rand.Read(b[6:])
	return encode(at, b)
}

// Derived returns the ULID for at whose 80 random bits are instead the
// first 80 bits of seed's SHA-256: the same arguments make the same ID,
// so a write retried after a failure names what it names the first time.
func Derived(at time.Time, seed string) string {
	var b [16]byte
	sum := sha256.Sum256([]byte(seed))
	copy(b[6:], sum[:10])
	return encode(at, b)
}

// encode writes b, its first 48 bits replaced by at's Unix milliseconds,
// as a ULID.
func encode(at time.Time, b [16]byte) string {
	ms := uint64(at.UnixMilli())
	for i := range 6 {
		b[i] = byte(ms >> (40 - 8*i))
	}
	// 128 bits as 26 five-bit groups, the first holding the top 3 bits.
	var out [26]byte
	hi := uint64(b[0])<<56 | uint64(b[1])<<48 | uint64(b[2])<<40 | uint64(b[3])<<32 | uint64(b[4])<<24 | uint64(b[5])<<16 | uint64(b[6])<<8 | uint64(b[7])
	lo := uint64(b[8])<<56 | uint64(b[9])<<48 | uint64(b[10])<<40 | uint64(b[11])<<32 | uint64(b[12])<<24 | uint64(b[13])<<16 | uint64(b[14])<<8 | uint64(b[15])
	for i := 25; i >= 0; i-- {
		out[i] = crockford[lo&31]
		lo = lo>>5 | hi<<59
		hi >>= 5
	}
	return string(out[:])
}

// Time returns the time ULID id was made for, to the millisecond, and
// whether id is a ULID: its first ten characters are its 48 bits of Unix
// milliseconds.
func Time(id string) (time.Time, bool) {
	if len(id) != 26 {
		return time.Time{}, false
	}
	var ms uint64
	for i := range 26 {
		v := strings.IndexByte(crockford, id[i])
		if v < 0 || i == 0 && v > 7 {
			return time.Time{}, false
		}
		if i < 10 {
			ms = ms<<5 | uint64(v)
		}
	}
	return time.UnixMilli(int64(ms)).UTC(), true
}
