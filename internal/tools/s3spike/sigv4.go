// Package s3spike is the throwaway harness of the S3 store spike
// (docs/adr/0007-local-emulation.md "S3 store"). It runs a candidate store
// in a container, answers just enough of /v3 to drive the pinned agent's
// `artifact upload` and `artifact download` through each kind of upload
// instruction Thresh can issue, and reports which ones work. thresh#24
// (t-artifacts) replaces it with the real handlers.
package s3spike

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// signer presigns S3 requests with Signature Version 4, query-string and
// POST-policy forms only
// (https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html,
// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-HTTPPOSTConstructPolicy.html).
type signer struct {
	access, secret, region string
	// host is the store's host and port as the agent reaches it, which
	// the signature covers.
	host string
	now  func() time.Time
}

func (s signer) scope(t time.Time) string {
	return t.Format("20060102") + "/" + s.region + "/s3/aws4_request"
}

func (s signer) key(t time.Time) []byte {
	k := hmacSHA256([]byte("AWS4"+s.secret), t.Format("20060102"))
	k = hmacSHA256(k, s.region)
	k = hmacSHA256(k, "s3")
	return hmacSHA256(k, "aws4_request")
}

// presign returns a URL that performs method on path, with the extra
// query parameters, for expires.
func (s signer) presign(method, path string, query url.Values, expires time.Duration) string {
	t := s.now().UTC()
	q := url.Values{}
	for k, v := range query {
		q[k] = v
	}
	q.Set("X-Amz-Algorithm", "AWS4-HMAC-SHA256")
	q.Set("X-Amz-Credential", s.access+"/"+s.scope(t))
	q.Set("X-Amz-Date", t.Format("20060102T150405Z"))
	q.Set("X-Amz-Expires", strconv.Itoa(int(expires.Seconds())))
	q.Set("X-Amz-SignedHeaders", "host")
	cq := canonicalQuery(q)
	canonical := strings.Join([]string{method, escapePath(path), cq, "host:" + s.host + "\n", "host", "UNSIGNED-PAYLOAD"}, "\n")
	toSign := strings.Join([]string{"AWS4-HMAC-SHA256", t.Format("20060102T150405Z"), s.scope(t), hexSHA256(canonical)}, "\n")
	sig := hex.EncodeToString(hmacSHA256(s.key(t), toSign))
	return "http://" + s.host + escapePath(path) + "?" + cq + "&X-Amz-Signature=" + sig
}

// postPolicy returns the form fields of a presigned POST to bucket for a
// key starting with keyPrefix and a body of at most maxSize bytes. The
// caller adds the key field.
func (s signer) postPolicy(bucket, keyPrefix string, maxSize int64, expires time.Duration) map[string]string {
	t := s.now().UTC()
	credential := s.access + "/" + s.scope(t)
	date := t.Format("20060102T150405Z")
	policy, err := json.Marshal(map[string]any{
		"expiration": t.Add(expires).Format("2006-01-02T15:04:05.000Z"),
		"conditions": []any{
			map[string]string{"bucket": bucket},
			[]any{"starts-with", "$key", keyPrefix},
			map[string]string{"x-amz-algorithm": "AWS4-HMAC-SHA256"},
			map[string]string{"x-amz-credential": credential},
			map[string]string{"x-amz-date": date},
			[]any{"content-length-range", 0, maxSize},
		},
	})
	if err != nil {
		panic(err) // a map of strings and numbers always encodes
	}
	encoded := base64.StdEncoding.EncodeToString(policy)
	return map[string]string{
		"policy":           encoded,
		"x-amz-algorithm":  "AWS4-HMAC-SHA256",
		"x-amz-credential": credential,
		"x-amz-date":       date,
		"x-amz-signature":  hex.EncodeToString(hmacSHA256(s.key(t), encoded)),
	}
}

func canonicalQuery(q url.Values) string {
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		vs := append([]string(nil), q[k]...)
		sort.Strings(vs)
		for _, v := range vs {
			parts = append(parts, uriEncode(k)+"="+uriEncode(v))
		}
	}
	return strings.Join(parts, "&")
}

func escapePath(p string) string {
	segs := strings.Split(p, "/")
	for i, s := range segs {
		segs[i] = uriEncode(s)
	}
	return strings.Join(segs, "/")
}

// uriEncode percent-encodes every byte except the unreserved characters,
// as SigV4 requires.
func uriEncode(s string) string {
	var b strings.Builder
	for i := range len(s) {
		c := s[i]
		if 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' || c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
			continue
		}
		b.WriteString("%" + strings.ToUpper(hex.EncodeToString([]byte{c})))
	}
	return b.String()
}

func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

func hexSHA256(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
