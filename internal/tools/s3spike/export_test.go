package s3spike

import (
	"net/url"
	"time"
)

// PresignExample presigns AWS's documented example request.
func PresignExample(access, secret, region, host, method, path string, at time.Time, expires time.Duration) string {
	s := signer{access: access, secret: secret, region: region, host: host, now: func() time.Time { return at }}
	return s.presign(method, path, url.Values{}, expires)
}
