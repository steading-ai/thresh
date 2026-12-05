package main

import (
	"archive/zip"
	"bytes"
)

// Archive is a deployment package holding exe as its one entry,
// bootstrap: deflated, with Unix mode 0755 as the provided runtimes need
// (https://docs.aws.amazon.com/lambda/latest/dg/golang-package.html), and
// no modification time, so the package depends on exe alone.
func Archive(exe []byte) ([]byte, error) {
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	h := &zip.FileHeader{Name: "bootstrap", Method: zip.Deflate}
	h.SetMode(0o755)
	f, err := w.CreateHeader(h)
	if err != nil {
		return nil, err
	}
	if _, err := f.Write(exe); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
