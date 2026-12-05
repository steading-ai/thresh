package main

import (
	"archive/zip"
	"bytes"
	"io"
	"io/fs"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("A deployment package", Label(testsupport.Unit, testsupport.Req(34)), func() {
	exe := bytes.Repeat([]byte("\x7fELF bootstrap "), 4096)

	It("holds the binary as its one entry, bootstrap, deflated, executable and with no time", func() {
		b, err := Archive(exe)
		Expect(err).NotTo(HaveOccurred())
		r, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
		Expect(err).NotTo(HaveOccurred())
		Expect(r.File).To(HaveLen(1))
		f := r.File[0]
		Expect(f.Name).To(Equal("bootstrap"))
		Expect(f.Method).To(Equal(zip.Deflate))
		Expect(f.Mode().Perm()).To(Equal(fs.FileMode(0o755)))
		Expect(f.ModifiedDate).To(BeZero(), "no build host time")
		Expect(f.ModifiedTime).To(BeZero())
		Expect(f.Extra).To(BeEmpty(), "nor an extended timestamp")
		rc, err := f.Open()
		Expect(err).NotTo(HaveOccurred())
		got, err := io.ReadAll(rc)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(exe))
	})

	It("is the same bytes each time for the same binary, and different for another", func() {
		a, err := Archive(exe)
		Expect(err).NotTo(HaveOccurred())
		b, err := Archive(exe)
		Expect(err).NotTo(HaveOccurred())
		Expect(a).To(Equal(b))
		c, err := Archive(append(exe, 1))
		Expect(err).NotTo(HaveOccurred())
		Expect(c).NotTo(Equal(a))
	})
})
