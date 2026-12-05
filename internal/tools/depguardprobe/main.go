// Command depguardprobe proves that golangci-lint refuses the store and
// the AWS SDK in internal/domain. It copies the module to a temporary
// directory, adds each import there in turn, and expects depguard to name
// the rule that refuses it. The working tree is never touched.
//
//	go run ./internal/tools/depguardprobe
//
// The first run needs the network to download the AWS SDK into the module
// cache; `mise run fetch` does that once, and later runs work offline.
package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// probe is one import the domain may not make, the module version that
// provides it, if it comes from another module, and the rule that refuses
// it.
type probe struct {
	what   string
	path   string
	module string
	rule   string
}

// probes are the imports checked. The AWS SDK's is at a fixed version so
// the module cache can hold it for offline runs.
var probes = []probe{
	{what: "the store", path: "github.com/steading-ai/thresh/internal/store", rule: "store-only-from-cmd"},
	{what: "the AWS SDK", path: "github.com/aws/aws-sdk-go-v2/aws", module: "github.com/aws/aws-sdk-go-v2/aws@v1.49.0", rule: "aws-only-in-store-and-adapters"},
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "depguardprobe: "+err.Error())
		os.Exit(1)
	}
}

func run() (err error) {
	dir, err := os.MkdirTemp("", "depguardprobe-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()

	if err := copyModule(".", dir); err != nil {
		return err
	}
	doc := filepath.Join(dir, "internal", "domain", "doc.go")
	src, err := os.ReadFile(doc)
	if err != nil {
		return err
	}
	for _, p := range probes {
		if err := p.check(dir, doc, src); err != nil {
			return err
		}
		fmt.Println("depguardprobe: ok, depguard refuses " + p.what + " in internal/domain (" + p.rule + ")")
	}
	return nil
}

// check adds p's import to doc, whose content is src, expects depguard to
// refuse it with p's rule, and puts doc back.
func (p probe) check(dir, doc string, src []byte) error {
	if err := os.WriteFile(doc, append(append([]byte{}, src...), "\nimport _ \""+p.path+"\"\n"...), 0o600); err != nil {
		return err
	}
	defer func() { _ = os.WriteFile(doc, src, 0o600) }()
	if p.module != "" {
		if err := command(dir, "go", "get", p.module); err != nil {
			return err
		}
	}
	var out bytes.Buffer
	cmd := exec.Command("golangci-lint", "run", "./internal/domain/...")
	cmd.Dir = dir
	cmd.Stdout = &out
	cmd.Stderr = &out
	if cmd.Run() == nil {
		return errors.New("golangci-lint accepted " + p.what + " in internal/domain")
	}
	if !strings.Contains(out.String(), "depguard") || !strings.Contains(out.String(), p.rule) {
		return errors.New("golangci-lint refused " + p.what + ", but not with depguard's " + p.rule + ":\n" + out.String())
	}
	return nil
}

// copyModule copies the Go module at src to dst, skipping version control,
// editor and planning directories that the lint never reads.
func copyModule(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", ".claude", ".obsidian", "docs":
				return fs.SkipDir
			}
			return os.MkdirAll(filepath.Join(dst, rel), 0o755)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), data, 0o600)
	})
}

func command(dir, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return errors.New(name + " " + strings.Join(args, " ") + ": " + err.Error())
	}
	return nil
}
