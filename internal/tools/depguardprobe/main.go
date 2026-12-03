// Command depguardprobe proves that golangci-lint refuses the AWS SDK in
// internal/domain. It copies the module to a temporary directory, adds the
// import there, and expects depguard to name its rule. The working tree is
// never touched.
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

// pkg is the package the probe imports, at a fixed version so the module
// cache can hold it for offline runs.
const pkg = "github.com/aws/aws-sdk-go-v2/aws@v1.49.0"

const rule = "aws-only-in-store-and-adapters"

func main() {
	if err := probe(); err != nil {
		fmt.Fprintln(os.Stderr, "depguardprobe: "+err.Error())
		os.Exit(1)
	}
	fmt.Println("depguardprobe: ok, depguard refuses the AWS SDK in internal/domain (" + rule + ")")
}

func probe() (err error) {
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
	if err := os.WriteFile(doc, append(src, "\nimport _ \"github.com/aws/aws-sdk-go-v2/aws\"\n"...), 0o600); err != nil {
		return err
	}
	if err := run(dir, "go", "get", pkg); err != nil {
		return err
	}

	var out bytes.Buffer
	cmd := exec.Command("golangci-lint", "run", "./internal/domain/...")
	cmd.Dir = dir
	cmd.Stdout = &out
	cmd.Stderr = &out
	if cmd.Run() == nil {
		return errors.New("golangci-lint accepted the AWS SDK in internal/domain")
	}
	if !strings.Contains(out.String(), "depguard") || !strings.Contains(out.String(), rule) {
		return errors.New("golangci-lint failed, but not with depguard's " + rule + ":\n" + out.String())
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

func run(dir, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return errors.New(name + " " + strings.Join(args, " ") + ": " + err.Error())
	}
	return nil
}
