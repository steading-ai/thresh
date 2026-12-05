// Command lambdazip builds each function in defs.Functions for the Lambda
// runtime, provided.al2023 on arm64, and writes its deployment package to
// .thresh/dist/<function>.zip, printing each package's SHA-256 hash
// (docs/adr/0009-packaging-and-deployment.md "Reproducible builds").
// Building one commit twice writes byte-identical packages; -check does
// that, into two temporary directories, and fails naming any package
// whose hashes differ. Its second build recompiles every package, so the
// build cache can't hide a difference.
//
//	go run ./internal/tools/lambdazip [-out dir] [-check]
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/infra/defs"
)

func main() {
	out := flag.String("out", filepath.Join(".thresh", "dist"), "the directory the packages are written to")
	check := flag.Bool("check", false, "build every package twice and fail unless each build's hashes match")
	flag.Parse()
	ctx := context.Background()
	var err error
	if *check {
		err = twice(ctx)
	} else {
		err = packageAll(ctx, *out)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "lambdazip: "+err.Error())
		os.Exit(1)
	}
}

// packageAll builds every function's package into dir and prints its
// hash.
func packageAll(ctx context.Context, dir string) error {
	sums, err := build(ctx, dir, nil)
	if err != nil {
		return err
	}
	for _, f := range defs.Functions {
		fmt.Printf("%s  %s\n", sums[f.Name], filepath.Join(dir, f.Name+".zip"))
	}
	return nil
}

// twice builds every package into two temporary directories and compares
// their hashes.
func twice(ctx context.Context) (err error) {
	var runs [2]map[string]string
	for i := range runs {
		dir, err := os.MkdirTemp("", "lambdazip-")
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
		var extra []string
		if i == 1 {
			extra = []string{"-a"}
		}
		if runs[i], err = build(ctx, dir, extra); err != nil {
			return err
		}
	}
	var differ []string
	for _, f := range defs.Functions {
		if runs[0][f.Name] != runs[1][f.Name] {
			differ = append(differ, fmt.Sprintf("%s (%s, then %s)", f.Name, runs[0][f.Name], runs[1][f.Name]))
		}
	}
	if len(differ) > 0 {
		return errors.New("two builds of one commit differ: " + strings.Join(differ, ", "))
	}
	fmt.Printf("lambdazip: ok, %d packages built twice with identical hashes\n", len(defs.Functions))
	return nil
}

// build compiles every function, with extra go build flags, into dir and
// writes its package there, returning each package's SHA-256 hash by
// function.
func build(ctx context.Context, dir string, extra []string) (_ map[string]string, err error) {
	bin, err := os.MkdirTemp("", "lambdazip-bin-")
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(bin)) }()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	args := append([]string{"build"}, devstack.BuildFlags...)
	args = append(args, extra...)
	args = append(args, "-o", bin+string(filepath.Separator))
	for _, f := range defs.Functions {
		args = append(args, "./cmd/"+f.Name)
	}
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH=arm64")
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("go build: %w\n%s", err, bytes.TrimSpace(out))
	}
	sums := map[string]string{}
	for _, f := range defs.Functions {
		exe, err := os.ReadFile(filepath.Join(bin, f.Name))
		if err != nil {
			return nil, err
		}
		zip, err := Archive(exe)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f.Name, err)
		}
		if err := os.WriteFile(filepath.Join(dir, f.Name+".zip"), zip, 0o644); err != nil {
			return nil, err
		}
		sum := sha256.Sum256(zip)
		sums[f.Name] = hex.EncodeToString(sum[:])
	}
	return sums, nil
}
