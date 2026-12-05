// Command lambdazip builds each function in defs.Functions for the Lambda
// runtime, provided.al2023 on arm64, and writes its deployment package to
// .thresh/dist/<function>.zip, printing each package's SHA-256 hash
// (docs/adr/0009-packaging-and-deployment.md "Reproducible builds").
// Building one commit twice writes byte-identical packages; -check does
// that, into two temporary directories, and fails naming any package
// whose hashes differ. Its second build recompiles every package, so the
// build cache can't hide a difference. The build refuses a Go toolchain
// other than the one go.mod's go directive names, and sets the
// environment variables that change a binary itself, so the bytes depend
// on the commit alone. It builds from the module root, wherever it runs.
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
	out := flag.String("out", "", "the directory the packages are written to; .thresh/dist under the module root when empty")
	check := flag.Bool("check", false, "build every package twice and fail unless each build's hashes match")
	flag.Parse()
	ctx := context.Background()
	err := run(ctx, *out, *check)
	if err != nil {
		fmt.Fprintln(os.Stderr, "lambdazip: "+err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, out string, check bool) error {
	root, err := devstack.Root()
	if err != nil {
		return err
	}
	if err := toolchain(ctx, root); err != nil {
		return err
	}
	if check {
		return twice(ctx, root)
	}
	if out == "" {
		out = filepath.Join(root, ".thresh", "dist")
	}
	out, err = filepath.Abs(out)
	if err != nil {
		return err
	}
	return packageAll(ctx, root, out)
}

// env is the environment go runs in: the caller's, with every variable
// that changes the binary set, since go uses the last of a repeated
// variable. go reads an empty variable from the user's go env file, so
// GOENV=off skips that file, and GOROOT's go.env still applies.
func env() []string {
	return append(os.Environ(), "GOENV=off", "GOWORK=off", "CGO_ENABLED=0", "GOOS=linux", "GOARCH=arm64",
		"GOARM64=", "GOEXPERIMENT=", "GOFLAGS=", "GOFIPS140=off")
}

// gocmd is go with args, run from root in env.
func gocmd(ctx context.Context, root string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = root
	cmd.Env = env()
	return cmd
}

// toolchain fails unless the go command runs the toolchain go.mod's go
// directive names: another compiler or compress/flate builds other bytes.
func toolchain(ctx context.Context, root string) error {
	want, err := gocmd(ctx, root, "list", "-m", "-f", "go{{.GoVersion}}").Output()
	if err != nil {
		return fmt.Errorf("go list -m: %w", err)
	}
	got, err := gocmd(ctx, root, "env", "GOVERSION").Output()
	if err != nil {
		return fmt.Errorf("go env GOVERSION: %w", err)
	}
	if w, g := strings.TrimSpace(string(want)), strings.TrimSpace(string(got)); w != g {
		return fmt.Errorf("go is %s, and go.mod's go directive names %s: set GOTOOLCHAIN=%[2]s, or install it", g, w)
	}
	return nil
}

// packageAll builds every function's package into dir and prints its
// hash.
func packageAll(ctx context.Context, root, dir string) error {
	sums, err := build(ctx, root, dir, nil)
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
func twice(ctx context.Context, root string) (err error) {
	var runs [2]map[string]string
	for i := range runs {
		var extra []string
		if i == 1 {
			extra = []string{"-a"}
		}
		if runs[i], err = buildTemp(ctx, root, extra); err != nil {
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

// buildTemp builds every package, with extra go build flags, into a
// temporary directory it removes, returning their hashes.
func buildTemp(ctx context.Context, root string, extra []string) (_ map[string]string, err error) {
	dir, err := os.MkdirTemp("", "lambdazip-")
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	return build(ctx, root, dir, extra)
}

// build compiles every function, with extra go build flags, into dir and
// writes its package there, returning each package's SHA-256 hash by
// function.
func build(ctx context.Context, root, dir string, extra []string) (_ map[string]string, err error) {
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
	if out, err := gocmd(ctx, root, args...).CombinedOutput(); err != nil {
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
