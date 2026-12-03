// Command s3spike runs the S3 store spike against every candidate, or the
// named ones, and prints the result table for
// docs/adr/0007-local-emulation.md, followed by the agent's log for each
// failure. Run it from the repository root after mise run image:agent:
//
//	go run ./internal/tools/s3spike/cmd/s3spike [candidate ...]
//
// With -pull it only pulls the chosen store's image, for mise run fetch.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"

	"github.com/steading-ai/thresh/internal/tools/s3spike"
)

func main() { os.Exit(run()) }

func run() int {
	pull := flag.Bool("pull", false, "pull the chosen store's image and exit")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if *pull {
		c, ok := s3spike.Lookup(s3spike.Chosen)
		if !ok {
			fmt.Fprintf(os.Stderr, "s3spike: the chosen store %q is not a candidate\n", s3spike.Chosen)
			return 1
		}
		cmd := exec.CommandContext(ctx, "docker", "pull", "-q", c.Image)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			fmt.Fprintln(os.Stderr, "s3spike:", err)
			return 1
		}
		return 0
	}
	image, err := s3spike.AgentImage(".")
	if err != nil {
		fmt.Fprintln(os.Stderr, "s3spike:", err)
		return 1
	}
	candidates := s3spike.Candidates
	if names := flag.Args(); len(names) > 0 {
		candidates = nil
		for _, n := range names {
			c, ok := s3spike.Lookup(n)
			if !ok {
				fmt.Fprintf(os.Stderr, "s3spike: no candidate %q\n", n)
				return 2
			}
			candidates = append(candidates, c)
		}
	}
	mark := func(ok bool) string {
		if ok {
			return "pass"
		}
		return "fail"
	}
	var results []s3spike.Result
	for _, c := range candidates {
		dir, err := os.MkdirTemp("", "s3spike-"+c.Name+"-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "s3spike:", err)
			return 1
		}
		fmt.Fprintf(os.Stderr, "s3spike: running %s\n", c.Name)
		results = append(results, s3spike.Run(ctx, c, image, dir))
		_ = os.RemoveAll(dir)
	}
	fmt.Println("| Store | Image | Licence | Form POST | PUT | Multipart | Download | Refusals | Ready | Image size |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|")
	for _, r := range results {
		cells := []string{"not started", "not started", "not started", "not started"}
		if r.StartErr == nil {
			download := true
			for i, f := range r.Forms {
				cells[i] = mark(f.Upload)
				download = download && f.Download
			}
			cells[3] = mark(download)
		}
		refused := 0
		for _, x := range r.Refusals {
			if x.Refused {
				refused++
			}
		}
		fmt.Printf("| %s | `%s` | %s | %s | %s | %s | %s | %d of %d | %.1f s | %s |\n", r.Candidate.Name, r.Candidate.Image, r.Candidate.License,
			cells[0], cells[1], cells[2], cells[3], refused, len(r.Refusals), r.Ready.Seconds(), r.ImageSize)
	}
	for _, r := range results {
		if r.StartErr != nil {
			fmt.Printf("\n%s did not start: %v\n", r.Candidate.Name, r.StartErr)
		}
		for _, x := range r.Refusals {
			fmt.Printf("\n%s, %s: refused=%t: %s", r.Candidate.Name, x.Name, x.Refused, x.Answer)
		}
		fmt.Println()
		for _, f := range r.Forms {
			if f.Log != "" {
				fmt.Printf("\n%s, %s:\n%s\n", r.Candidate.Name, f.Form, f.Log)
			}
		}
	}
	return 0
}
