// Command devstack starts and stops the local Compose stack for the mise
// tasks dev:up, dev:up:offline and dev:down, and pulls its images for
// mise run fetch (docs/development.md "The local stack").
//
//	go run ./internal/tools/devstack up [-offline] [-containers]
//	go run ./internal/tools/devstack down
//	go run ./internal/tools/devstack pull
//
// The project is THRESH_PROJECT. Without it, up starts a stack with a new
// name and records it as the checkout's current stack, and down stops the
// current stack.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"

	"github.com/steading-ai/thresh/internal/devstack"
)

func main() { os.Exit(run()) }

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: devstack up [-offline] [-containers] [-profile name]... | down | pull")
		return 2
	}
	fs := flag.NewFlagSet(os.Args[1], flag.ContinueOnError)
	offline := fs.Bool("offline", false, "start the stack on an internal network, with no outbound route")
	containers := fs.Bool("containers", false, "have the reactor provision each environment as a container running the agent image")
	var profiles []string
	fs.Func("profile", "add a Compose profile's services, such as reactor; repeatable", func(p string) error {
		profiles = append(profiles, p)
		return nil
	})
	if err := fs.Parse(os.Args[2:]); err != nil {
		return 2
	}
	root, err := devstack.Root()
	if err != nil {
		return fail(err)
	}
	switch os.Args[1] {
	case "up":
		project := os.Getenv("THRESH_PROJECT")
		named := project != ""
		if !named {
			project = devstack.NewProject()
		}
		e, err := devstack.Up(ctx, root, project, devstack.Mode{Offline: *offline, Containers: *containers}, profiles...)
		if err != nil {
			fmt.Fprintf(os.Stderr, "devstack: containers of %s may be left running for inspection; remove them with THRESH_PROJECT=%s mise run dev:down\n", project, project)
			return fail(err)
		}
		// A stack started by name is reached by that name; only a
		// generated one becomes the checkout's current stack.
		if !named {
			if err := devstack.SetCurrent(root, project); err != nil {
				return fail(err)
			}
		}
		fmt.Printf("devstack: %s is up; its endpoints are in %s\n", e.Project, devstack.EnvFile(root, project))
	case "down":
		project := os.Getenv("THRESH_PROJECT")
		if project == "" {
			if project, err = devstack.Current(root); err != nil {
				return fail(errors.New("no THRESH_PROJECT and no current stack in this checkout; name the stack with THRESH_PROJECT"))
			}
		}
		if err := devstack.Down(ctx, root, project); err != nil {
			return fail(err)
		}
		fmt.Printf("devstack: %s is down\n", project)
	case "pull":
		images, err := devstack.Images(ctx, root)
		if err != nil {
			return fail(err)
		}
		for _, image := range append(images, devstack.RIEImage, devstack.StandInImage) {
			cmd := exec.CommandContext(ctx, "docker", "pull", "--quiet", image)
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			if err := cmd.Run(); err != nil {
				return fail(fmt.Errorf("pull %s: %w", image, err))
			}
		}
	default:
		fmt.Fprintf(os.Stderr, "devstack: unknown command %q\n", os.Args[1])
		return 2
	}
	return 0
}

func fail(err error) int {
	fmt.Fprintln(os.Stderr, "devstack:", err)
	return 1
}
