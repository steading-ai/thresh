// Package stack gives integration suites a local Compose stack
// (internal/devstack). Call Use from a BeforeSuite:
//
//	var endpoints devstack.Endpoints
//	var _ = BeforeSuite(func(ctx SpecContext) { endpoints = stack.Use(ctx) })
//
// It reuses the stack THRESH_PROJECT names, or else the one `mise run
// dev:up` last started in this checkout. With neither, it starts a stack
// for the suite and removes it when the suite ends.
package stack

import (
	"context"
	"os"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
)

// Use returns the endpoints of the suite's stack, starting one if needed.
func Use(ctx context.Context) devstack.Endpoints {
	ginkgo.GinkgoHelper()
	root, err := devstack.Root()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	project := os.Getenv("THRESH_PROJECT")
	if project == "" {
		project, _ = devstack.Current(root)
	}
	if project != "" {
		e, err := devstack.Load(root, project)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		running, err := devstack.Running(ctx, root, project, e.Offline)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(running).To(gomega.BeTrue(),
			"stack %s is recorded in .thresh but not running; remove it with THRESH_PROJECT=%s mise run dev:down", project, project)
		return e
	}

	project = devstack.NewProject()
	ginkgo.DeferCleanup(func(ctx context.Context) {
		gomega.Expect(devstack.Down(ctx, root, project)).To(gomega.Succeed())
	})
	e, err := devstack.Up(ctx, root, project, false)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return e
}
