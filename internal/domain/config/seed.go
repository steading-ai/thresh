package config

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"

	"go.yaml.in/yaml/v3"
)

// File is a whole configuration as a YAML file gives it, such as the local
// stack's config/dev.yaml. Clusters are named, queues keyed within their
// cluster and pipelines slugged, so seeding finds what already exists by
// those names rather than by ID.
type File struct {
	Global    FileGlobal     `yaml:"global"`
	Clusters  []FileCluster  `yaml:"clusters"`
	Pipelines []FilePipeline `yaml:"pipelines"`
}

// FileGlobal is a file's global limits.
type FileGlobal struct {
	Environments int `yaml:"environments"`
	// SpendingMicros is the monthly spending limit; absent for none.
	SpendingMicros *int64 `yaml:"spending_micros"`
}

// FileCluster is a file's cluster and its queues.
type FileCluster struct {
	Name        string      `yaml:"name"`
	Description string      `yaml:"description"`
	Queues      []FileQueue `yaml:"queues"`
}

// FileQueue is a file's queue.
type FileQueue struct {
	Key         string `yaml:"key"`
	Description string `yaml:"description"`
	Default     bool   `yaml:"default"`
	// Backend names the execution backend; empty for the deployment's
	// default.
	Backend   string `yaml:"backend"`
	Image     string `yaml:"image"`
	MilliCPU  int    `yaml:"milli_cpu"`
	MemoryMiB int    `yaml:"memory_mib"`
	DiskMiB   int    `yaml:"disk_mib"`
	Arch      string `yaml:"arch"`
	// Tags are the template's agent tags, besides queue.
	Tags  map[string]string `yaml:"tags"`
	Limit int               `yaml:"limit"`
	// HourlyPriceMicros and ExpectedMinutes price the template for the
	// spending estimate.
	HourlyPriceMicros int64 `yaml:"hourly_price_micros"`
	ExpectedMinutes   int   `yaml:"expected_minutes"`
	// WorkloadIdentity gives the queue's jobs AWS credentials scoped to
	// each job.
	WorkloadIdentity bool `yaml:"workload_identity"`
}

// FilePipeline is a file's pipeline, naming its cluster.
type FilePipeline struct {
	Slug    string `yaml:"slug"`
	Name    string `yaml:"name"`
	Cluster string `yaml:"cluster"`
	// Steps is the pipeline's steps, in Buildkite's YAML.
	Steps         string `yaml:"steps"`
	Repository    string `yaml:"repository"`
	DefaultBranch string `yaml:"default_branch"`
	Limit         int    `yaml:"limit"`
	Priority      int    `yaml:"priority"`
	// DefaultTimeout and MaximumTimeout are its command steps' default and
	// maximum timeouts, in minutes.
	DefaultTimeout int `yaml:"default_timeout_in_minutes"`
	MaximumTimeout int `yaml:"maximum_timeout_in_minutes"`
	// OIDCAudiences are the audiences its jobs' OIDC tokens may name
	// besides the default.
	OIDCAudiences []string `yaml:"oidc_audiences"`
	// The intermediate-build settings, named as Buildkite's REST API
	// names them.
	SkipQueuedBranchBuilds          bool   `yaml:"skip_queued_branch_builds"`
	SkipQueuedBranchBuildsFilter    string `yaml:"skip_queued_branch_builds_filter"`
	CancelRunningBranchBuilds       bool   `yaml:"cancel_running_branch_builds"`
	CancelRunningBranchBuildsFilter string `yaml:"cancel_running_branch_builds_filter"`
}

// Load reads and validates the file at path.
func Load(path string) (File, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return File{}, err
	}
	f, err := Parse(data)
	if err != nil {
		return File{}, fmt.Errorf("%s: %w", path, err)
	}
	return f, nil
}

// Parse decodes and validates a file, refusing keys it doesn't know.
func Parse(data []byte) (File, error) {
	var f File
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return File{}, err
	}
	return f, f.Validate()
}

// WithImage returns f with the image of every queue on the default
// backend replaced by image. A queue that names its backend keeps its
// own, which means what that backend says it does.
func (f File) WithImage(image string) File {
	clusters := make([]FileCluster, len(f.Clusters))
	for i, c := range f.Clusters {
		c.Queues = append([]FileQueue(nil), c.Queues...)
		for j := range c.Queues {
			if c.Queues[j].Backend == "" {
				c.Queues[j].Image = image
			}
		}
		clusters[i] = c
	}
	f.Clusters = clusters
	return f
}

func (g FileGlobal) limits() GlobalLimits {
	return GlobalLimits{Environments: g.Environments, SpendingMicros: g.SpendingMicros}
}

func (q FileQueue) queue(clusterID string) Queue {
	return Queue{
		ClusterID: clusterID, Key: q.Key, Description: q.Description, Default: q.Default, Limit: Limit(q.Limit),
		Template: Template{
			Backend: q.Backend, Image: q.Image, Resources: Resources{MilliCPU: q.MilliCPU, MemoryMiB: q.MemoryMiB, DiskMiB: q.DiskMiB, Arch: q.Arch}, Tags: q.Tags,
			HourlyPriceMicros: q.HourlyPriceMicros, ExpectedMinutes: q.ExpectedMinutes, WorkloadIdentity: q.WorkloadIdentity,
		},
	}
}

func (p FilePipeline) pipeline(clusterID string) Pipeline {
	branch := p.DefaultBranch
	if branch == "" {
		branch = "main"
	}
	return Pipeline{
		ClusterID: clusterID, Slug: p.Slug, Name: p.Name, Steps: p.Steps, Repository: p.Repository, DefaultBranch: branch,
		Limit: Limit(p.Limit), Priority: p.Priority,
		DefaultTimeout: p.DefaultTimeout, MaximumTimeout: p.MaximumTimeout,
		OIDCAudiences:          p.OIDCAudiences,
		SkipQueuedBranchBuilds: p.SkipQueuedBranchBuilds, SkipQueuedBranchBuildsFilter: p.SkipQueuedBranchBuildsFilter,
		CancelRunningBranchBuilds: p.CancelRunningBranchBuilds, CancelRunningBranchBuildsFilter: p.CancelRunningBranchBuildsFilter,
	}
}

// Validate reports every rule f breaks: each entity's own, and the ones
// that span them, which the store enforces too: unique cluster names,
// queue keys unique within their cluster, one default queue a cluster,
// unique pipeline slugs, and a pipeline's cluster in the file.
func (f File) Validate() error {
	var p problems
	f.Global.limits().validate(&p)
	clusters := map[string]bool{}
	for _, c := range f.Clusters {
		Cluster{Name: c.Name, Description: c.Description}.validate(&p)
		if clusters[c.Name] {
			p.addf("cluster %q appears twice", c.Name)
		}
		clusters[c.Name] = true
		keys, defaults := map[string]bool{}, 0
		for _, q := range c.Queues {
			q.queue(c.Name).validate(&p)
			if keys[q.Key] {
				p.addf("queue key %q appears twice in cluster %q", q.Key, c.Name)
			}
			keys[q.Key] = true
			if q.Default {
				defaults++
			}
		}
		if defaults > 1 {
			p.addf("cluster %q has %d default queues, not at most 1", c.Name, defaults)
		}
	}
	slugs := map[string]bool{}
	for _, pl := range f.Pipelines {
		pl.pipeline(pl.Cluster).validate(&p)
		if slugs[pl.Slug] {
			p.addf("pipeline %q appears twice", pl.Slug)
		}
		slugs[pl.Slug] = true
		if pl.Cluster != "" && !clusters[pl.Cluster] {
			p.addf("pipeline %q names cluster %q, which the file doesn't have", pl.Slug, pl.Cluster)
		}
	}
	return p.err()
}

// Seed brings the store into line with f: it creates what f has and the
// store doesn't, and updates what differs, leaving everything that
// matches at its version. Seeding the same file twice writes nothing the
// second time. It removes nothing f leaves out.
func (s *Service) Seed(ctx context.Context, f File) error {
	if err := f.Validate(); err != nil {
		return err
	}
	if err := s.seedGlobal(ctx, f.Global.limits()); err != nil {
		return err
	}
	clusters := map[string]string{}
	for _, fc := range f.Clusters {
		c, err := s.Store.ClusterNamed(ctx, fc.Name)
		switch {
		case errors.Is(err, ErrNotFound):
			c, err = s.CreateCluster(ctx, Cluster{Name: fc.Name, Description: fc.Description}, nil)
		case err == nil && c.Description != fc.Description:
			c.Description = fc.Description
			c, err = s.UpdateCluster(ctx, c, nil)
		}
		if err != nil {
			return err
		}
		clusters[fc.Name] = c.ID
		// A queue that stops being the default is written first, so the
		// one that becomes it finds the cluster's default free.
		for _, pass := range []bool{false, true} {
			for _, fq := range fc.Queues {
				if fq.Default == pass {
					if err := s.seedQueue(ctx, fq.queue(c.ID)); err != nil {
						return err
					}
				}
			}
		}
	}
	for _, fp := range f.Pipelines {
		if err := s.seedPipeline(ctx, fp.pipeline(clusters[fp.Cluster])); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) seedGlobal(ctx context.Context, want GlobalLimits) error {
	have, err := s.Store.GlobalLimits(ctx)
	switch {
	case errors.Is(err, ErrNotFound):
	case err != nil:
		return err
	default:
		want.Version = have.Version
		if have.Equal(want) {
			return nil
		}
	}
	_, err = s.SetGlobalLimits(ctx, want, nil)
	return err
}

func (s *Service) seedQueue(ctx context.Context, want Queue) error {
	have, err := s.Store.QueueKeyed(ctx, want.ClusterID, want.Key)
	if errors.Is(err, ErrNotFound) {
		_, err = s.CreateQueue(ctx, want, nil)
		return err
	}
	if err != nil {
		return err
	}
	want.ID, want.Version = have.ID, have.Version
	if sameQueue(have, want) {
		return nil
	}
	_, err = s.UpdateQueue(ctx, want, nil)
	return err
}

func (s *Service) seedPipeline(ctx context.Context, want Pipeline) error {
	have, err := s.Store.PipelineSlugged(ctx, want.Slug)
	if errors.Is(err, ErrNotFound) {
		_, err = s.CreatePipeline(ctx, want, nil)
		return err
	}
	if err != nil {
		return err
	}
	want.ID, want.Version = have.ID, have.Version
	if samePipeline(have, want) {
		return nil
	}
	_, err = s.UpdatePipeline(ctx, want, nil)
	return err
}

// samePipeline reports whether a and b are equal, audiences compared by
// content.
func samePipeline(a, b Pipeline) bool {
	return a.ID == b.ID && a.ClusterID == b.ClusterID && a.Slug == b.Slug && a.Name == b.Name && a.Steps == b.Steps && a.Repository == b.Repository &&
		a.DefaultBranch == b.DefaultBranch && a.Limit == b.Limit && a.Priority == b.Priority &&
		a.DefaultTimeout == b.DefaultTimeout && a.MaximumTimeout == b.MaximumTimeout && a.Version == b.Version &&
		slices.Equal(a.OIDCAudiences, b.OIDCAudiences) &&
		a.SkipQueuedBranchBuilds == b.SkipQueuedBranchBuilds && a.SkipQueuedBranchBuildsFilter == b.SkipQueuedBranchBuildsFilter &&
		a.CancelRunningBranchBuilds == b.CancelRunningBranchBuilds && a.CancelRunningBranchBuildsFilter == b.CancelRunningBranchBuildsFilter
}

// sameQueue reports whether a and b are equal, tags compared by content.
func sameQueue(a, b Queue) bool {
	return a.ID == b.ID && a.ClusterID == b.ClusterID && a.Key == b.Key && a.Description == b.Description && a.Default == b.Default &&
		a.Limit == b.Limit && a.Version == b.Version && a.Template.Image == b.Template.Image && a.Template.Backend == b.Template.Backend &&
		a.Template.Resources == b.Template.Resources && maps.Equal(a.Template.Tags, b.Template.Tags) &&
		a.Template.HourlyPriceMicros == b.Template.HourlyPriceMicros && a.Template.ExpectedMinutes == b.Template.ExpectedMinutes &&
		a.Template.WorkloadIdentity == b.Template.WorkloadIdentity
}
