// Command tfdefs writes contrib/terraform/defs.json, the Terraform module's
// copy of what internal/infra/defs declares (docs/adr/0009-packaging-and-deployment.md,
// "One source of truth"). devtool.toml runs it as a generator, so
// go tool devtool check-generated fails when the committed file is stale.
//
//	go run ./internal/tools/tfdefs
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/infra/defs/routes"
)

// Path is where the module reads the file, from the repository root.
var Path = filepath.Join("contrib", "terraform", "defs.json")

type table struct {
	Name         string    `json:"name"`
	PartitionKey string    `json:"partition_key"`
	SortKey      string    `json:"sort_key"`
	StreamView   string    `json:"stream_view"`
	TTLAttribute string    `json:"ttl_attribute"`
	Indexes      []index   `json:"indexes"`
	Items        []itemKey `json:"items"`
}

type index struct {
	Name         string `json:"name"`
	PartitionKey string `json:"partition_key"`
	SortKey      string `json:"sort_key"`
}

type itemKey struct {
	Item         string `json:"item"`
	PartitionKey string `json:"partition_key"`
	SortKey      string `json:"sort_key"`
}

type bucket struct {
	Name                  string   `json:"name"`
	Expiry                []expiry `json:"expiry"`
	AbortUploadsAfterDays int      `json:"abort_uploads_after_days"`
	JobReached            bool     `json:"job_reached"`
}

type expiry struct {
	ID       string `json:"id"`
	TagKey   string `json:"tag_key,omitempty"`
	TagValue string `json:"tag_value,omitempty"`
	Prefix   string `json:"prefix,omitempty"`
	Days     int    `json:"days"`
	Setting  string `json:"setting,omitempty"`
}

type queue struct {
	Name              string `json:"name"`
	FIFO              bool   `json:"fifo"`
	HighThroughput    bool   `json:"high_throughput"`
	VisibilityTimeout int    `json:"visibility_timeout_seconds"`
	DeadLetter        string `json:"dead_letter,omitempty"`
	MaxReceives       int    `json:"max_receives,omitempty"`
}

type streamMapping struct {
	Function                       string   `json:"function"`
	Table                          string   `json:"table"`
	StartingPosition               string   `json:"starting_position"`
	BatchSize                      int      `json:"batch_size"`
	MaximumBatchingWindowInSeconds int      `json:"maximum_batching_window_in_seconds"`
	ParallelizationFactor          int      `json:"parallelization_factor"`
	BisectBatchOnFunctionError     bool     `json:"bisect_batch_on_function_error"`
	MaximumRetryAttempts           int      `json:"maximum_retry_attempts"`
	MaximumRecordAgeInSeconds      int      `json:"maximum_record_age_in_seconds"`
	ReportBatchItemFailures        bool     `json:"report_batch_item_failures"`
	OnFailure                      string   `json:"on_failure"`
	FilterCriteria                 []string `json:"filter_criteria"`
}

type queueMapping struct {
	Function                string `json:"function"`
	Queue                   string `json:"queue"`
	BatchSize               int    `json:"batch_size"`
	ReportBatchItemFailures bool   `json:"report_batch_item_failures"`
	MaximumConcurrency      int    `json:"maximum_concurrency"`
}

type key struct {
	Name  string `json:"name"`
	Spec  string `json:"spec"`
	Usage string `json:"usage"`
}

type function struct {
	Name    string `json:"name"`
	Timeout int    `json:"timeout_seconds"`
	Memory  int    `json:"memory_mb"`
}

type route struct {
	Mapping     string `json:"mapping,omitempty"`
	Method      string `json:"method"`
	Path        string `json:"path"`
	Integration string `json:"integration"`
	Function    string `json:"function"`
}

type ingress struct {
	HTTPAPITimeout int      `json:"http_api_timeout_seconds"`
	MaxPayload     int      `json:"max_payload_bytes"`
	StreamIdle     int      `json:"stream_idle_seconds"`
	StreamMax      int      `json:"stream_max_seconds"`
	BinaryMedia    []string `json:"binary_media_types"`
	Routes         []route  `json:"routes"`
}

// Doc is the file's content.
type Doc struct {
	Table          table           `json:"table"`
	Buckets        []bucket        `json:"buckets"`
	Queues         []queue         `json:"queues"`
	StreamMappings []streamMapping `json:"stream_mappings"`
	QueueMappings  []queueMapping  `json:"queue_mappings"`
	Functions      []function      `json:"functions"`
	Keys           []key           `json:"keys"`
	Ingress        ingress         `json:"ingress"`
	JobRunnerRole  string          `json:"job_runner_role"`
}

// Build is the file's content from defs. Every list is present, empty
// rather than null, so the module can count and iterate it.
func Build() Doc {
	d := Doc{
		Buckets: []bucket{}, Queues: []queue{}, StreamMappings: []streamMapping{},
		QueueMappings: []queueMapping{}, Functions: []function{}, Keys: []key{},
		Table: table{
			Indexes: []index{}, Items: []itemKey{},
			Name: defs.Thresh.Name, PartitionKey: defs.Thresh.PartitionKey, SortKey: defs.Thresh.SortKey,
			StreamView: defs.Thresh.StreamView, TTLAttribute: defs.Thresh.TTLAttribute,
		},
		Ingress: ingress{
			Routes:         []route{},
			HTTPAPITimeout: int(routes.HTTPAPITimeout.Seconds()), MaxPayload: routes.MaxPayload,
			StreamIdle: int(routes.StreamIdle.Seconds()), StreamMax: int(routes.StreamMax.Seconds()),
			BinaryMedia: routes.BinaryMediaTypes,
		},
		JobRunnerRole: defs.JobRunner.Name,
	}
	for _, i := range defs.Thresh.Indexes {
		d.Table.Indexes = append(d.Table.Indexes, index(i))
	}
	for _, i := range defs.Items {
		d.Table.Items = append(d.Table.Items, itemKey(i))
	}
	for _, b := range defs.Buckets {
		out := bucket{Name: b.Name, AbortUploadsAfterDays: b.AbortUploadsAfter, JobReached: b.JobReached, Expiry: []expiry{}}
		for _, e := range b.Expiry {
			out.Expiry = append(out.Expiry, expiry(e))
		}
		d.Buckets = append(d.Buckets, out)
	}
	for _, q := range defs.Queues {
		out := queue(q)
		if out.VisibilityTimeout == 0 {
			out.VisibilityTimeout = defs.DefaultVisibilityTimeout
		}
		d.Queues = append(d.Queues, out)
	}
	for _, m := range defs.StreamMappings {
		d.StreamMappings = append(d.StreamMappings, streamMapping{
			Function: m.Function, Table: m.Table, StartingPosition: m.StartingPosition, BatchSize: m.BatchSize,
			MaximumBatchingWindowInSeconds: m.MaximumBatchingWindowInSeconds, ParallelizationFactor: m.ParallelizationFactor,
			BisectBatchOnFunctionError: m.BisectBatchOnFunctionError, MaximumRetryAttempts: m.MaximumRetryAttempts,
			MaximumRecordAgeInSeconds: m.MaximumRecordAgeInSeconds, ReportBatchItemFailures: m.ReportBatchItemFailures,
			OnFailure: m.OnFailure, FilterCriteria: append([]string{}, m.FilterCriteria()...),
		})
	}
	for _, m := range defs.QueueMappings {
		d.QueueMappings = append(d.QueueMappings, queueMapping(m))
	}
	for _, f := range defs.Functions {
		d.Functions = append(d.Functions, function{Name: f.Name, Timeout: f.DeployedTimeout(), Memory: f.Memory})
	}
	for _, k := range defs.Keys {
		d.Keys = append(d.Keys, key(k))
	}
	for _, r := range routes.Routes {
		d.Ingress.Routes = append(d.Ingress.Routes, route{Mapping: r.Mapping, Method: r.Method, Path: r.Path, Integration: string(r.Integration), Function: r.Function})
	}
	return d
}

// Render is the file's bytes: the document with its object keys sorted
// and two-space indentation, ending in a newline.
func Render(d Doc) ([]byte, error) {
	b, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	// A round trip through maps sorts every object's keys.
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func main() {
	b, err := Render(Build())
	if err == nil {
		err = os.MkdirAll(filepath.Dir(Path), 0o755)
	}
	if err == nil {
		err = os.WriteFile(Path, b, 0o644)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "tfdefs:", err)
		os.Exit(1)
	}
}
