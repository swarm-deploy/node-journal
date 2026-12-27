// Package metrics aggregates the resource observations collected by node-agent.
package metrics

import (
	"context"
	"time"
)

const (
	BucketWidth = 5 * time.Minute
	// FlushGrace keeps a completed interval open for delayed observations.
	FlushGrace  = 30 * time.Second
	HeadroomTTL = 2 * time.Minute
	WarmWindow  = 48 * time.Hour
	Swarm       = "swarm_task"
	Compose     = "compose"
	Standalone  = "standalone"
)

type Container struct {
	// ID identifies a concrete container, across restarts of its workload.
	ID string `db:"container_id"`
	// Kind is swarm_task, compose, or standalone.
	Kind string `db:"kind"`
	// Workload identifies the service or local workload.
	Workload string `db:"workload_name"`
	// Task identifies a Swarm task.
	Task string `db:"task_id"`
	// Slot is the Swarm replica slot.
	Slot uint32 `db:"slot"`
	// Node identifies the reporting node.
	Node string `db:"node_id"`
}

type Headroom struct {
	// Node identifies the reporting node.
	Node string `db:"node_id"`
	// Updated is the collection time in Unix nanoseconds.
	Updated int64 `db:"updated_at"`
	// TotalCPU is node capacity in cores.
	TotalCPU float64 `db:"total_cpu"`
	// FreeCPU is the available number of cores.
	FreeCPU float64 `db:"free_cpu"`
	// TotalMem is physical memory in bytes.
	TotalMem uint64 `db:"total_mem"`
	// AvailableMem is available memory in bytes.
	AvailableMem uint64 `db:"available_mem"`
}

type Measurement struct {
	// CPU is the sampled number of cores.
	CPU float64
	// Throttled is the fraction of throttled CPU periods.
	Throttled float64
	// Mem is resident memory in MiB.
	Mem float64
	// Peak is peak memory in MiB.
	Peak float64
	// OOM counts kills since the previous observation.
	OOM uint32
}

type Sample struct {
	// Container identifies this observation.
	Container
	// Measurement contains agent-computed values.
	Measurement
}

type Bucket struct {
	// Container identifies the series.
	Container
	// TS is the bucket start in Unix seconds.
	TS int64
	// Points are keyed by collection time in Unix nanoseconds to deduplicate retries.
	Points map[int64]Measurement
}

type Summary struct {
	// Count is the number of agent observations.
	Count int64 `db:"samples_count"`
	// CPUAvg is sample-weighted CPU usage in cores.
	CPUAvg float64 `db:"cpu_avg"`
	// CPUP95 is the nearest-rank CPU percentile in cores.
	CPUP95 float64 `db:"cpu_p95"`
	// CPUMax is the greatest observed CPU usage in cores.
	CPUMax float64 `db:"cpu_max"`
	// Throttled is the sample-weighted throttled fraction.
	Throttled float64 `db:"cpu_throttled_ratio"`
	// MemAvg is sample-weighted memory usage in MiB.
	MemAvg float64 `db:"mem_avg_mb"`
	// MemP95 is the nearest-rank memory percentile in MiB.
	MemP95 float64 `db:"mem_p95_mb"`
	// MemMax includes reported memory peaks in MiB.
	MemMax float64 `db:"mem_max_mb"`
	// OOM is the sum of kill deltas.
	OOM int64 `db:"oom_kills"`
}

type Rollup struct {
	// Container identifies the series.
	Container
	// Summary aggregates observations of this container.
	Summary
	// TS is the five-minute bucket start in Unix seconds.
	TS int64 `db:"bucket_ts"`
}

type Hour struct {
	// Kind identifies the workload type.
	Kind string `db:"kind"`
	// Workload identifies the workload.
	Workload string `db:"workload_name"`
	// TS is the hour start in Unix seconds.
	TS int64 `db:"bucket_ts"`
	// Summary aggregates observations per replica.
	Summary
	// Buckets is the number of distinct five-minute intervals with observations.
	Buckets int64 `db:"observed_buckets"`
	// Active is the maximum concurrent task count in a five-minute bucket.
	Active int64 `db:"active_tasks_max"`
	// MemSkew is the ratio of maximum to median container memory usage.
	MemSkew float64 `db:"mem_skew_ratio"`
	// CPUSkew is the ratio of maximum to median container CPU usage.
	CPUSkew float64 `db:"cpu_skew_ratio"`
}

type Filter struct {
	// From is the first included bucket start in Unix seconds.
	From int64
	// To is the last included bucket start in Unix seconds.
	To int64
	// Service selects a Swarm workload.
	Service string
	// Node selects all kinds on a node.
	Node string
	// Task selects a Swarm task.
	Task string
	// ID selects an individual container.
	ID string
}

// FlushBatch is the complete set of changes for one SQLite commit.
type FlushBatch struct {
	// Rows replace the matching five-minute rollups.
	Rows []Rollup
	// Open contains unfinished buckets to checkpoint on shutdown.
	Open []Bucket
	// Nodes contains headroom still within its TTL.
	Nodes []Headroom
	// Cutoff is the first open five-minute bucket, in Unix seconds.
	Cutoff int64
	// WarmFrom is the retention boundary for fully recomputable hours.
	WarmFrom int64
}

type Repository interface {
	// ReportFilesystems replaces one node's filesystem inventory atomically.
	ReportFilesystems(context.Context, string, int64, []Filesystem) (uint32, error)
	// ReportVolumes replaces one node's volumes, attachments and measurements atomically.
	ReportVolumes(context.Context, string, int64, []Volume) (uint32, error)
	// ListVolumes selects unique volumes in descending size order.
	ListVolumes(context.Context, VolumeFilter) ([]ListedVolume, error)
	// Storage reads a consistent view across both inventories and their histories.
	Storage(context.Context, StorageQuery) ([]NodeStorage, error)
	// Restore returns unfinished buckets and the start of the next writable bucket.
	Restore(context.Context) ([]Bucket, int64, error)
	// Save atomically replaces rollups, checkpoints unfinished buckets and persists headroom.
	Save(context.Context, FlushBatch) error
	// Warm returns matching five-minute rollups.
	Warm(context.Context, Filter) ([]Rollup, error)
	// Cold returns matching hourly Swarm service rollups.
	Cold(context.Context, string, int64, int64) ([]Hour, error)
	// Nodes returns headroom collected after the exclusive cutoff.
	Nodes(context.Context, int64) ([]Headroom, error)
	// Downsample processes pending completed hours.
	Downsample(context.Context, time.Time) error
	// Retain expires rows in bounded transactions.
	Retain(context.Context, time.Time, time.Time, time.Time) error
}
