// Package config owns YAML configuration, defaults, and validation.
package config

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/artarts36/specw"
	"go.yaml.in/yaml/v3"
)

// Config is the complete runtime configuration.
type Config struct {
	// Mode selects all, write, or read services.
	Mode string `yaml:"mode"`
	// GRPC configures the API listener.
	GRPC Listener `yaml:"grpc"`
	// Metrics configures the Prometheus listener; empty address disables it.
	Metrics Listener `yaml:"metrics"`
	// ResourceMetrics configures ingestion and storage of container metrics.
	ResourceMetrics ResourceMetrics `yaml:"resource_metrics"`
	// Database locates the SQLite file.
	Database Database `yaml:"database"`
	// Ingest bounds write work.
	Ingest Ingest `yaml:"ingest"`
	// Producers configures computed liveness.
	Producers Producers `yaml:"producers"`
	// Retention configures bounded expiry.
	Retention Retention `yaml:"retention"`
}
type Listener struct {
	// Address is a TCP host:port.
	Address string `yaml:"address"`
}
type ResourceMetrics struct {
	// Enabled exposes the resource metrics services for this process mode.
	Enabled bool `yaml:"enabled"`
	// Path overrides the default metrics.db beside the event journal.
	Path string `yaml:"path"`
	// WarmRetention is the lifetime of per-container five-minute buckets, at least one hour.
	WarmRetention specw.Duration `yaml:"warm_retention"`
	// ColdRetention is the lifetime of hourly workload profiles.
	ColdRetention specw.Duration `yaml:"cold_retention"`
}

func (c Config) MetricsPath() string {
	if c.ResourceMetrics.Path != "" {
		return c.ResourceMetrics.Path
	}
	return filepath.Join(filepath.Dir(c.Database.DSN), "metrics.db")
}

type Database struct {
	// DSN is a filesystem path, not an arbitrary SQLite URI.
	DSN string `yaml:"dsn"`
	// MaxSize limits the SQLite database file size.
	MaxSize ByteSize `yaml:"max_size"`
}
type Ingest struct {
	// MaxBatchEvents limits one append.
	MaxBatchEvents int `yaml:"max_batch_events"`
	// MaxRequestBytes limits decoded protobuf requests.
	MaxRequestBytes int `yaml:"max_request_bytes"`
	// QueueSize bounds pending write operations.
	QueueSize int `yaml:"queue_size"`
}
type Producers struct {
	// StaleAfter is the inactivity threshold.
	StaleAfter specw.Duration `yaml:"stale_after"`
}
type Retention struct {
	// Period is event lifetime; zero disables cleanup.
	Period specw.Duration `yaml:"period"`
	// CleanupInterval is the delay between cleanup runs.
	CleanupInterval specw.Duration `yaml:"cleanup_interval"`
	// BatchSize limits each deletion transaction.
	BatchSize int `yaml:"batch_size"`
}

func Defaults() Config {
	return Config{
		Mode:            "all",
		GRPC:            Listener{":9090"},
		Metrics:         Listener{":9091"},
		Database:        Database{DSN: "/data/node-journal.sqlite", MaxSize: ByteSize{Value: 2 << 30}},
		ResourceMetrics: ResourceMetrics{Enabled: true, WarmRetention: specw.Duration{Value: 72 * time.Hour}, ColdRetention: specw.Duration{Value: 30 * 24 * time.Hour}},
		Ingest:          Ingest{500, 2097152, 128},
		Producers:       Producers{StaleAfter: specw.Duration{Value: 2 * time.Minute}},
		Retention:       Retention{Period: specw.Duration{Value: 30 * 24 * time.Hour}, CleanupInterval: specw.Duration{Value: time.Hour}, BatchSize: 1000},
	}
}
func Load(r io.Reader) (Config, error) {
	c := Defaults()
	d := yaml.NewDecoder(r)
	d.KnownFields(true)
	if err := d.Decode(&c); err != nil && err != io.EOF {
		return c, fmt.Errorf("decode config: %w", err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return c, fmt.Errorf("configuration must contain one YAML document")
	}
	return c, c.Validate()
}
func (c Config) Validate() error {
	if c.Mode != "all" && c.Mode != "read" && c.Mode != "write" {
		return fmt.Errorf("mode must be all, read, or write")
	}
	for _, a := range []string{c.GRPC.Address, c.Metrics.Address} {
		if a == "" {
			continue
		}
		_, p, e := net.SplitHostPort(a)
		if e != nil {
			return fmt.Errorf("invalid listener address")
		}
		n, e := strconv.Atoi(p)
		if e != nil || n < 0 || n > 65535 {
			return fmt.Errorf("invalid listener port")
		}
	}
	if c.GRPC.Address == "" {
		return fmt.Errorf("grpc.address is required")
	}
	if c.GRPC.Address == c.Metrics.Address {
		return fmt.Errorf("grpc and metrics addresses must differ")
	}
	if strings.TrimSpace(c.Database.DSN) == "" || strings.HasPrefix(c.Database.DSN, "file:") || c.Database.DSN == ":memory:" {
		return fmt.Errorf("database.dsn must be a filesystem path")
	}
	if c.ResourceMetrics.Enabled {
		path := c.MetricsPath()
		if strings.TrimSpace(path) == "" || strings.HasPrefix(path, "file:") || path == ":memory:" {
			return fmt.Errorf("resource_metrics.path must be a filesystem path")
		}
		if c.ResourceMetrics.WarmRetention.Value <= 0 || c.ResourceMetrics.ColdRetention.Value <= 0 {
			return fmt.Errorf("resource metrics retention periods must be positive")
		}
		if c.ResourceMetrics.WarmRetention.Value < time.Hour {
			return fmt.Errorf("resource_metrics.warm_retention must be at least 1h")
		}
		a, err := filepath.Abs(c.Database.DSN)
		if err != nil {
			return err
		}
		b, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		ai, ae := os.Stat(a)
		bi, be := os.Stat(b)
		if a == b || (ae == nil && be == nil && os.SameFile(ai, bi)) {
			return fmt.Errorf("resource_metrics.path must differ from database.dsn")
		}
	}
	if c.Database.MaxSize.Value == 0 {
		return fmt.Errorf("database.max_size must be greater than zero")
	}
	if c.Ingest.MaxBatchEvents < 1 || c.Ingest.MaxBatchEvents > 10000 || c.Ingest.MaxRequestBytes < 1024 || c.Ingest.MaxRequestBytes > 64<<20 || c.Ingest.QueueSize < 1 || c.Ingest.QueueSize > 10000 {
		return fmt.Errorf("invalid ingestion limits")
	}
	if c.Producers.StaleAfter.Value <= 0 || c.Retention.Period.Value < 0 || c.Retention.CleanupInterval.Value <= 0 || c.Retention.BatchSize < 1 || c.Retention.BatchSize > 100000 {
		return fmt.Errorf("invalid producer or retention settings")
	}
	return nil
}
