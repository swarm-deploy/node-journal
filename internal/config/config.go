// Package config owns YAML configuration, defaults, and validation.
package config

import (
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration extends Go durations with a day suffix (24 hours).
type Duration time.Duration

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	s := n.Value
	var v time.Duration
	var err error
	if strings.HasSuffix(s, "d") {
		var days int64
		days, err = strconv.ParseInt(strings.TrimSuffix(s, "d"), 10, 64)
		if err == nil {
			if days > math.MaxInt64/int64(24*time.Hour) || days < 0 {
				return fmt.Errorf("invalid day duration")
			}
			v = time.Duration(days) * 24 * time.Hour
		}
	} else if s == "0" {
		v = 0
	} else {
		v, err = time.ParseDuration(s)
	}
	if err != nil {
		return fmt.Errorf("invalid duration: %w", err)
	}
	*d = Duration(v)
	return nil
}

// Config is the complete runtime configuration.
type Config struct {
	// Mode selects all, write, or read services.
	Mode string `yaml:"mode"`
	// GRPC configures the API listener.
	GRPC Listener `yaml:"grpc"`
	// Metrics configures the Prometheus listener; empty address disables it.
	Metrics Listener `yaml:"metrics"`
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
type Database struct {
	// DSN is a filesystem path, not an arbitrary SQLite URI.
	DSN string `yaml:"dsn"`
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
	StaleAfter Duration `yaml:"stale_after"`
}
type Retention struct {
	// Period is event lifetime; zero disables cleanup.
	Period Duration `yaml:"period"`
	// CleanupInterval is the delay between cleanup runs.
	CleanupInterval Duration `yaml:"cleanup_interval"`
	// BatchSize limits each deletion transaction.
	BatchSize int `yaml:"batch_size"`
}

func Defaults() Config {
	return Config{
		Mode:      "all",
		GRPC:      Listener{":9090"},
		Metrics:   Listener{":9091"},
		Database:  Database{"/data/node-journal.sqlite"},
		Ingest:    Ingest{500, 2097152, 128},
		Producers: Producers{Duration(2 * time.Minute)},
		Retention: Retention{Duration(30 * 24 * time.Hour), Duration(time.Hour), 1000},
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
	if c.Ingest.MaxBatchEvents < 1 || c.Ingest.MaxBatchEvents > 10000 || c.Ingest.MaxRequestBytes < 1024 || c.Ingest.MaxRequestBytes > 64<<20 || c.Ingest.QueueSize < 1 || c.Ingest.QueueSize > 10000 {
		return fmt.Errorf("invalid ingestion limits")
	}
	if c.Producers.StaleAfter <= 0 || c.Retention.Period < 0 || c.Retention.CleanupInterval <= 0 || c.Retention.BatchSize < 1 || c.Retention.BatchSize > 100000 {
		return fmt.Errorf("invalid producer or retention settings")
	}
	return nil
}
