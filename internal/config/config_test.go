package config

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultsAndYAML(t *testing.T) {
	c, err := Load(strings.NewReader(""))
	require.NoError(t, err)
	assert.Equal(t, Defaults(), c)
	assert.Equal(t, 30*24*time.Hour, c.Retention.Period.Value)
	assert.EqualValues(t, 2<<30, c.Database.MaxSize.Value)
	c, err = Load(strings.NewReader("mode: read\nretention:\n  period: 0\nmetrics:\n  address: ''\n"))
	require.NoError(t, err)
	assert.Equal(t, "read", c.Mode)
	assert.Zero(t, c.Retention.Period.Value)
	assert.Empty(t, c.Metrics.Address)
	c, err = Load(strings.NewReader("retention:\n  period: 720h\n"))
	require.NoError(t, err)
	assert.Equal(t, Defaults().Retention, c.Retention)
	c, err = Load(strings.NewReader("database:\n  max_size: 2GB\n"))
	require.NoError(t, err)
	assert.EqualValues(t, 2_000_000_000, c.Database.MaxSize.Value)
	c, err = Load(strings.NewReader("database:\n  max_size: 2147483648\n"))
	require.NoError(t, err)
	assert.EqualValues(t, 2<<30, c.Database.MaxSize.Value)
}
func TestDatabaseMaxSizeYAML(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  uint64
	}{
		{"2147483648", 2 << 30},
		{"2_147_483_648", 2 << 30},
		{"0x80000000", 2 << 30},
		{"01000000", 262144},
		{"0o1000000", 262144},
		{"2GiB", 2 << 30},
		{"2GB", 2_000_000_000},
		{"'2147483648'", 2 << 30},
	} {
		t.Run(tc.input, func(t *testing.T) {
			c, err := Load(strings.NewReader("database:\n  max_size: " + tc.input + "\n"))
			require.NoError(t, err)
			assert.Equal(t, tc.want, c.Database.MaxSize.Value)
		})
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, input := range []string{
		"unknown: value",
		"mode: invalid",
		"ingest:\n  queue_size: 0",
		"ingest:\n  max_batch_events: -1",
		"ingest:\n  max_request_bytes: 0",
		"retention:\n  period: -1h",
		"retention:\n  period: invalid",
		"retention:\n  cleanup_interval: 0",
		"retention:\n  batch_size: 0",
		"producers:\n  stale_after: 0",
		"database:\n  dsn: ':memory:'",
		"database:\n  max_size: 0",
		"database:\n  max_size: -1",
		"database:\n  max_size: -0x1",
		"database:\n  max_size: 18446744073709551616",
		"database:\n  max_size: invalid",
		"database:\n  max_size: {}",
		"grpc:\n  address: invalid",
		"grpc:\n  address: ':99999'",
		"grpc:\n  address: ':9091'",
		"mode: all\n---\nmode: read",
	} {
		t.Run(input, func(t *testing.T) { _, err := Load(strings.NewReader(input)); assert.Error(t, err) })
	}
}

func TestResourceMetricsConfiguration(t *testing.T) {
	c, err := Load(strings.NewReader("database:\n  dsn: /data/events.db\n"))
	require.NoError(t, err)
	assert.True(t, c.ResourceMetrics.Enabled)
	assert.Equal(t, "/data/metrics.db", c.MetricsPath())
	assert.Equal(t, 72*time.Hour, c.ResourceMetrics.WarmRetention.Value)
	assert.Equal(t, 720*time.Hour, c.ResourceMetrics.ColdRetention.Value)
	c, err = Load(strings.NewReader("resource_metrics:\n  path: /other/resources.db\n  warm_retention: 48h\n  cold_retention: 600h\n"))
	require.NoError(t, err)
	assert.Equal(t, "/other/resources.db", c.MetricsPath())
	assert.Equal(t, 48*time.Hour, c.ResourceMetrics.WarmRetention.Value)
	c, err = Load(strings.NewReader("resource_metrics:\n  enabled: false\n"))
	require.NoError(t, err)
	assert.False(t, c.ResourceMetrics.Enabled)
	for _, input := range []string{"database:\n  dsn: /data/metrics.db", "resource_metrics:\n  cold_retention: -1h", "resource_metrics:\n  path: ':memory:'"} {
		_, err = Load(strings.NewReader(input))
		assert.Error(t, err)
	}
}

func TestResourceMetricsWarmRetentionMinimum(t *testing.T) {
	for _, tc := range []struct {
		retention string
		valid     bool
	}{
		{"30m", false},
		{"59m59s", false},
		{"1h", true},
		{"24h", true},
		{"72h", true},
	} {
		t.Run(tc.retention, func(t *testing.T) {
			c, err := Load(strings.NewReader("resource_metrics:\n  warm_retention: " + tc.retention + "\n"))
			if tc.valid {
				require.NoError(t, err)
				assert.NoError(t, c.Validate())
			} else {
				require.ErrorContains(t, err, "resource_metrics.warm_retention must be at least 1h")
				assert.Error(t, c.Validate())
			}
		})
	}
}
