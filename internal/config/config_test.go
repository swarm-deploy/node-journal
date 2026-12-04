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
