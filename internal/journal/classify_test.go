package journal

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClassify(t *testing.T) {
	zero, nonzero := int32(0), int32(137)
	cases := []struct {
		name, kind, action, key, value string
		exit                           *int32
		severity                       int
		reason                         string
	}{
		{"create", "container", "create", "", "", nil, Info, "container_lifecycle"},
		{"start", "container", "start", "", "", nil, Info, "container_lifecycle"},
		{"stop", "container", "stop", "", "", nil, Info, "container_lifecycle"},
		{"destroy", "container", "destroy", "", "", nil, Info, "container_lifecycle"},
		{"healthy", "container", "health_status", "health_status", "healthy", nil, Info, "container_healthy"},
		{"unhealthy", "container", "health_status", "health_status", "unhealthy", nil, Warning, "container_unhealthy"},
		{"restart", "container", "restart", "", "", nil, Warning, "container_restarted"},
		{"die zero", "container", "die", "", "", &zero, Info, "container_exited"},
		{"die nonzero", "container", "die", "", "", &nonzero, Error, "container_exit_non_zero"},
		{"die absent", "container", "die", "", "", nil, Warning, "container_exit_code_unknown"},
		{"oom", "container", "oom", "", "", nil, Error, "container_oom"},
		{"sigterm", "container", "kill", "signal", "SIGTERM", nil, Info, "container_terminated"},
		{"sigkill", "container", "kill", "signal", "SIGKILL", nil, Warning, "container_force_killed"},
		{"numeric term", "container", "kill", "signal", "15", nil, Info, "container_terminated"},
		{"numeric kill", "container", "kill", "signal", "9", nil, Warning, "container_force_killed"},
		{"network create", "network", "create", "", "", nil, Info, "network_event"},
		{"network destroy", "network", "destroy", "", "", nil, Info, "network_event"},
		{"network connect", "network", "connect", "", "", nil, Info, "network_event"},
		{"network disconnect", "network", "disconnect", "", "", nil, Info, "network_event"},
		{"volume create", "volume", "create", "", "", nil, Info, "volume_event"},
		{"volume destroy", "volume", "destroy", "", "", nil, Info, "volume_event"},
		{"volume mount", "volume", "mount", "", "", nil, Info, "volume_event"},
		{"volume unmount", "volume", "unmount", "", "", nil, Info, "volume_event"},
		{"image pull", "image", "pull", "", "", nil, Info, "image_pulled"},
		{"reload", "daemon", "reload", "", "", nil, Info, "daemon_reloaded"},
		{"gap", "collector", "gap_detected", "", "", nil, Error, "event_history_gap"},
		{"overflow", "collector", "spool_overflow", "", "", nil, Critical, "event_spool_overflow"},
		{"unknown image action", "image", "tag", "", "", nil, Info, "unclassified_event"},
		{"unknown health", "container", "health_status", "health_status", "starting", nil, Info, "unclassified_event"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := Classify(IncomingEvent{Source: "docker_events", ObjectType: tc.kind, Action: tc.action, Attributes: map[string]string{tc.key: tc.value}, ExitCode: tc.exit})
			assert.Equal(t, tc.severity, got)
			assert.Equal(t, tc.reason, reason)
		})
	}
	assert.Equal(t, "docker-events/v1", Classifier)
}
func TestValidation(t *testing.T) {
	p := ProducerMetadata{ID: "7bc456eb-5742-4998-80cf-26dacb47a3a2", NodeID: "node"}
	event := IncomingEvent{Sequence: 1, OccurredAt: time.Now(), Source: "docker_events", Scope: "local", ObjectType: "container", Action: "start"}
	require.NoError(t, ValidateBatch(p, []IncomingEvent{event}, 500, 2097152, 100))
	for _, tc := range []struct {
		name   string
		change func(*IncomingEvent)
	}{
		{"zero sequence", func(e *IncomingEvent) { e.Sequence = 0 }},
		{"source", func(e *IncomingEvent) { e.Source = "docker_journal" }},
		{"object", func(e *IncomingEvent) { e.ObjectType = "node" }},
		{"timestamp", func(e *IncomingEvent) { e.OccurredAt = time.Time{} }},
		{"raw JSON", func(e *IncomingEvent) { e.Raw = []byte("invalid") }},
		{"empty raw JSON", func(e *IncomingEvent) { e.Raw = []byte{} }},
		{"scope", func(e *IncomingEvent) { e.Scope = "" }},
		{"action", func(e *IncomingEvent) { e.Action = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := event
			tc.change(&e)
			assert.Error(t, ValidateBatch(p, []IncomingEvent{e}, 500, 2097152, 100))
		})
	}
	assert.Error(t, ValidateBatch(p, []IncomingEvent{event}, 500, 2097152, 2097153))
	assert.Error(t, ValidateBatch(p, []IncomingEvent{event, event}, 1, 2097152, 100))
}

func TestProducerLivenessBoundary(t *testing.T) {
	now := time.Now()
	after := 2 * time.Minute
	p := Producer{LastSeenAt: now.Add(-after)}
	assert.False(t, p.Stale(now, after))
	p.LastSeenAt = p.LastSeenAt.Add(-time.Nanosecond)
	assert.True(t, p.Stale(now, after))
}
