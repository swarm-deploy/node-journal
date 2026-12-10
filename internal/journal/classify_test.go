package journal

import (
	"strings"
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
		{"health running", "container", "health_status", "health_status", "running", nil, Info, "container_health_running"},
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
		{"other signal", "container", "kill", "signal", "SIGHUP", nil, Info, "container_signal_sent"},
		{"missing signal", "container", "kill", "", "", nil, Info, "unclassified_event"},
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
		{"service_created", "service", "create", "update_state_new", "", nil, Info, "service_created"},
		{"service_removed", "service", "remove", "update_state_new", "", nil, Info, "service_removed"},
		{"service_updated", "service", "update", "update_state_new", "", nil, Info, "service_updated"},
		{"service_update_started", "service", "update", "update_state_new", "updating", nil, Info, "service_update_started"},
		{"service_update_completed", "service", "update", "update_state_new", "completed", nil, Info, "service_update_completed"},
		{"service_update_paused", "service", "update", "update_state_new", "paused", nil, Error, "service_update_paused"},
		{"service_rollback_started", "service", "update", "update_state_new", "rollback_started", nil, Warning, "service_rollback_started"},
		{"service_rollback_completed", "service", "update", "update_state_new", "rollback_completed", nil, Warning, "service_rollback_completed"},
		{"service_rollback_paused", "service", "update", "update_state_new", "rollback_paused", nil, Error, "service_rollback_paused"},
		{"node disconnected", "node", "disconnected", "status", "down", nil, Error, "node_disconnected"},
		{"gap", "collector", "gap_detected", "", "", nil, Error, "event_history_gap"},
		{"overflow", "collector", "spool_overflow", "", "", nil, Critical, "event_spool_overflow"},
		{"image delete", "image", "delete", "", "", nil, Info, "image_deleted"},
		{"image remove", "image", "remove", "", "", nil, Info, "image_deleted"},
		{"image tag", "image", "tag", "", "", nil, Info, "image_tagged"},
		{"image untag", "image", "untag", "", "", nil, Info, "image_untagged"},
		{"image prune", "image", "prune", "", "", nil, Info, "image_pruned"},
		{"unknown image action", "image", "unknown", "", "", nil, Info, "unclassified_event"},
		{"unknown health", "container", "health_status", "health_status", "starting", nil, Info, "unclassified_event"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := Classify(IncomingEvent{Source: "docker_events", ObjectType: tc.kind, Action: tc.action, Attributes: map[string]string{tc.key: tc.value}, ExitCode: tc.exit})
			assert.Equal(t, tc.severity, got)
			assert.Equal(t, tc.reason, reason)
		})
	}
	assert.Equal(t, "docker-events/v4", Classifier)
}
func TestValidation(t *testing.T) {
	p := ProducerMetadata{ID: "7bc456eb-5742-4998-80cf-26dacb47a3a2", NodeID: "node"}
	event := IncomingEvent{Sequence: 1, OccurredAt: time.Now(), Source: "docker_events", Scope: "local", ObjectType: "container", Action: "start"}
	require.NoError(t, ValidateBatch(p, []IncomingEvent{event}, 500, 2097152, 100))
	for _, tc := range []struct {
		name   string
		change func(*IncomingEvent)
	}{
		{"short ID", func(e *IncomingEvent) { e.SourceEventID = "abc" }},
		{"long ID", func(e *IncomingEvent) { e.SourceEventID = strings.Repeat("a", 65) }},
		{"uppercase ID", func(e *IncomingEvent) { e.SourceEventID = strings.Repeat("A", 64) }},
		{"non-hex ID", func(e *IncomingEvent) { e.SourceEventID = strings.Repeat("z", 64) }},
		{"zero sequence", func(e *IncomingEvent) { e.Sequence = 0 }},
		{"source", func(e *IncomingEvent) { e.Source = "docker_journal" }},
		{"object", func(e *IncomingEvent) { e.ObjectType = "node" }},
		{"timestamp", func(e *IncomingEvent) { e.OccurredAt = time.Time{} }},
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

func TestServiceEventValidation(t *testing.T) {
	producer := ProducerMetadata{ID: "7bc456eb-5742-4998-80cf-26dacb47a3a2", NodeID: "manager"}
	for _, tc := range []struct {
		name, scope, action string
		attributes          map[string]string
		valid               bool
	}{
		{"diff", "swarm", "update", map[string]string{
			"image_old": "web:1", "image_new": "web:2", "replicas_old": "0", "replicas_new": "3",
			"update_state_old": "updating", "update_state_new": "completed",
		}, true},
		{"no diff", "swarm", "update", nil, true},
		{"scope", "local", "update", nil, false},
		{"action", "swarm", "start", nil, false},
		{"remove with diff", "swarm", "remove", map[string]string{"image_old": "web:1"}, false},
		{"label", "swarm", "update", map[string]string{"some.label": "value"}, false},
		{"raw key", "swarm", "update", map[string]string{"image.old": "web:1"}, false},
		{"bad count", "swarm", "update", map[string]string{"replicas_new": "-1"}, false},
		{"bad state", "swarm", "update", map[string]string{"update_state_old": "unknown"}, false},
		{"long image", "swarm", "update", map[string]string{"image_new": strings.Repeat("x", 4097)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := IncomingEvent{Sequence: 1, OccurredAt: time.Now(), Source: "docker_events", Scope: tc.scope,
				ObjectType: "service", Action: tc.action, Attributes: tc.attributes}
			err := ValidateBatch(producer, []IncomingEvent{e}, 1, 2097152, 0)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestNodeEventValidation(t *testing.T) {
	producer := ProducerMetadata{ID: "7bc456eb-5742-4998-80cf-26dacb47a3a2", NodeID: "manager"}
	sourceID := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, scope, action, actorID, sourceEventID, status string
		extra                                               map[string]string
		valid                                               bool
	}{
		{"down", "swarm", "disconnected", "worker", sourceID, "down", nil, true},
		{"missing", "swarm", "disconnected", "worker", sourceID, "missing", nil, true},
		{"scope", "local", "disconnected", "worker", sourceID, "down", nil, false},
		{"action", "swarm", "update", "worker", sourceID, "down", nil, false},
		{"actor", "swarm", "disconnected", "", sourceID, "down", nil, false},
		{"source identity", "swarm", "disconnected", "worker", "", "down", nil, false},
		{"ready", "swarm", "disconnected", "worker", sourceID, "ready", nil, false},
		{"extra", "swarm", "disconnected", "worker", sourceID, "down", map[string]string{"raw": "value"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attributes := map[string]string{"status": tc.status}
			for key, value := range tc.extra {
				attributes[key] = value
			}
			event := IncomingEvent{
				Sequence: 1, OccurredAt: time.Now(), Source: "docker_events", Scope: tc.scope,
				ObjectType: "node", Action: tc.action, ActorID: tc.actorID,
				SourceEventID: tc.sourceEventID, Attributes: attributes,
			}
			err := ValidateBatch(producer, []IncomingEvent{event}, 1, 2097152, 0)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
