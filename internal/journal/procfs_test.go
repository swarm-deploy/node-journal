package journal

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProcfsContract(t *testing.T) {
	producer := ProducerMetadata{ID: uuid.NewString(), NodeID: "worker", EngineID: "local-engine"}
	node := IncomingEvent{
		Sequence: 1, OccurredAt: time.Now().UTC(), Source: "procfs", Scope: "local",
		ObjectType: "node", Action: "rebooted", ActorID: producer.NodeID, SourceEventID: strings.Repeat("a", 64),
	}
	daemon := node
	daemon.ObjectType, daemon.Action, daemon.ActorID = "daemon", "restarted", producer.EngineID
	for _, tc := range []struct {
		event  IncomingEvent
		reason string
	}{
		{node, "node_rebooted"},
		{daemon, "daemon_restarted"},
	} {
		require.NoError(t, ValidateBatch(producer, []IncomingEvent{tc.event}, 10, 1024, 0))
		severity, reason := Classify(tc.event)
		assert.Equal(t, Info, severity)
		assert.Equal(t, tc.reason, reason)
	}

	for _, tc := range []struct {
		name   string
		event  IncomingEvent
		change func(*IncomingEvent)
	}{
		{"wrong source", node, func(e *IncomingEvent) { e.Source = "other" }},
		{"Docker reboot", node, func(e *IncomingEvent) { e.Source, e.Scope = "docker_events", "swarm" }},
		{"Docker restart", daemon, func(e *IncomingEvent) { e.Source = "docker_events" }},
		{"swarm scope", node, func(e *IncomingEvent) { e.Scope = "swarm" }},
		{"missing scope", daemon, func(e *IncomingEvent) { e.Scope = "" }},
		{"wrong node", node, func(e *IncomingEvent) { e.ActorID = "other-worker" }},
		{"wrong engine", daemon, func(e *IncomingEvent) { e.ActorID = producer.NodeID }},
		{"missing actor", daemon, func(e *IncomingEvent) { e.ActorID = "" }},
		{"reload", daemon, func(e *IncomingEvent) { e.Action = "reload" }},
		{"disconnect", node, func(e *IncomingEvent) { e.Action = "disconnected" }},
		{"wrong object", daemon, func(e *IncomingEvent) { e.ObjectType = "container" }},
		{"missing source ID", node, func(e *IncomingEvent) { e.SourceEventID = "" }},
		{"uppercase source ID", daemon, func(e *IncomingEvent) { e.SourceEventID = strings.Repeat("A", 64) }},
		{"short source ID", node, func(e *IncomingEvent) { e.SourceEventID = "1234" }},
		{"raw attributes", node, func(e *IncomingEvent) { e.Attributes = map[string]string{"boot": "raw"} }},
		{"actor name", node, func(e *IncomingEvent) { e.ActorName = "unexpected" }},
		{"exit code", daemon, func(e *IncomingEvent) { e.ExitCode = new(int32(0)) }},
		{"container", daemon, func(e *IncomingEvent) { e.ContainerID = "id" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.change(&tc.event)
			var invalid *Invalid
			require.ErrorAs(t, ValidateBatch(producer, []IncomingEvent{tc.event}, 10, 1024, 0), &invalid)
		})
	}

	daemon.Source, daemon.Action = "docker_events", "reload"
	require.NoError(t, ValidateBatch(producer, []IncomingEvent{daemon}, 10, 1024, 0))
	severity, reason := Classify(daemon)
	assert.Equal(t, Info, severity)
	assert.Equal(t, "daemon_reloaded", reason)
}
