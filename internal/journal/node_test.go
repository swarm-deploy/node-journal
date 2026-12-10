package journal

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNodeEventValidation(t *testing.T) {
	producer := ProducerMetadata{ID: "7bc456eb-5742-4998-80cf-26dacb47a3a2", NodeID: "manager"}
	for _, tc := range []struct {
		name, action, previous, current string
		mutate                          func(*IncomingEvent)
		valid                           bool
	}{
		{"down", "disconnected", "ready", "down", nil, true},
		{"unknown", "disconnected", "ready", "unknown", nil, true},
		{"disconnected", "disconnected", "ready", "disconnected", nil, true},
		{"recover down", "connected", "down", "ready", nil, true},
		{"recover unknown", "connected", "unknown", "ready", nil, true},
		{"recover disconnected", "connected", "disconnected", "ready", nil, true},
		{"removed", "removed", "", "", nil, true},
		{"missing is not a Docker transition", "disconnected", "ready", "missing", nil, false},
		{"no transition", "disconnected", "down", "down", nil, false},
		{"wrong direction", "connected", "ready", "down", nil, false},
		{"missing previous", "connected", "", "ready", nil, false},
		{"invalid status", "disconnected", "ready", "garbage", nil, false},
		{"unsupported action", "update", "ready", "down", nil, false},
		{"scope", "disconnected", "ready", "down", func(e *IncomingEvent) { e.Scope = "local" }, false},
		{"actor", "connected", "down", "ready", func(e *IncomingEvent) { e.ActorID = " " }, false},
		{"identity", "connected", "down", "ready", func(e *IncomingEvent) { e.SourceEventID = "" }, false},
		{"extra", "disconnected", "ready", "down", func(e *IncomingEvent) { e.Attributes["raw"] = "value" }, false},
		{"missing attribute", "disconnected", "ready", "down", func(e *IncomingEvent) { delete(e.Attributes, "previous_status") }, false},
		{"removal with status", "removed", "ready", "down", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := IncomingEvent{
				Sequence: 1, OccurredAt: time.Now(), Source: "docker_events", Scope: "swarm",
				ObjectType: "node", Action: tc.action, ActorID: "worker",
				SourceEventID: strings.Repeat("a", 64), Attributes: map[string]string{},
			}
			if tc.previous != "" || tc.current != "" {
				event.Attributes = map[string]string{"previous_status": tc.previous, "status": tc.current}
			}
			if tc.mutate != nil {
				tc.mutate(&event)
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
