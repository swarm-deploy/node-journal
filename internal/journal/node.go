package journal

import "strings"

func validateNode(event IncomingEvent) error {
	if event.Scope != "swarm" {
		return &Invalid{"node events require swarm scope"}
	}
	if strings.TrimSpace(event.ActorID) == "" {
		return &Invalid{"node events require actor_id"}
	}
	if event.SourceEventID == "" {
		return &Invalid{"node events require source_event_id"}
	}
	if event.Action == "removed" {
		if len(event.Attributes) != 0 {
			return &Invalid{"node removed events must not contain status attributes"}
		}
		return nil
	}
	if len(event.Attributes) != 2 {
		return &Invalid{"node connectivity events require previous_status and status"}
	}
	previous, current := event.Attributes["previous_status"], event.Attributes["status"]
	switch event.Action {
	case "disconnected":
		if previous == "ready" && disconnectedNodeState(current) {
			return nil
		}
	case "connected":
		if disconnectedNodeState(previous) && current == "ready" {
			return nil
		}
	default:
		return &Invalid{"unsupported node action"}
	}
	return &Invalid{"invalid node state transition"}
}

func disconnectedNodeState(state string) bool {
	switch state {
	case "unknown", "down", "disconnected":
		return true
	default:
		return false
	}
}
