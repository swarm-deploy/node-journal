package journal

import "strings"

// Classify assigns technical severity without consulting deployment state.
func Classify(e IncomingEvent) (int, string) {
	if e.Source == "procfs" {
		if reason := procfsReason(e); reason != "" {
			return Info, reason
		}
	}
	if e.Source != "docker_events" {
		return Info, "unclassified_event"
	}
	switch e.ObjectType {
	case "container":
		switch e.Action {
		case "create", "start", "stop", "destroy":
			return Info, "container_lifecycle"
		case "health_status":
			switch e.Attributes["health_status"] {
			case "running":
				return Info, "container_health_running"
			case "healthy":
				return Info, "container_healthy"
			case "unhealthy":
				return Warning, "container_unhealthy"
			}
		case "restart":
			return Warning, "container_restarted"
		case "die":
			if e.ExitCode == nil {
				return Warning, "container_exit_code_unknown"
			}
			if *e.ExitCode == 0 {
				return Info, "container_exited"
			}
			return Error, "container_exit_non_zero"
		case "oom":
			return Error, "container_oom"
		case "kill":
			switch strings.ToUpper(e.Attributes["signal"]) {
			case "15", "TERM", "SIGTERM":
				return Info, "container_terminated"
			case "9", "KILL", "SIGKILL":
				return Warning, "container_force_killed"
			case "":
				return Info, "unclassified_event"
			default:
				return Info, "container_signal_sent"
			}
		}
	case "service":
		switch e.Action {
		case "create":
			return Info, "service_created"
		case "remove":
			return Info, "service_removed"
		case "update":
			if state, ok := serviceUpdateStates[e.Attributes["update_state_new"]]; ok {
				return state.severity, state.reason
			}
			return Info, "service_updated"
		}
	case "node":
		switch e.Action {
		case "disconnected":
			return Error, "node_disconnected"
		case "connected":
			return Info, "node_connected"
		case "removed":
			return Info, "node_removed"
		}
	case "network":
		switch e.Action {
		case "create", "destroy", "connect", "disconnect":
			return Info, "network_event"
		}
	case "volume":
		switch e.Action {
		case "create", "destroy", "mount", "unmount":
			return Info, "volume_event"
		}
	case "image":
		switch e.Action {
		case "pull":
			return Info, "image_pulled"
		case "delete", "remove":
			return Info, "image_deleted"
		case "untag":
			return Info, "image_untagged"
		case "tag":
			return Info, "image_tagged"
		case "prune":
			return Info, "image_pruned"
		}
	case "daemon":
		if e.Action == "reload" {
			return Info, "daemon_reloaded"
		}
	case "collector":
		switch e.Action {
		case "gap_detected":
			return Error, "event_history_gap"
		case "spool_overflow":
			return Critical, "event_spool_overflow"
		}
	}
	return Info, "unclassified_event"
}
