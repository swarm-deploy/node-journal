package journal

import "strconv"

var serviceUpdateStates = map[string]struct {
	severity int
	reason   string
}{
	"updating":           {Info, "service_update_started"},
	"completed":          {Info, "service_update_completed"},
	"paused":             {Error, "service_update_paused"},
	"rollback_started":   {Warning, "service_rollback_started"},
	"rollback_completed": {Warning, "service_rollback_completed"},
	"rollback_paused":    {Error, "service_rollback_paused"},
}

func validateService(e IncomingEvent) error {
	if e.Scope != "swarm" {
		return &Invalid{"service events require swarm scope"}
	}
	switch e.Action {
	case "create", "remove":
		if len(e.Attributes) > 0 {
			return &Invalid{"only service updates accept change attributes"}
		}
	case "update":
		for key, value := range e.Attributes {
			switch key {
			case "image_old", "image_new":
				// Subject to the common UTF-8 and size limits.
			case "replicas_old", "replicas_new":
				if _, err := strconv.ParseUint(value, 10, 64); err != nil {
					return &Invalid{"invalid service replica count"}
				}
			case "update_state_old", "update_state_new":
				if _, ok := serviceUpdateStates[value]; !ok {
					return &Invalid{"invalid service update state"}
				}
			default:
				return &Invalid{"unsupported service update attribute"}
			}
		}
	default:
		return &Invalid{"unsupported service action"}
	}
	return nil
}
