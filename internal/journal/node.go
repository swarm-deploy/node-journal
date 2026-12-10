package journal

func validateNode(event IncomingEvent) error {
	if event.Scope != "swarm" {
		return &Invalid{"node events require swarm scope"}
	}
	if event.Action != "disconnected" {
		return &Invalid{"unsupported node action"}
	}
	if event.ActorID == "" {
		return &Invalid{"node events require actor_id"}
	}
	if event.SourceEventID == "" {
		return &Invalid{"node events require source_event_id"}
	}
	if len(event.Attributes) != 1 {
		return &Invalid{"node disconnected events require one status attribute"}
	}
	switch event.Attributes["status"] {
	case "unknown", "down", "disconnected", "missing":
		return nil
	default:
		return &Invalid{"invalid node status"}
	}
}
