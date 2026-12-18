package journal

import "strings"

func procfsReason(e IncomingEvent) string {
	switch {
	case e.ObjectType == "node" && e.Action == "rebooted":
		return "node_rebooted"
	case e.ObjectType == "daemon" && e.Action == "restarted":
		return "daemon_restarted"
	default:
		return ""
	}
}

func validateProcfs(p ProducerMetadata, e IncomingEvent) error {
	if e.Scope != "local" || e.SourceEventID == "" {
		return &Invalid{"procfs events require local scope and source_event_id"}
	}
	var actorID string
	switch procfsReason(e) {
	case "node_rebooted":
		actorID = p.NodeID
	case "daemon_restarted":
		actorID = p.EngineID
	default:
		return &Invalid{"unsupported procfs event"}
	}
	if strings.TrimSpace(actorID) == "" || e.ActorID != actorID {
		return &Invalid{"procfs actor_id must match the local producer identity"}
	}
	if len(e.Attributes) != 0 || e.ExitCode != nil || e.ActorName != "" ||
		e.StackName != "" || e.ServiceName != "" || e.TaskID != "" ||
		e.TaskName != "" || e.ContainerID != "" || e.Image != "" {
		return &Invalid{"procfs events must not contain attributes or enrichment"}
	}
	return nil
}
