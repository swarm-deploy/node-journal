package journal

import (
	"math"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

var sourceIDFormat = regexp.MustCompile(`^[0-9a-f]{64}$`)

// ValidateProducer checks bounded, normalized metadata.
func ValidateProducer(p ProducerMetadata) error {
	id, err := uuid.Parse(p.ID)
	if err != nil || id.String() != p.ID || id == uuid.Nil {
		return &Invalid{"producer id must be a nonzero canonical UUID"}
	}
	if strings.TrimSpace(p.NodeID) == "" {
		return &Invalid{"node_id is required"}
	}
	for _, s := range []string{p.NodeID, p.NodeName, p.EngineID, p.AgentVersion} {
		if !validString(s) {
			return &Invalid{"producer metadata must be UTF-8 and at most 4096 bytes per field"}
		}
	}
	return nil
}

// ValidTime is the lossless nanosecond timestamp range supported by this version.
func ValidTime(t time.Time) bool {
	return !t.Before(time.Date(1678, 1, 1, 0, 0, 0, 0, time.UTC)) && t.Before(time.Date(2262, 1, 1, 0, 0, 0, 0, time.UTC))
}
func validString(s string) bool {
	return len(s) <= 4096 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

// ValidateBatch bounds memory use and rejects malformed normalized events.
func ValidateBatch(p ProducerMetadata, events []IncomingEvent, maxCount, maxBytes, wireBytes int) error {
	if err := ValidateProducer(p); err != nil {
		return err
	}
	if len(events) == 0 || len(events) > maxCount {
		return &Invalid{"batch must contain 1..max_batch_events events"}
	}
	size := len(p.ID) + len(p.NodeID) + len(p.NodeName) + len(p.EngineID) + len(p.AgentVersion)
	for i, e := range events {
		before := size
		if e.Sequence == 0 || e.Sequence >= math.MaxInt64 {
			return &Invalid{"sequence must be in 1..9223372036854775806"}
		}
		if i > 0 && e.Sequence <= events[i-1].Sequence {
			return &Invalid{"batch sequences must be strictly increasing"}
		}
		if !ValidTime(e.OccurredAt) {
			return &Invalid{"occurred_at must be in [1678,2262)"}
		}
		if err := validateSource(p, e); err != nil {
			return err
		}
		size += len(e.SourceEventID)
		if len(e.Attributes) > 128 {
			return &Invalid{"at most 128 attributes are allowed"}
		}
		if strings.TrimSpace(e.Action) == "" || strings.TrimSpace(e.Scope) == "" {
			return &Invalid{"action and scope are required"}
		}
		for _, s := range []string{
			e.Source,
			e.Scope,
			e.ObjectType,
			e.Action,
			e.ActorID,
			e.ActorName,
			e.StackName,
			e.ServiceName,
			e.TaskID,
			e.TaskName,
			e.ContainerID,
			e.Image,
		} {
			if !validString(s) {
				return &Invalid{"event fields must be UTF-8 and at most 4096 bytes"}
			}
			size += len(s)
		}
		for k, v := range e.Attributes {
			if k == "" || !validString(k) || !validString(v) {
				return &Invalid{"invalid attribute"}
			}
			size += len(k) + len(v)
		}
		if size-before > 64<<10 {
			return &Invalid{"normalized event metadata exceeds 64 KiB"}
		}
	}
	if size > maxBytes || wireBytes > maxBytes {
		return &Invalid{"request exceeds max_request_bytes"}
	}
	return nil
}

func validateSource(p ProducerMetadata, e IncomingEvent) error {
	if e.SourceEventID != "" && !sourceIDFormat.MatchString(e.SourceEventID) {
		return &Invalid{"source_event_id must be 64 lowercase hex digits"}
	}
	switch e.Source {
	case "procfs":
		return validateProcfs(p, e)
	case "docker_events":
		switch e.ObjectType {
		case "service":
			return validateService(e)
		case "node":
			return validateNode(e)
		case "daemon":
			if e.Action == "restarted" {
				return &Invalid{"daemon restarted events require procfs source"}
			}
		case "container", "network", "volume", "image", "collector":
		default:
			return &Invalid{"unsupported object_type"}
		}
		return nil
	default:
		return &Invalid{"unsupported source"}
	}
}
