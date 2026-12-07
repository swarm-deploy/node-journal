package grpc

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/swarm-deploy/node-journal/internal/journal"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ReadServer owns query validation and opaque cursor pagination.
type ReadServer struct {
	// UnimplementedJournalReadServiceServer provides forward-compatible defaults.
	pb.UnimplementedJournalReadServiceServer
	repo       journal.ReadRepository
	staleAfter time.Duration
}

func NewReadServer(repo journal.ReadRepository, staleAfter time.Duration) *ReadServer {
	return &ReadServer{repo: repo, staleAfter: staleAfter}
}

type pageCursor struct {
	// Version identifies the token format.
	Version int `json:"v"`
	// Kind separates producer and event tokens.
	Kind string `json:"k"`
	// Fingerprint binds the original filters and ordering.
	Fingerprint string `json:"f"`
	// At is the event cursor timestamp.
	At time.Time `json:"a"`
	// Bound fixes the search upper bound or producer status evaluation time.
	Bound time.Time `json:"b"`
	// ID is the exclusive row position.
	ID string `json:"i"`
}

func fingerprint(m proto.Message) string {
	b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func encodeCursor(c pageCursor) string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}
func decodeCursor(token, kind, hash string) (pageCursor, error) {
	c := pageCursor{}
	if len(token) > 2048 {
		return c, &journal.Invalid{Reason: "invalid page token"}
	}
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return c, &journal.Invalid{Reason: "invalid page token"}
	}
	if json.Unmarshal(b, &c) != nil || c.Version != 1 || c.Kind != kind || c.Fingerprint != hash || !journal.ValidTime(c.Bound) || !validID(c.ID) || (kind == "events" && !journal.ValidTime(c.At)) {
		return c, &journal.Invalid{Reason: "page token does not match query"}
	}
	return c, nil
}
func validID(s string) bool {
	u, e := uuid.Parse(s)
	return e == nil && u.String() == s && u != uuid.Nil
}
func pageLimit(n uint32) (int, error) {
	if n > 1000 {
		return 0, &journal.Invalid{Reason: "limit exceeds 1000"}
	}
	if n == 0 {
		return 100, nil
	}
	return int(n), nil
}
func eventProto(e journal.Event) *pb.Event {
	var sourceID *string
	if e.SourceEventID != "" {
		sourceID = &e.SourceEventID
	}
	return &pb.Event{
		Id:         e.ID,
		ProducerId: e.ProducerID,
		NodeId:     e.NodeID,
		ReceivedAt: timestamppb.New(e.ReceivedAt),
		Event: &pb.IncomingEvent{
			Sequence:      e.Sequence,
			OccurredAt:    timestamppb.New(e.OccurredAt),
			Source:        e.Source,
			SourceEventId: sourceID,
			Scope:         e.Scope,
			ObjectType:    e.ObjectType,
			Action:        e.Action,
			ActorId:       e.ActorID,
			ActorName:     e.ActorName,
			StackName:     e.StackName,
			ServiceName:   e.ServiceName,
			TaskId:        e.TaskID,
			TaskName:      e.TaskName,
			ContainerId:   e.ContainerID,
			Image:         e.Image,
			ExitCode:      e.ExitCode,
			Attributes:    e.Attributes,
		},
		Severity:       pb.Severity(e.Severity),
		SeverityReason: e.SeverityReason,
		Classifier:     e.Classifier,
	}
}
func producerProto(p journal.Producer, now time.Time, after time.Duration) *pb.Producer {
	state := pb.ProducerState_PRODUCER_STATE_ACTIVE
	if p.Stale(now, after) {
		state = pb.ProducerState_PRODUCER_STATE_STALE
	}
	out := &pb.Producer{
		Metadata:     &pb.ProducerMetadata{Id: p.ID, NodeId: p.NodeID, NodeName: p.NodeName, EngineId: p.EngineID, AgentVersion: p.AgentVersion},
		CreatedAt:    timestamppb.New(p.CreatedAt),
		LastSeenAt:   timestamppb.New(p.LastSeenAt),
		LastSequence: p.LastSequence,
		State:        state,
	}
	if p.LastOccurredAt != nil {
		out.LastOccurredAt = timestamppb.New(*p.LastOccurredAt)
	}
	return out
}
func (s *ReadServer) GetEvent(ctx context.Context, r *pb.GetEventRequest) (*pb.GetEventResponse, error) {
	if !validID(r.GetId()) {
		return nil, &journal.Invalid{Reason: "id must be a canonical UUID"}
	}
	e, err := s.repo.GetEvent(ctx, r.Id)
	if err != nil {
		return nil, err
	}
	return &pb.GetEventResponse{Event: eventProto(e)}, nil
}
func (s *ReadServer) GetProducer(ctx context.Context, r *pb.GetProducerRequest) (*pb.GetProducerResponse, error) {
	if !validID(r.GetId()) {
		return nil, &journal.Invalid{Reason: "id must be a canonical UUID"}
	}
	p, err := s.repo.GetProducer(ctx, r.Id)
	if err != nil {
		return nil, err
	}
	return &pb.GetProducerResponse{Producer: producerProto(p, time.Now(), s.staleAfter)}, nil
}
func (s *ReadServer) SearchEvents(ctx context.Context, r *pb.SearchEventsRequest) (*pb.SearchEventsResponse, error) {
	if r.GetFrom() == nil || r.From.CheckValid() != nil || !journal.ValidTime(r.From.AsTime()) {
		return nil, &journal.Invalid{Reason: "valid from is required in [1678,2262)"}
	}
	limit, err := pageLimit(r.Limit)
	if err != nil {
		return nil, err
	}
	switch r.MinimumSeverity {
	case 0, 10, 20, 30, 40:
	default:
		return nil, &journal.Invalid{Reason: "invalid minimum_severity"}
	}
	if r.SortOrder < 0 || r.SortOrder > 2 {
		return nil, &journal.Invalid{Reason: "invalid sort_order"}
	}
	total := 0
	for _, values := range [][]string{r.NodeIds, r.StackNames, r.ServiceNames, r.TaskIds, r.ContainerIds, r.Sources, r.ObjectTypes, r.Actions} {
		total += len(values)
		for _, v := range values {
			if v == "" || len(v) > 4096 || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
				return nil, &journal.Invalid{Reason: "invalid filter value"}
			}
		}
	}
	if total > 500 {
		return nil, &journal.Invalid{Reason: "at most 500 filter values are allowed"}
	}
	clone := proto.Clone(r).(*pb.SearchEventsRequest)
	clone.PageToken = ""
	clone.Limit = 0
	hash := fingerprint(clone)
	to := time.Now().UTC()
	if r.To != nil {
		if r.To.CheckValid() != nil || !journal.ValidTime(r.To.AsTime()) {
			return nil, &journal.Invalid{Reason: "invalid to"}
		}
		to = r.To.AsTime()
	}
	f := journal.Search{
		From:            r.From.AsTime(),
		To:              to,
		NodeIDs:         r.NodeIds,
		StackNames:      r.StackNames,
		ServiceNames:    r.ServiceNames,
		TaskIDs:         r.TaskIds,
		ContainerIDs:    r.ContainerIds,
		Sources:         r.Sources,
		ObjectTypes:     r.ObjectTypes,
		Actions:         r.Actions,
		MinimumSeverity: int(r.MinimumSeverity),
		Ascending:       r.SortOrder == pb.SortOrder_SORT_ORDER_ASC,
		Limit:           limit + 1,
	}
	if r.PageToken != "" {
		c, e := decodeCursor(r.PageToken, "events", hash)
		if e != nil {
			return nil, e
		}
		f.To = c.Bound
		f.After = &journal.EventCursor{At: c.At, ID: c.ID}
	}
	if f.From.After(f.To) {
		return nil, &journal.Invalid{Reason: "from must not be after to"}
	}
	events, err := s.repo.Search(ctx, f)
	if err != nil {
		return nil, err
	}
	out := &pb.SearchEventsResponse{}
	size := 0
	for i, e := range events {
		event := eventProto(e)
		n := proto.Size(event)
		if i >= limit || (size+n > 3<<20 && len(out.Events) > 0) {
			last := out.Events[len(out.Events)-1]
			out.NextPageToken = encodeCursor(pageCursor{Version: 1, Kind: "events", Fingerprint: hash, At: last.Event.OccurredAt.AsTime(), Bound: f.To, ID: last.Id})
			break
		}
		size += n
		out.Events = append(out.Events, event)
	}
	return out, nil
}
func (s *ReadServer) ListProducers(ctx context.Context, r *pb.ListProducersRequest) (*pb.ListProducersResponse, error) {
	limit, err := pageLimit(r.GetLimit())
	if err != nil {
		return nil, err
	}
	if len(r.NodeId) > 4096 || !utf8.ValidString(r.NodeId) || strings.ContainsRune(r.NodeId, 0) {
		return nil, &journal.Invalid{Reason: "invalid node_id"}
	}
	state := ""
	switch r.State {
	case 0:
	case 1:
		state = "active"
	case 2:
		state = "stale"
	default:
		return nil, &journal.Invalid{Reason: "invalid producer state"}
	}
	clone := proto.Clone(r).(*pb.ListProducersRequest)
	clone.PageToken = ""
	clone.Limit = 0
	hash := fingerprint(clone)
	now := time.Now().UTC()
	after := ""
	if r.PageToken != "" {
		c, e := decodeCursor(r.PageToken, "producers", hash)
		if e != nil {
			return nil, e
		}
		now = c.Bound
		after = c.ID
	}
	producers, err := s.repo.ListProducers(ctx, journal.ProducerFilter{NodeID: r.NodeId, State: state, StaleBefore: now.Add(-s.staleAfter), AfterID: after, Limit: limit + 1})
	if err != nil {
		return nil, err
	}
	out := &pb.ListProducersResponse{}
	size := 0
	for i, p := range producers {
		item := producerProto(p, now, s.staleAfter)
		n := proto.Size(item)
		if i >= limit || (size+n > 3<<20 && len(out.Producers) > 0) {
			out.NextPageToken = encodeCursor(pageCursor{Version: 1, Kind: "producers", Fingerprint: hash, Bound: now, ID: out.Producers[len(out.Producers)-1].Metadata.Id})
			break
		}
		size += n
		out.Producers = append(out.Producers, item)
	}
	return out, nil
}
