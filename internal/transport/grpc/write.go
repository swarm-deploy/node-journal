// Package grpc exposes versioned journal services over gRPC.
package grpc

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/swarm-deploy/node-journal/internal/ingest"
	"github.com/swarm-deploy/node-journal/internal/journal"
	"github.com/swarm-deploy/node-journal/internal/observability"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// WriteServer translates wire input; Writer owns validation and coordination.
type WriteServer struct {
	// UnimplementedJournalWriteServiceServer provides forward-compatible defaults.
	pb.UnimplementedJournalWriteServiceServer
	writer *ingest.Writer
}

func NewWriteServer(w *ingest.Writer) *WriteServer { return &WriteServer{writer: w} }
func metadata(p *pb.ProducerMetadata) journal.ProducerMetadata {
	return journal.ProducerMetadata{ID: p.GetId(), NodeID: p.GetNodeId(), NodeName: p.GetNodeName(), EngineID: p.GetEngineId(), AgentVersion: p.GetAgentVersion()}
}
func (s *WriteServer) AppendEvents(ctx context.Context, r *pb.AppendEventsRequest) (*pb.AppendEventsResponse, error) {
	events := make([]journal.IncomingEvent, len(r.GetEvents()))
	for i, e := range r.GetEvents() {
		if e == nil || e.OccurredAt == nil || e.OccurredAt.CheckValid() != nil {
			return nil, &journal.Invalid{Reason: "valid occurred_at is required"}
		}
		events[i] = journal.IncomingEvent{
			Sequence:      e.Sequence,
			OccurredAt:    e.OccurredAt.AsTime(),
			Source:        e.Source,
			SourceEventID: e.GetSourceEventId(),
			Scope:         e.Scope,
			ObjectType:    e.ObjectType,
			Action:        e.Action,
			ActorID:       e.ActorId,
			ActorName:     e.ActorName,
			StackName:     e.StackName,
			ServiceName:   e.ServiceName,
			TaskID:        e.TaskId,
			TaskName:      e.TaskName,
			ContainerID:   e.ContainerId,
			Image:         e.Image,
			ExitCode:      e.ExitCode,
			Attributes:    e.Attributes,
		}
	}
	result, err := s.writer.Append(ctx, metadata(r.GetProducer()), events, proto.Size(r))
	if err != nil {
		return nil, err
	}
	return &pb.AppendEventsResponse{AcknowledgedSequence: result.Acknowledged, Ingested: uint32(result.Ingested), Deduplicated: uint32(result.Deduplicated)}, nil
}
func (s *WriteServer) Heartbeat(ctx context.Context, r *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	p, err := s.writer.Heartbeat(ctx, metadata(r.GetProducer()))
	if err != nil {
		return nil, err
	}
	return &pb.HeartbeatResponse{AcknowledgedSequence: p.LastSequence, ServerTime: timestamppb.New(time.Now().UTC())}, nil
}

// Interceptor maps application errors without exposing database errors or input data.
func Interceptor(log *slog.Logger, m *observability.Metrics, maxBytes int) ggrpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *ggrpc.UnaryServerInfo, handler ggrpc.UnaryHandler) (any, error) {
		var response any
		var err error
		if message, ok := req.(proto.Message); ok && proto.Size(message) > maxBytes {
			err = status.Error(codes.ResourceExhausted, "request exceeds max_request_bytes")
		} else {
			response, err = handler(ctx, req)
		}
		if err == nil {
			return response, nil
		}
		if r, ok := req.(*pb.AppendEventsRequest); ok {
			m.Rejected.Add(float64(len(r.Events)))
		}
		var invalid *journal.Invalid
		var gap *journal.SequenceGap
		switch {
		case errors.As(err, &invalid):
			return nil, status.Error(codes.InvalidArgument, invalid.Reason)
		case errors.As(err, &gap):
			s := status.New(codes.FailedPrecondition, gap.Error())
			d, e := s.WithDetails(&pb.SequenceFailure{ExpectedSequence: gap.Expected, AcknowledgedSequence: gap.Acknowledged})
			if e == nil {
				s = d
			}
			return nil, s.Err()
		case errors.Is(err, journal.ErrNotFound):
			return nil, status.Error(codes.NotFound, "not found")
		case errors.Is(err, journal.ErrQueueFull):
			return nil, status.Error(codes.ResourceExhausted, "write queue full; retry with backoff")
		case errors.Is(err, journal.ErrClosed):
			return nil, status.Error(codes.Unavailable, "writer is shutting down")
		case errors.Is(err, context.Canceled):
			return nil, status.Error(codes.Canceled, "request canceled")
		case errors.Is(err, context.DeadlineExceeded):
			return nil, status.Error(codes.DeadlineExceeded, "request deadline exceeded")
		}
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		log.ErrorContext(ctx, "journal request failed", "method", info.FullMethod, "error", err)
		return nil, status.Error(codes.Internal, "journal operation failed")
	}
}
