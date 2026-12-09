package runtime

import (
	"context"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/swarm-deploy/node-journal/internal/config"
	"github.com/swarm-deploy/node-journal/internal/ingest"
	"github.com/swarm-deploy/node-journal/internal/metrics"
	"github.com/swarm-deploy/node-journal/internal/observability"
	"github.com/swarm-deploy/node-journal/internal/storage/sqlite"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func startTestServer(t *testing.T, mode string) *grpc.ClientConn {
	t.Helper()
	conn, _ := startResourceTestServer(t, mode, true)
	return conn
}

func startResourceTestServer(t *testing.T, mode string, enabled bool) (*grpc.ClientConn, *metrics.Service) {
	t.Helper()
	c := config.Defaults()
	c.Mode = mode
	c.ResourceMetrics.Enabled = enabled
	db, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "db.sqlite"), c.Database.MaxSize.Value, true)
	require.NoError(t, err)
	m := observability.NewMetrics(mode != "read")
	var w *ingest.Writer
	if mode != "read" {
		w = ingest.NewWriter(db, c.Ingest, m)
	}
	store, err := sqlite.OpenMetrics(t.Context(), filepath.Join(t.TempDir(), "metrics.db"), true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	resources, err := metrics.NewService(t.Context(), store, c.ResourceMetrics.WarmRetention.Value, mode != "read")
	require.NoError(t, err)
	server, _ := NewGRPCServer(c, db, w, resources, m, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	listener := bufconn.Listen(4 << 20)
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///journal", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, conn.Close())
		server.Stop()
		require.NoError(t, <-serveErr)
		require.NoError(t, listener.Close())
		if w != nil {
			require.NoError(t, w.Close(context.Background()))
		}
		require.NoError(t, db.Close())
	})
	return conn, resources
}
func TestRuntimeModesAndHealth(t *testing.T) {
	for _, mode := range []string{"all", "read", "write"} {
		t.Run(mode, func(t *testing.T) {
			conn := startTestServer(t, mode)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			h, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
			require.NoError(t, err)
			assert.Equal(t, healthpb.HealthCheckResponse_SERVING, h.Status)
			_, err = pb.NewJournalWriteServiceClient(conn).Heartbeat(ctx, &pb.HeartbeatRequest{Producer: &pb.ProducerMetadata{Id: uuid.NewString(), NodeId: "node"}})
			if mode == "read" {
				assert.Equal(t, codes.Unimplemented, status.Code(err))
			} else {
				require.NoError(t, err)
			}
			_, err = pb.NewJournalReadServiceClient(conn).ListProducers(ctx, &pb.ListProducersRequest{})
			if mode == "write" {
				assert.Equal(t, codes.Unimplemented, status.Code(err))
			} else {
				require.NoError(t, err)
			}
		})
	}
}
func request(count int) *pb.AppendEventsRequest {
	r := &pb.AppendEventsRequest{Producer: &pb.ProducerMetadata{Id: uuid.NewString(), NodeId: "node", NodeName: "host", EngineId: "engine", AgentVersion: "v1"}}
	now := timestamppb.Now()
	for i := range count {
		r.Events = append(r.Events, &pb.IncomingEvent{
			Sequence:    uint64(i + 1),
			OccurredAt:  now,
			Source:      "docker_events",
			Scope:       "local",
			ObjectType:  "container",
			Action:      "start",
			StackName:   "app",
			ServiceName: "web",
		})
	}
	return r
}
func TestGRPCDeliveryReadAndErrors(t *testing.T) {
	conn := startTestServer(t, "all")
	write := pb.NewJournalWriteServiceClient(conn)
	read := pb.NewJournalReadServiceClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r := request(3)
	ack, err := write.AppendEvents(ctx, r)
	require.NoError(t, err)
	assert.EqualValues(t, 3, ack.AcknowledgedSequence)
	ack, err = write.AppendEvents(ctx, r)
	require.NoError(t, err)
	assert.EqualValues(t, 3, ack.Deduplicated)
	gap := proto.Clone(r).(*pb.AppendEventsRequest)
	gap.Events = gap.Events[:1]
	gap.Events[0].Sequence = 5
	_, err = write.AppendEvents(ctx, gap)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	details := status.Convert(err).Details()
	require.Len(t, details, 1)
	detail, ok := details[0].(*pb.SequenceFailure)
	require.True(t, ok)
	assert.EqualValues(t, 4, detail.ExpectedSequence)
	assert.EqualValues(t, 3, detail.AcknowledgedSequence)
	p, err := read.GetProducer(ctx, &pb.GetProducerRequest{Id: r.Producer.Id})
	require.NoError(t, err)
	assert.EqualValues(t, 3, p.Producer.LastSequence)
	assert.Equal(t, pb.ProducerState_PRODUCER_STATE_ACTIVE, p.Producer.State)
	query := &pb.SearchEventsRequest{From: timestamppb.New(time.Now().Add(-time.Hour)), StackNames: []string{"app"}, Limit: 1}
	ids := map[string]bool{}
	for {
		page, err := read.SearchEvents(ctx, query)
		require.NoError(t, err)
		require.Len(t, page.Events, 1)
		event := page.Events[0]
		assert.False(t, ids[event.Id])
		ids[event.Id] = true
		assert.Equal(t, "docker-events/v3", event.Classifier)
		full, err := read.GetEvent(ctx, &pb.GetEventRequest{Id: event.Id})
		require.NoError(t, err)
		assert.Equal(t, event.Id, full.Event.Id)
		if page.NextPageToken == "" {
			break
		}
		query.PageToken = page.NextPageToken
	}
	assert.Len(t, ids, 3)
	query.Actions = []string{"die"}
	_, err = read.SearchEvents(ctx, query)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = read.SearchEvents(ctx, &pb.SearchEventsRequest{})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = read.GetEvent(ctx, &pb.GetEventRequest{Id: uuid.NewString()})
	assert.Equal(t, codes.NotFound, status.Code(err))
	_, err = read.GetEvent(ctx, &pb.GetEventRequest{Id: "' OR 1=1"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = write.AppendEvents(ctx, request(501))
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	large := request(1)
	large.Events[0].Attributes = map[string]string{"payload": strings.Repeat("x", 2097152)}
	_, err = write.AppendEvents(ctx, large)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	malformed := request(1)
	malformed.Events[0].OccurredAt = nil
	_, err = write.AppendEvents(ctx, malformed)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	beat, err := write.Heartbeat(ctx, &pb.HeartbeatRequest{Producer: r.Producer})
	require.NoError(t, err)
	assert.EqualValues(t, 3, beat.AcknowledgedSequence)
	require.NoError(t, beat.ServerTime.CheckValid())
}
func TestGRPCProducerPagination(t *testing.T) {
	conn := startTestServer(t, "all")
	write := pb.NewJournalWriteServiceClient(conn)
	read := pb.NewJournalReadServiceClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for range 3 {
		_, err := write.Heartbeat(ctx, &pb.HeartbeatRequest{Producer: request(1).Producer})
		require.NoError(t, err)
	}
	r := &pb.ListProducersRequest{Limit: 1, NodeId: "node", State: pb.ProducerState_PRODUCER_STATE_ACTIVE}
	ids := map[string]bool{}
	for {
		page, err := read.ListProducers(ctx, r)
		require.NoError(t, err)
		require.Len(t, page.Producers, 1)
		id := page.Producers[0].Metadata.Id
		assert.False(t, ids[id])
		ids[id] = true
		if page.NextPageToken == "" {
			break
		}
		r.PageToken = page.NextPageToken
	}
	assert.Len(t, ids, 3)
	r.State = pb.ProducerState_PRODUCER_STATE_STALE
	_, err := read.ListProducers(ctx, r)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
