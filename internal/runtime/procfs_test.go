package runtime

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestProcfsDeliveryAndWorkerSearch(t *testing.T) {
	conn := startTestServer(t, "all")
	write, read := pb.NewJournalWriteServiceClient(conn), pb.NewJournalReadServiceClient(conn)
	ctx := t.Context()
	at := time.Now().Add(-time.Minute).UTC()
	batch := &pb.AppendEventsRequest{
		Producer: &pb.ProducerMetadata{Id: uuid.NewString(), NodeId: "worker", EngineId: "worker-engine"},
		Events: []*pb.IncomingEvent{
			{Sequence: 1, OccurredAt: timestamppb.New(at), Source: "procfs", Scope: "local",
				ObjectType: "daemon", Action: "restarted", ActorId: "worker-engine", SourceEventId: new(strings.Repeat("a", 64))},
			{Sequence: 2, OccurredAt: timestamppb.New(at.Add(time.Second)), Source: "procfs", Scope: "local",
				ObjectType: "node", Action: "rebooted", ActorId: "worker", SourceEventId: new(strings.Repeat("b", 64))},
		},
	}
	ack, err := write.AppendEvents(ctx, batch)
	require.NoError(t, err)
	assert.EqualValues(t, 2, ack.Ingested)
	newProducer := proto.CloneOf(batch)
	newProducer.Producer.Id = uuid.NewString()
	for _, retry := range []*pb.AppendEventsRequest{batch, newProducer} {
		ack, err = write.AppendEvents(ctx, retry)
		require.NoError(t, err)
		assert.EqualValues(t, 2, ack.AcknowledgedSequence)
		assert.EqualValues(t, 0, ack.Ingested)
		assert.EqualValues(t, 2, ack.Deduplicated)
	}
	neighbor := proto.CloneOf(batch)
	neighbor.Producer.Id, neighbor.Producer.NodeId = uuid.NewString(), "other-worker"
	neighbor.Events[0].SourceEventId = new(strings.Repeat("c", 64))
	neighbor.Events = neighbor.Events[:1]
	_, err = write.AppendEvents(ctx, neighbor)
	require.NoError(t, err)

	for i, reason := range []string{"daemon_restarted", "node_rebooted"} {
		event := batch.Events[i]
		response, err := read.SearchEvents(ctx, &pb.SearchEventsRequest{
			From: event.OccurredAt, To: event.OccurredAt, NodeIds: []string{"worker"},
			ObjectTypes: []string{event.ObjectType}, Sources: []string{"procfs"},
		})
		require.NoError(t, err)
		require.Len(t, response.Events, 1)
		row := response.Events[0]
		assert.Equal(t, "worker", row.NodeId)
		assert.Equal(t, batch.Producer.Id, row.ProducerId)
		assert.Equal(t, reason, row.SeverityReason)
		assert.Equal(t, pb.Severity_SEVERITY_INFO, row.Severity)
		assert.True(t, proto.Equal(event, row.Event))
		saved, err := read.GetEvent(ctx, &pb.GetEventRequest{Id: row.Id})
		require.NoError(t, err)
		assert.True(t, proto.Equal(row, saved.Event))
	}
}
