package runtime

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestNodeEventsDeliveryAndTargetNodeSearch(t *testing.T) {
	conn := startTestServer(t, "all")
	write, read := pb.NewJournalWriteServiceClient(conn), pb.NewJournalReadServiceClient(conn)
	ctx := t.Context()
	a, b := request(0), request(0)
	a.Producer.NodeId, b.Producer.NodeId = "manager-a", "manager-b"
	at := time.Now().Add(-time.Minute).UTC()
	cases := []struct {
		action, previous, current, reason string
		severity                          pb.Severity
	}{
		{"disconnected", "ready", "down", "node_disconnected", pb.Severity_SEVERITY_ERROR},
		{"connected", "down", "ready", "node_connected", pb.Severity_SEVERITY_INFO},
		{"removed", "", "", "node_removed", pb.Severity_SEVERITY_INFO},
	}
	for i, tc := range cases {
		event := &pb.IncomingEvent{
			Sequence: uint64(i + 1), OccurredAt: timestamppb.New(at.Add(time.Duration(i) * time.Second)),
			Source: "docker_events", Scope: "swarm", ObjectType: "node", Action: tc.action,
			ActorId: "worker", ActorName: "worker-host", SourceEventId: proto.String(fmt.Sprintf("%064x", i+1)),
		}
		if tc.previous != "" {
			event.Attributes = map[string]string{"previous_status": tc.previous, "status": tc.current}
		}
		a.Events = append(a.Events, event)
		b.Events = append(b.Events, proto.CloneOf(event))
	}
	ack, err := write.AppendEvents(ctx, a)
	require.NoError(t, err)
	assert.EqualValues(t, 3, ack.Ingested)
	for _, retry := range []*pb.AppendEventsRequest{b, a} {
		ack, err = write.AppendEvents(ctx, retry)
		require.NoError(t, err)
		assert.EqualValues(t, 0, ack.Ingested)
		assert.EqualValues(t, 3, ack.Deduplicated)
		assert.EqualValues(t, 3, ack.AcknowledgedSequence)
	}
	for _, node := range []string{"worker", "manager-a", "manager-b"} {
		page, searchErr := read.SearchEvents(ctx, &pb.SearchEventsRequest{
			From: timestamppb.New(at), NodeIds: []string{node}, SortOrder: pb.SortOrder_SORT_ORDER_ASC,
		})
		require.NoError(t, searchErr)
		if node != "worker" {
			assert.Empty(t, page.Events)
			continue
		}
		require.Len(t, page.Events, 3)
		for i, row := range page.Events {
			assert.Equal(t, "worker", row.NodeId)
			assert.Equal(t, a.Producer.Id, row.ProducerId)
			assert.Equal(t, cases[i].reason, row.SeverityReason)
			assert.Equal(t, cases[i].severity, row.Severity)
			assert.True(t, proto.Equal(a.Events[i], row.Event))
			full, getErr := read.GetEvent(ctx, &pb.GetEventRequest{Id: row.Id})
			require.NoError(t, getErr)
			assert.True(t, proto.Equal(row, full.Event))
		}
	}
	for _, producer := range []*pb.ProducerMetadata{a.Producer, b.Producer} {
		state, getErr := read.GetProducer(ctx, &pb.GetProducerRequest{Id: producer.Id})
		require.NoError(t, getErr)
		assert.Equal(t, producer.NodeId, state.Producer.Metadata.NodeId)
		assert.EqualValues(t, 3, state.Producer.LastSequence)
	}
	// Other event types keep their existing producer-node attribution.
	local := request(1)
	local.Producer = a.Producer
	local.Events[0].Sequence = 4
	_, err = write.AppendEvents(ctx, local)
	require.NoError(t, err)
	page, err := read.SearchEvents(ctx, &pb.SearchEventsRequest{From: timestamppb.New(at), NodeIds: []string{"manager-a"}})
	require.NoError(t, err)
	require.Len(t, page.Events, 1)
	assert.Equal(t, "container", page.Events[0].Event.ObjectType)
}

func TestInvalidNodeTransitionRejectsWholeBatch(t *testing.T) {
	conn := startTestServer(t, "all")
	write, read := pb.NewJournalWriteServiceClient(conn), pb.NewJournalReadServiceClient(conn)
	batch := request(2)
	batch.Events[1] = &pb.IncomingEvent{
		Sequence: 2, OccurredAt: batch.Events[0].OccurredAt, Source: "docker_events", Scope: "swarm",
		ObjectType: "node", Action: "connected", ActorId: "worker", SourceEventId: proto.String(fmt.Sprintf("%064x", 1)),
		Attributes: map[string]string{"previous_status": "ready", "status": "down"},
	}
	_, err := write.AppendEvents(t.Context(), batch)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	page, err := read.SearchEvents(t.Context(), &pb.SearchEventsRequest{From: batch.Events[0].OccurredAt})
	require.NoError(t, err)
	assert.Empty(t, page.Events)
	batch.Events[1].Attributes = map[string]string{"previous_status": "down", "status": "ready"}
	ack, err := write.AppendEvents(t.Context(), batch)
	require.NoError(t, err)
	assert.EqualValues(t, 2, ack.Ingested)
	assert.EqualValues(t, 2, ack.AcknowledgedSequence)
}
