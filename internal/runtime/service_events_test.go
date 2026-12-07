package runtime

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestConcurrentServiceEventDelivery(t *testing.T) {
	conn := startTestServer(t, "all")
	write := pb.NewJournalWriteServiceClient(conn)
	read := pb.NewJournalReadServiceClient(conn)
	ctx := t.Context()
	a, b := request(1), request(1)
	a.Producer.NodeId, b.Producer.NodeId = "manager-a", "manager-b"

	// Manager B has already journaled a service creation at sequence 1.
	create := b.Events[0]
	create.ObjectType, create.Scope, create.Action = "service", "swarm", "create"
	create.ActorId, create.ServiceName = "service-id", "app_web"
	ack, err := write.AppendEvents(ctx, b)
	require.NoError(t, err)
	require.EqualValues(t, 1, ack.Ingested)

	update := proto.CloneOf(create)
	update.Action = "update"
	update.OccurredAt = timestamppb.Now()
	update.Attributes = map[string]string{"image_new": "web:2", "replicas_new": "2", "update_state_new": "paused"}
	update.SourceEventId = proto.String(strings.Repeat("ab", 32))
	a.Events = []*pb.IncomingEvent{update}
	b.Events = []*pb.IncomingEvent{proto.CloneOf(update)}
	b.Events[0].Sequence = 2

	type delivery struct {
		request *pb.AppendEventsRequest
		ack     *pb.AppendEventsResponse
		err     error
	}
	start := make(chan struct{})
	done := make(chan delivery, 2)
	for _, batch := range []*pb.AppendEventsRequest{a, b} {
		go func() {
			<-start
			response, appendErr := write.AppendEvents(ctx, batch)
			done <- delivery{batch, response, appendErr}
		}()
	}
	close(start)
	var ingested, duplicates uint32
	var winner *pb.AppendEventsRequest
	for range 2 {
		d := <-done
		require.NoError(t, d.err)
		want := d.request.Events[0].Sequence
		assert.Equal(t, want, d.ack.AcknowledgedSequence)
		ingested += d.ack.Ingested
		duplicates += d.ack.Deduplicated
		if d.ack.Ingested == 1 {
			winner = d.request
		}
		state, getErr := read.GetProducer(ctx, &pb.GetProducerRequest{Id: d.request.Producer.Id})
		require.NoError(t, getErr)
		assert.Equal(t, want, state.Producer.LastSequence)
		assert.True(t, proto.Equal(update.OccurredAt, state.Producer.LastOccurredAt))
	}
	require.EqualValues(t, 1, ingested)
	require.EqualValues(t, 1, duplicates)

	remove := proto.CloneOf(create)
	remove.Action, remove.Sequence = "remove", 3
	ack, err = write.AppendEvents(ctx, &pb.AppendEventsRequest{Producer: b.Producer, Events: []*pb.IncomingEvent{remove}})
	require.NoError(t, err)
	assert.EqualValues(t, 3, ack.AcknowledgedSequence)

	for _, tc := range []struct {
		action, reason string
		severity       pb.Severity
	}{
		{"create", "service_created", pb.Severity_SEVERITY_INFO},
		{"update", "service_update_paused", pb.Severity_SEVERITY_ERROR},
		{"remove", "service_removed", pb.Severity_SEVERITY_INFO},
	} {
		page, searchErr := read.SearchEvents(ctx, &pb.SearchEventsRequest{
			From: create.OccurredAt, ObjectTypes: []string{"service"}, Actions: []string{tc.action}, ServiceNames: []string{"app_web"},
		})
		require.NoError(t, searchErr)
		require.Len(t, page.Events, 1)
		row := page.Events[0]
		assert.Equal(t, tc.severity, row.Severity)
		assert.Equal(t, tc.reason, row.SeverityReason)
		full, getErr := read.GetEvent(ctx, &pb.GetEventRequest{Id: row.Id})
		require.NoError(t, getErr)
		assert.True(t, proto.Equal(row, full.Event))
		if tc.action == "update" {
			assert.Equal(t, winner.Producer.Id, row.ProducerId)
			assert.Equal(t, winner.Producer.NodeId, row.NodeId)
			assert.True(t, proto.Equal(winner.Events[0], row.Event))
		} else {
			assert.Nil(t, row.Event.SourceEventId)
		}
	}
}
