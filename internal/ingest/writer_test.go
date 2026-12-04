package ingest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/artarts36/specw"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/swarm-deploy/node-journal/internal/config"
	"github.com/swarm-deploy/node-journal/internal/journal"
	"github.com/swarm-deploy/node-journal/internal/journal/journalmock"
	"github.com/swarm-deploy/node-journal/internal/observability"
	"github.com/swarm-deploy/node-journal/internal/storage/sqlite"
	"go.uber.org/mock/gomock"
)

func incoming(from, to uint64) []journal.IncomingEvent {
	result := []journal.IncomingEvent{}
	for n := from; n <= to; n++ {
		result = append(result, journal.IncomingEvent{Sequence: n, OccurredAt: time.Now().UTC(), Source: "docker_events", Scope: "local", ObjectType: "container", Action: "start"})
	}
	return result
}
func testProducer() journal.ProducerMetadata {
	return journal.ProducerMetadata{ID: uuid.NewString(), NodeID: "node"}
}
func testWriter(t *testing.T) (*Writer, *sqlite.Store) {
	t.Helper()
	db, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "db.sqlite"), 64<<20, true)
	require.NoError(t, err)
	w := NewWriter(db, config.Defaults().Ingest, observability.NewMetrics(true))
	t.Cleanup(func() { require.NoError(t, w.Close(context.Background())); require.NoError(t, db.Close()) })
	return w, db
}
func TestDelivery(t *testing.T) {
	w, db := testWriter(t)
	p := testProducer()
	for _, tc := range []struct {
		name            string
		from, to, ack   uint64
		ingested, dedup int
		gap             bool
	}{
		{"first", 1, 3, 3, 3, 0, false},
		{"duplicate", 1, 3, 3, 0, 3, false},
		{"fully acknowledged prefix", 1, 2, 3, 0, 2, false},
		{"overlap", 2, 5, 5, 2, 2, false},
		{"gap", 7, 8, 5, 0, 0, true},
		{"out of order", 10, 11, 5, 0, 0, true},
		{"fill gap", 6, 9, 9, 4, 0, false},
		{"retry later", 10, 11, 11, 2, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := w.Append(t.Context(), p, incoming(tc.from, tc.to), 100)
			if tc.gap {
				var gap *journal.SequenceGap
				require.ErrorAs(t, err, &gap)
				assert.Equal(t, tc.ack, gap.Acknowledged)
				assert.Equal(t, tc.ack+1, gap.Expected)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.ack, r.Acknowledged)
				assert.Equal(t, tc.ingested, r.Ingested)
				assert.Equal(t, tc.dedup, r.Deduplicated)
			}
			state, err := db.GetProducer(t.Context(), p.ID)
			require.NoError(t, err)
			assert.Equal(t, tc.ack, state.LastSequence)
		})
	}
	rows, err := db.Search(t.Context(), journal.Search{From: time.Now().Add(-time.Hour), To: time.Now().Add(time.Hour), Limit: 100})
	require.NoError(t, err)
	require.Len(t, rows, 11)
	for _, e := range rows {
		assert.Equal(t, journal.Classifier, e.Classifier)
	}
	p.NodeName = "renamed"
	state, err := w.Heartbeat(t.Context(), p)
	require.NoError(t, err)
	assert.EqualValues(t, 11, state.LastSequence)
	assert.Equal(t, "renamed", state.NodeName)
	newP, err := w.Heartbeat(t.Context(), testProducer())
	require.NoError(t, err)
	assert.Zero(t, newP.LastSequence)
	assert.Nil(t, newP.LastOccurredAt)
}
func TestConcurrentProducersAndRetries(t *testing.T) {
	for _, same := range []bool{false, true} {
		t.Run(map[bool]string{true: "same producer", false: "different producers"}[same], func(t *testing.T) {
			w, db := testWriter(t)
			p := testProducer()
			var wg sync.WaitGroup
			results := make(chan error, 20)
			for range 20 {
				producer := p
				if !same {
					producer = testProducer()
				}
				wg.Go(func() { _, err := w.Append(t.Context(), producer, incoming(1, 3), 100); results <- err })
			}
			wg.Wait()
			close(results)
			for err := range results {
				require.NoError(t, err)
			}
			rows, err := db.Search(t.Context(), journal.Search{From: time.Now().Add(-time.Hour), To: time.Now().Add(time.Hour), Limit: 100})
			require.NoError(t, err)
			if same {
				assert.Len(t, rows, 3)
			} else {
				assert.Len(t, rows, 60)
			}
		})
	}
}
func TestApplicationLimits(t *testing.T) {
	w, _ := testWriter(t)
	p := testProducer()
	_, err := w.Append(t.Context(), p, incoming(1, 501), 100)
	require.Error(t, err)
	_, err = w.Append(t.Context(), p, incoming(1, 1), 2097153)
	require.Error(t, err)
	es := incoming(1, 1)
	es[0].Attributes = map[string]string{"payload": strings.Repeat("a", 2097152)}
	_, err = w.Append(t.Context(), p, es, 1)
	require.Error(t, err)
}
func TestQueueCapacityAndCommitAcknowledgement(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := journalmock.NewMockWriteRepository(ctrl)
	m := observability.NewMetrics(true)
	limits := config.Defaults().Ingest
	limits.QueueSize = 1
	w := NewWriter(repo, limits, m)
	defer func() { require.NoError(t, w.Close(context.Background())) }()
	entered, commit := make(chan struct{}), make(chan struct{})
	repo.EXPECT().Append(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, journal.ProducerMetadata, []journal.Event, time.Time) (journal.AppendResult, error) {
		close(entered)
		<-commit
		return journal.AppendResult{Acknowledged: 1, Ingested: 1}, nil
	})
	repo.EXPECT().Heartbeat(gomock.Any(), gomock.Any(), gomock.Any()).Return(journal.Producer{}, nil)
	result := make(chan error, 1)
	go func() { _, err := w.Append(t.Context(), testProducer(), incoming(1, 1), 100); result <- err }()
	<-entered
	select {
	case <-result:
		t.Fatal("ack was returned before commit")
	default:
	}
	heartbeat := make(chan error, 1)
	go func() { _, err := w.Heartbeat(t.Context(), testProducer()); heartbeat <- err }()
	require.Eventually(t, func() bool { return testutil.ToFloat64(m.QueueDepth) == 1 }, time.Second, time.Millisecond)
	_, err := w.Append(t.Context(), testProducer(), incoming(1, 1), 100)
	assert.ErrorIs(t, err, journal.ErrQueueFull)
	close(commit)
	require.NoError(t, <-result)
	require.NoError(t, <-heartbeat)
	require.NoError(t, w.Close(t.Context()))
	_, err = w.Heartbeat(t.Context(), testProducer())
	assert.ErrorIs(t, err, journal.ErrClosed)
	assert.Zero(t, testutil.ToFloat64(m.QueueDepth))
}
func TestFailedCommitHasNoAcknowledgement(t *testing.T) {
	repo := journalmock.NewMockWriteRepository(gomock.NewController(t))
	repo.EXPECT().Append(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(journal.AppendResult{}, errors.New("commit failed"))
	m := observability.NewMetrics(true)
	w := NewWriter(repo, config.Defaults().Ingest, m)
	defer func() { require.NoError(t, w.Close(context.Background())) }()
	result, err := w.Append(t.Context(), testProducer(), incoming(1, 1), 100)
	require.Error(t, err)
	assert.Zero(t, result.Acknowledged)
	assert.Zero(t, testutil.ToFloat64(m.Ingested))
}
func TestRetentionYieldsBetweenTransactions(t *testing.T) {
	repo := journalmock.NewMockWriteRepository(gomock.NewController(t))
	m := observability.NewMetrics(true)
	w := NewWriter(repo, config.Defaults().Ingest, m)
	defer func() { require.NoError(t, w.Close(context.Background())) }()
	entered, release := make(chan struct{}), make(chan struct{})
	gomock.InOrder(
		repo.EXPECT().DeleteBefore(gomock.Any(), gomock.Any(), 1).DoAndReturn(func(context.Context, time.Time, int) (int64, error) { close(entered); <-release; return 1, nil }),
		repo.EXPECT().Append(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(journal.AppendResult{Acknowledged: 1, Ingested: 1}, nil),
		repo.EXPECT().DeleteBefore(gomock.Any(), gomock.Any(), 1).Return(int64(0), nil),
	)
	c := config.Defaults().Retention
	c.BatchSize = 1
	r := NewRetention(w, c, m, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	cleaned := make(chan error, 1)
	go func() { cleaned <- r.Cleanup(t.Context(), time.Now()) }()
	<-entered
	appended := make(chan error, 1)
	go func() { _, err := w.Append(t.Context(), testProducer(), incoming(1, 1), 100); appended <- err }()
	require.Eventually(t, func() bool { return testutil.ToFloat64(m.QueueDepth) == 1 }, time.Second, time.Millisecond)
	close(release)
	require.NoError(t, <-appended)
	require.NoError(t, <-cleaned)
	assert.Equal(t, float64(1), testutil.ToFloat64(m.Deleted))
}
func TestRetentionDisabledAndCancellation(t *testing.T) {
	repo := journalmock.NewMockWriteRepository(gomock.NewController(t))
	m := observability.NewMetrics(true)
	w := NewWriter(repo, config.Defaults().Ingest, m)
	defer func() { require.NoError(t, w.Close(context.Background())) }()
	c := config.Defaults().Retention
	c.Period = specw.Duration{}
	r := NewRetention(w, c, m, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	r.Run(t.Context())
	require.NoError(t, r.Cleanup(t.Context(), time.Now()))
	assert.Zero(t, testutil.ToFloat64(m.RetentionRuns))
	c.Period = specw.Duration{Value: time.Hour}
	r = NewRetention(w, c, m, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r.Run(ctx)
	assert.ErrorIs(t, r.Cleanup(ctx, time.Now()), context.Canceled)
}

func TestInternalSequenceGapRollsBackWholeBatch(t *testing.T) {
	w, db := testWriter(t)
	p := testProducer()
	es := incoming(1, 3)
	es = append(es[:1], es[2])
	_, err := w.Append(t.Context(), p, es, 100)
	var gap *journal.SequenceGap
	require.ErrorAs(t, err, &gap)
	assert.EqualValues(t, 0, gap.Acknowledged)
	assert.EqualValues(t, 1, gap.Expected)
	_, err = db.GetProducer(t.Context(), p.ID)
	assert.ErrorIs(t, err, journal.ErrNotFound)
	result, err := w.Append(t.Context(), p, incoming(1, 3), 100)
	require.NoError(t, err)
	assert.EqualValues(t, 3, result.Acknowledged)
}

func TestCanceledQueuedOperationIsNotWritten(t *testing.T) {
	repo := journalmock.NewMockWriteRepository(gomock.NewController(t))
	m := observability.NewMetrics(true)
	w := NewWriter(repo, config.Defaults().Ingest, m)
	defer func() { require.NoError(t, w.Close(context.Background())) }()
	entered, release := make(chan struct{}), make(chan struct{})
	repo.EXPECT().Heartbeat(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, journal.ProducerMetadata, time.Time) (journal.Producer, error) {
		close(entered)
		<-release
		return journal.Producer{}, nil
	})
	first := make(chan error, 1)
	go func() { _, err := w.Heartbeat(t.Context(), testProducer()); first <- err }()
	<-entered
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	second := make(chan error, 1)
	go func() { _, err := w.Append(ctx, testProducer(), incoming(1, 1), 100); second <- err }()
	require.Eventually(t, func() bool { return testutil.ToFloat64(m.QueueDepth) == 1 }, time.Second, time.Millisecond)
	cancel()
	assert.ErrorIs(t, <-second, context.Canceled)
	close(release)
	require.NoError(t, <-first)
}

func TestReceivedAtIsCapturedBeforeQueueWait(t *testing.T) {
	repo := journalmock.NewMockWriteRepository(gomock.NewController(t))
	m := observability.NewMetrics(true)
	w := NewWriter(repo, config.Defaults().Ingest, m)
	defer func() { require.NoError(t, w.Close(context.Background())) }()

	entered, release := make(chan struct{}), make(chan struct{})
	repo.EXPECT().Heartbeat(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, journal.ProducerMetadata, time.Time) (journal.Producer, error) {
		close(entered)
		<-release
		return journal.Producer{}, nil
	})

	var receivedAt time.Time
	repo.EXPECT().Append(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ journal.ProducerMetadata, events []journal.Event, _ time.Time) (journal.AppendResult, error) {
		receivedAt = events[0].ReceivedAt
		return journal.AppendResult{Acknowledged: 1, Ingested: 1}, nil
	})

	first := make(chan error, 1)
	go func() { _, err := w.Heartbeat(t.Context(), testProducer()); first <- err }()
	<-entered

	appended := make(chan error, 1)
	go func() { _, err := w.Append(t.Context(), testProducer(), incoming(1, 1), 100); appended <- err }()
	require.Eventually(t, func() bool { return testutil.ToFloat64(m.QueueDepth) == 1 }, time.Second, time.Millisecond)
	releasedAt := time.Now().UTC()
	close(release)

	require.NoError(t, <-first)
	require.NoError(t, <-appended)
	assert.True(t, receivedAt.Before(releasedAt), "received_at must be captured before the queued operation starts")
}
