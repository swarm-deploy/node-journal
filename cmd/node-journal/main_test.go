package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metricspb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestBinarySmoke exercises the shipped entry point, YAML, actual TCP listeners,
// persistence across mode changes, metrics, and SIGTERM shutdown.
func TestBinarySmoke(t *testing.T) {
	dir := t.TempDir()
	binary := filepath.Join(dir, "node-journal")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, ".")
	output, err := build.CombinedOutput()
	require.NoError(t, err, string(output))
	producer := &pb.ProducerMetadata{Id: "ff26db45-c5d6-4b79-a3ab-436e461fd8c7", NodeId: "smoke-node"}
	for _, mode := range []string{"all", "write", "read"} {
		t.Run(mode, func(t *testing.T) {
			apiListener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			metricsListener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			address, metricsAddress := apiListener.Addr().String(), metricsListener.Addr().String()
			configPath := filepath.Join(dir, mode+".yaml")
			content := fmt.Sprintf("mode: %s\ngrpc:\n  address: %q\nmetrics:\n  address: %q\ndatabase:\n  dsn: %q\nretention:\n  period: 0\n", mode, address, metricsAddress, filepath.Join(dir, "journal.sqlite"))
			require.NoError(t, os.WriteFile(configPath, []byte(content), 0600))
			require.NoError(t, apiListener.Close())
			require.NoError(t, metricsListener.Close())
			cmd := exec.CommandContext(t.Context(), binary, "-config", configPath)
			var logs bytes.Buffer
			cmd.Stdout = &logs
			cmd.Stderr = &logs
			require.NoError(t, cmd.Start())
			exited := make(chan error, 1)
			go func() { exited <- cmd.Wait() }()
			stopped := false
			t.Cleanup(func() {
				if !stopped {
					_ = cmd.Process.Kill()
					<-exited
				}
			})
			conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			defer func() { require.NoError(t, conn.Close()) }()
			health := healthpb.NewHealthClient(conn)
			require.Eventually(t, func() bool {
				ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
				defer cancel()
				r, err := health.Check(ctx, &healthpb.HealthCheckRequest{})
				return err == nil && r.Status == healthpb.HealthCheckResponse_SERVING
			}, 10*time.Second, 20*time.Millisecond)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			write := pb.NewJournalWriteServiceClient(conn)
			read := pb.NewJournalReadServiceClient(conn)
			ack, err := write.AppendEvents(ctx, &pb.AppendEventsRequest{
				Producer: producer,
				Events:   []*pb.IncomingEvent{{Sequence: 1, OccurredAt: timestamppb.Now(), Source: "docker_events", Scope: "local", ObjectType: "collector", Action: "gap_detected"}},
			})
			if mode == "read" {
				assert.Equal(t, codes.Unimplemented, status.Code(err))
			} else {
				require.NoError(t, err)
				assert.EqualValues(t, 1, ack.AcknowledgedSequence)
				if mode == "write" {
					assert.EqualValues(t, 1, ack.Deduplicated)
				}
			}
			results, err := read.SearchEvents(ctx, &pb.SearchEventsRequest{From: timestamppb.New(time.Now().Add(-time.Hour))})
			if mode == "write" {
				assert.Equal(t, codes.Unimplemented, status.Code(err))
			} else {
				require.NoError(t, err)
				require.Len(t, results.Events, 1)
				assert.Equal(t, pb.Severity_SEVERITY_ERROR, results.Events[0].Severity)
			}
			// Only SIGTERM separates this write from the subsequent read process.
			if mode == "write" {
				_, err := metricspb.NewMetricsIngestServiceClient(conn).PushMetricsBatch(ctx, &metricspb.PushMetricsBatchRequest{
					NodeId: "smoke-node", CollectedAt: timestamppb.Now(), Headroom: &metricspb.NodeHeadroom{TotalCpuCores: 8, FreeCpuCores: 4},
					Samples: []*metricspb.ContainerSample{{ContainerId: "smoke-job", Kind: metricspb.ContainerKind_STANDALONE, WorkloadName: "smoke", MemCurrentBytes: 64 << 20}},
				})
				require.NoError(t, err)
			}
			if mode == "read" {
				top, err := metricspb.NewResourceProfileServiceClient(conn).GetNodeTopConsumers(ctx, &metricspb.GetNodeTopConsumersRequest{NodeId: "smoke-node", Window: durationpb.New(time.Hour)})
				require.NoError(t, err)
				require.Len(t, top.Containers, 1)
				assert.EqualValues(t, 64, top.Containers[0].MemMaxMb)
				require.NotNil(t, top.Headroom)
				assert.EqualValues(t, 4, top.Headroom.FreeCpuCores)
			}
			client := http.Client{Timeout: time.Second}
			response, err := client.Get("http://" + metricsAddress + "/metrics")
			require.NoError(t, err)
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			assert.Equal(t, http.StatusOK, response.StatusCode)
			assert.Contains(t, string(body), "node_journal_database_size_bytes")
			if mode == "read" {
				assert.NotContains(t, string(body), "node_journal_events_ingested_total")
			} else {
				assert.Contains(t, string(body), "node_journal_events_ingested_total")
			}
			require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
			select {
			case err := <-exited:
				stopped = true
				require.NoError(t, err, logs.String())
			case <-time.After(5 * time.Second):
				t.Fatal("shutdown did not finish")
			}
			assert.Contains(t, logs.String(), `"msg":"node journal stopped"`)
		})
	}
}
