// Package runtime composes independently selectable read and write services.
package runtime

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/swarm-deploy/node-journal/internal/config"
	"github.com/swarm-deploy/node-journal/internal/ingest"
	"github.com/swarm-deploy/node-journal/internal/journal"
	"github.com/swarm-deploy/node-journal/internal/metrics"
	"github.com/swarm-deploy/node-journal/internal/observability"
	"github.com/swarm-deploy/node-journal/internal/storage/sqlite"
	transport "github.com/swarm-deploy/node-journal/internal/transport/grpc"
	metricspb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
)

// NewGRPCServer composes APIs. writer is required in all/write, repo in all/read.
func NewGRPCServer(c config.Config, repo journal.ReadRepository, writer *ingest.Writer, resources *metrics.Service, m *observability.Metrics, log *slog.Logger) (*grpc.Server, *health.Server) {
	server := grpc.NewServer(grpc.WaitForHandlers(true), grpc.MaxRecvMsgSize(c.Ingest.MaxRequestBytes), grpc.MaxSendMsgSize(max(c.Ingest.MaxRequestBytes+4096, 4<<20)), grpc.MaxConcurrentStreams(128), grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: 5 * time.Minute, Time: 2 * time.Hour, Timeout: 20 * time.Second}), grpc.UnaryInterceptor(transport.Interceptor(log, m, c.Ingest.MaxRequestBytes)))
	h := health.NewServer()
	healthpb.RegisterHealthServer(server, h)
	if c.Mode == "all" || c.Mode == "write" {
		pb.RegisterJournalWriteServiceServer(server, transport.NewWriteServer(writer))
		h.SetServingStatus(pb.JournalWriteService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	}
	if c.Mode == "all" || c.Mode == "read" {
		pb.RegisterJournalReadServiceServer(server, transport.NewReadServer(repo, c.Producers.StaleAfter.Value))
		h.SetServingStatus(pb.JournalReadService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	}
	if c.ResourceMetrics.Enabled {
		api := transport.NewResourceServer(resources)
		if c.Mode != "read" {
			metricspb.RegisterMetricsIngestServiceServer(server, api)
			h.SetServingStatus(metricspb.MetricsIngestService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
			metricspb.RegisterStorageIngestServiceServer(server, api)
			h.SetServingStatus(metricspb.StorageIngestService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
		}
		if c.Mode != "write" {
			metricspb.RegisterResourceProfileServiceServer(server, api)
			h.SetServingStatus(metricspb.ResourceProfileService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
			metricspb.RegisterStorageProfileServiceServer(server, api)
			h.SetServingStatus(metricspb.StorageProfileService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
		}
	}
	h.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	return server, h
}

// Run blocks until cancellation or a listener fails, then drains and closes resources.
func Run(ctx context.Context, c config.Config, log *slog.Logger) error {
	if err := c.Validate(); err != nil {
		return err
	}
	writable := c.Mode != "read"
	db, err := sqlite.Open(ctx, c.Database.DSN, c.Database.MaxSize.Value, writable)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	var resources *metrics.Service
	if c.ResourceMetrics.Enabled {
		store, e := sqlite.OpenMetrics(ctx, c.MetricsPath(), writable)
		if e != nil {
			return e
		}
		defer func() { _ = store.Close() }()
		resources, e = metrics.NewService(ctx, store, c.ResourceMetrics.WarmRetention.Value, writable)
		if e != nil {
			return e
		}
	}
	listener, err := net.Listen("tcp", c.GRPC.Address)
	if err != nil {
		return err
	}
	defer func() { _ = listener.Close() }()
	var metricsListener net.Listener
	if c.Metrics.Address != "" {
		metricsListener, err = net.Listen("tcp", c.Metrics.Address)
		if err != nil {
			return err
		}
		defer func() { _ = metricsListener.Close() }()
	}
	m := observability.NewMetrics(writable)
	var writer *ingest.Writer
	if writable {
		writer = ingest.NewWriter(db, c.Ingest, m)
	}
	server, healthServer := NewGRPCServer(c, db, writer, resources, m, log)
	workersCtx, cancelWorkers := context.WithCancel(ctx)
	var workers sync.WaitGroup
	if writable {
		if resources != nil {
			workers.Go(func() { resources.Run(workersCtx, c.ResourceMetrics.ColdRetention.Value, log) })
		}
		workers.Go(func() { ingest.NewRetention(writer, c.Retention, m, log).Run(workersCtx) })
	}
	if metricsListener != nil {
		workers.Go(func() { observeStorage(workersCtx, db, m, log) })
	}
	failures := make(chan error, 2)
	var serving sync.WaitGroup
	serving.Go(func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			failures <- err
		}
	})
	var httpServer *http.Server
	if metricsListener != nil {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
		httpServer = &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		serving.Go(func() {
			if err := httpServer.Serve(metricsListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				failures <- err
			}
		})
	}
	log.InfoContext(ctx, "node journal serving", "mode", c.Mode)
	select {
	case <-ctx.Done():
	case err = <-failures:
	}
	healthServer.Shutdown()
	cancelWorkers()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	stopped := make(chan struct{})
	go func() { server.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-shutdownCtx.Done():
		server.Stop()
		<-stopped
	}
	workers.Wait()
	if writable && resources != nil {
		// Start the final flush deadline after in-flight RPCs and workers have drained.
		flushCtx, done := context.WithTimeout(context.Background(), 15*time.Second)
		err = errors.Join(err, resources.Flush(flushCtx, time.Now(), true))
		done()
	}
	if httpServer != nil {
		if e := httpServer.Shutdown(shutdownCtx); e != nil {
			_ = httpServer.Close()
		}
	}
	if writer != nil {
		// RPC contexts are canceled after forced gRPC stop; SQLite then rolls back.
		if e := writer.Close(shutdownCtx); e != nil {
			err = errors.Join(err, e)
			_ = writer.Close(context.Background())
		}
	}
	serving.Wait()
	log.InfoContext(context.Background(), "node journal stopped")
	return err
}
func observeStorage(ctx context.Context, repo journal.ReadRepository, m *observability.Metrics, log *slog.Logger) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		stats, err := repo.Stats(ctx)
		if err == nil {
			oldest := 0.0
			if !stats.Oldest.IsZero() {
				oldest = float64(stats.Oldest.UnixNano()) / 1e9
			}
			m.Oldest.Set(oldest)
			m.DatabaseSize.Set(float64(stats.Bytes))
		} else if ctx.Err() == nil {
			log.ErrorContext(ctx, "storage metrics collection failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
