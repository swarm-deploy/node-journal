package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/swarm-deploy/node-journal/internal/config"
	app "github.com/swarm-deploy/node-journal/internal/runtime"
)

func main() { os.Exit(run()) }
func run() int {
	path := flag.String("config", "config.yaml", "YAML configuration file")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(log)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	file, err := os.Open(*path)
	if err != nil {
		log.ErrorContext(ctx, "cannot open configuration", "error", err)
		return 1
	}
	c, err := config.Load(file)
	_ = file.Close()
	if err != nil {
		log.ErrorContext(ctx, "invalid configuration", "error", err)
		return 1
	}
	if err = app.Run(ctx, c, log); err != nil {
		log.ErrorContext(ctx, "node journal failed", "error", err)
		return 1
	}
	return 0
}
