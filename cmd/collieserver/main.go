// Command collieserver keeps events and serves them over HTTP.
//
// It is configured with environment variables:
//
//	SERVER_ADDRESS  where to listen, default 127.0.0.1:8080
//	DATABASE_URL    where the data is kept, see below
//
// The part of DATABASE_URL before the colon picks the backend:
//
//	DATABASE_URL=postgres://user:password@host/database   PostgreSQL
//	DATABASE_URL=file:events.ndjson                       one local file
//	DATABASE_URL=memory:                                  in memory, for tests
//
// It has no authentication yet, so by default it only listens on this machine.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/DenBeke/collie/internal/server"
)

func main() {
	if err := run(); err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
}

// run starts the server and blocks until the process is told to stop, with
// Ctrl+C or a termination signal.
func run() error {
	config, err := server.ConfigFromEnv()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	s, err := server.New(config)
	if err != nil {
		return err
	}
	return errors.Join(s.Run(ctx), s.Close())
}
