// Command collieserver keeps events and serves them over HTTP.
//
// It is configured with environment variables:
//
//	SERVER_ADDRESS            where to listen, default :8080
//	DATABASE_URL              where the data is kept, see below
//	DATABASE_MAX_CONNECTIONS  most connections to PostgreSQL, default 10
//	AUTH_CLIENTS              who may use the server: "billing:secret1,reports:secret2"
//	AUTH_TOKEN_SECRET         the key tokens are signed with: openssl rand -hex 32
//	AUTH_DISABLED             "true" to run without authentication, for local use
//
// The part of DATABASE_URL before the colon picks the backend:
//
//	DATABASE_URL=postgres://user:password@host/database   PostgreSQL
//	DATABASE_URL=file:events.ndjson                       one local file
//	DATABASE_URL=memory:                                  in memory, for tests
//
// A client first gets a token from POST /oauth2/token with its ID and secret,
// and then sends that token with every request to the API. The secret travels
// to the token endpoint, so put the server behind TLS.
//
// GET /health needs no token. It answers 200 when the server can reach its
// data and 503 when it cannot, for a gateway or a hosting platform.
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
