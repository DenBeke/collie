// Package server is the collie server: the program that keeps the events and
// serves them over HTTP to clients such as httpstore.EventStoreClient.
//
// It only assembles parts that live elsewhere. The protocol is in
// backend/httpstore and the storage is in a backend package. What belongs
// here is the configuration, the routes and authentication.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/labstack/echo/v5"
	"github.com/labstack/echo/v5/middleware"
	gormpostgres "gorm.io/driver/postgres"
	"gorm.io/gorm"

	"github.com/DenBeke/collie"
	"github.com/DenBeke/collie/backend/httpstore"
	"github.com/DenBeke/collie/filestore"
	"github.com/DenBeke/collie/memory"
	"github.com/DenBeke/collie/postgres"
)

// Server is a configured server. Create it with New, start it with Run, and
// call Close when you are done with it.
type Server struct {
	config Config
	echo   *echo.Echo
	// closeBackend releases what the backend holds: the database connections,
	// or the event file.
	closeBackend func() error
}

// New opens the backend and sets up the routes. It does not listen yet: that
// is what Run does.
func New(config Config) (*Server, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	events, closeBackend, err := openEventStore(config)
	if err != nil {
		return nil, err
	}

	e := echo.New()
	e.Use(middleware.Recover(), middleware.RequestLogger())

	// The health check has to work without a token: it is called by a gateway
	// or a hosting platform, not by a client.
	e.GET("/health", func(c *echo.Context) error { return handleHealth(c, events) })

	// Everything under /v1 is the API. With authentication on, it is only
	// reachable with a token, and /oauth2/token is where a client gets one.
	api := e.Group("/v1")
	if config.Auth.Disabled {
		slog.Warn("authentication is disabled: everyone who can reach this server can read and append everything")
	} else {
		authenticator := newAuthenticator(config.Auth)
		requireToken, err := authenticator.requireTokenMiddleware()
		if err != nil {
			return nil, errors.Join(fmt.Errorf("could not set up authentication: %w", err), closeBackend())
		}
		e.POST("/oauth2/token", authenticator.handleIssueToken)
		api.Use(requireToken)
	}
	api.Any("/eventstore/*", echo.WrapHandler(httpstore.NewEventStoreHandler(events)))

	return &Server{config: config, echo: e, closeBackend: closeBackend}, nil
}

// Handler returns the server's routes as an http.Handler, without listening.
// Tests use it to serve the routes themselves.
func (s *Server) Handler() http.Handler {
	return s.echo
}

// Run listens on the configured address and serves requests until ctx is
// cancelled. It then gives running requests ten seconds to finish and returns.
func (s *Server) Run(ctx context.Context) error {
	start := echo.StartConfig{Address: s.config.Address, HideBanner: true}
	return start.Start(ctx, s.echo)
}

// Close releases the backend. Call it after Run has returned.
func (s *Server) Close() error {
	return s.closeBackend()
}

// healthResponse is the body of the health check.
type healthResponse struct {
	Status string `json:"status"`
}

// handleHealth is the HTTP endpoint that says whether the server works: GET
// /health. It asks the store for the head of the log, so it only answers 200
// when the store behind the server answers too. For PostgreSQL that is one
// small query.
//
// The answer does not say what went wrong, and it does not give the head:
// everyone can call this endpoint. The reason is in the server's log.
func handleHealth(c *echo.Context, events collie.Store) error {
	_, _, err := events.Read(c.Request().Context(), nil, 0)
	if err != nil {
		slog.Error("the health check failed", "error", err)
		return c.JSON(http.StatusServiceUnavailable, healthResponse{Status: "unavailable"})
	}
	return c.JSON(http.StatusOK, healthResponse{Status: "ok"})
}

// openEventStore opens the event store of the backend that DatabaseURL names.
// It also returns the function that closes it again.
func openEventStore(config Config) (collie.Store, func() error, error) {
	database, err := parseDatabaseURL(config.DatabaseURL)
	if err != nil {
		return nil, nil, err
	}

	switch database.backend {
	case backendPostgres:
		return openPostgresEventStore(database.postgresURL, config.DatabaseMaxConnections)

	case backendFile:
		store, err := filestore.Open(database.filePath)
		if err != nil {
			return nil, nil, fmt.Errorf("could not open the event file: %w", err)
		}
		return store, store.Close, nil

	default: // backendMemory: parseDatabaseURL returns nothing else
		nothingToClose := func() error { return nil }
		return memory.New(), nothingToClose, nil
	}
}

// openPostgresEventStore connects to the database, creates the tables the
// event store needs if they are not there yet, and returns the store.
func openPostgresEventStore(databaseURL string, maxConnections int) (collie.Store, func() error, error) {
	db, err := gorm.Open(gormpostgres.Open(databaseURL), &gorm.Config{})
	if err != nil {
		return nil, nil, fmt.Errorf("could not connect to the database: %w", err)
	}
	connections, err := db.DB()
	if err != nil {
		return nil, nil, fmt.Errorf("could not connect to the database: %w", err)
	}
	// Without a limit Go opens a connection for every request that needs one,
	// and a busy server would use up all the connections the database allows.
	// Idle connections are kept up to the same number, so a busy server does
	// not keep closing and reopening them.
	connections.SetMaxOpenConns(maxConnections)
	connections.SetMaxIdleConns(maxConnections)

	// Migrate before the real store exists. The real store starts a flusher
	// right away, and on a new database that flusher would fail once, and log
	// an error, because its SQL function is only created by Migrate.
	if err := postgres.New(db, postgres.WithoutFlusher()).Migrate(); err != nil {
		return nil, nil, errors.Join(fmt.Errorf("could not prepare the database: %w", err), connections.Close())
	}

	store := postgres.New(db)
	// Closing the store stops its flusher. The connections go after that,
	// because a stopping flusher still uses them.
	closeBackend := func() error {
		return errors.Join(store.Close(), connections.Close())
	}
	return store, closeBackend, nil
}
