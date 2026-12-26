// The test in this file runs the server on a real PostgreSQL, in a container.
// It needs Docker, like the tests of the postgres package: see the top of
// postgres/postgres_test.go for the environment variables Colima needs.
package server_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/DenBeke/collie"
	"github.com/DenBeke/collie/backend/httpstore"
	"github.com/DenBeke/collie/internal/server"
)

// startPostgres starts a PostgreSQL container, which stops when the test
// ends, and returns its DATABASE_URL.
func startPostgres(t *testing.T) string {
	t.Helper()
	ctx := context.Background()

	container, err := postgres.Run(ctx, "postgres:17",
		postgres.WithDatabase("collie"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test"),
		testcontainers.WithWaitStrategy(
			wait.ForAll(
				wait.ForLog("database system is ready to accept connections").
					WithOccurrence(2).
					WithStartupTimeout(30*time.Second),
				wait.ForListeningPort("5432/tcp"),
			),
		),
	)
	if err != nil {
		t.Fatalf("could not start the postgres container: %v", err)
	}
	t.Cleanup(func() { _ = container.Terminate(ctx) })

	databaseURL, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("could not get the connection string: %v", err)
	}
	return databaseURL
}

// startOnPostgres serves the routes of a server on the given database, and
// returns a client for it and a function that stops it.
func startOnPostgres(t *testing.T, databaseURL string) (*httpstore.EventStoreClient, func()) {
	t.Helper()
	config := server.Config{
		DatabaseURL:            databaseURL,
		DatabaseMaxConnections: 4,
		Auth:                   server.AuthConfig{Disabled: true},
	}

	// Right after the container starts, the port can still refuse connections
	// for a moment, so starting the server gets a few tries.
	var s *server.Server
	var err error
	for range 10 {
		s, err = server.New(config)
		if err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("could not start the server: %v", err)
	}

	listener := httptest.NewServer(s.Handler())
	stop := func() {
		listener.Close()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return httpstore.NewEventStoreClient(listener.URL), stop
}

// waitForEvents reads until the store holds the wanted number of events. On
// PostgreSQL an appended event is readable a moment after Append returns, not
// at once: the store first stages it and then moves it into the log.
func waitForEvents(t *testing.T, client *httpstore.EventStoreClient, want int) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		types := eventTypes(t, client)
		if len(types) == want {
			return types
		}
		if time.Now().After(deadline) {
			t.Fatalf("read %v, want %d events", types, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The server starts on an empty PostgreSQL database, keeps what a client
// appends, and a second server on the same database finds it.
func TestServer_Postgres(t *testing.T) {
	databaseURL := startPostgres(t)
	client, stop := startOnPostgres(t, databaseURL)

	for _, eventType := range []string{"CourseDefined", "StudentEnrolled"} {
		event := collie.Event{Type: eventType, Tags: collie.NewTags("course", "c1")}
		if err := client.Append(context.Background(), []collie.Event{event}, nil); err != nil {
			t.Fatal(err)
		}
	}
	waitForEvents(t, client, 2)
	stop()

	// The second server prepares a database that is already prepared.
	client, stop = startOnPostgres(t, databaseURL)
	defer stop()
	types := waitForEvents(t, client, 2)
	if types[0] != "CourseDefined" || types[1] != "StudentEnrolled" {
		t.Errorf("after a restart read %v", types)
	}
}
