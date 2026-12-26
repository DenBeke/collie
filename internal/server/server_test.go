package server_test

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/DenBeke/collie"
	"github.com/DenBeke/collie/backend/httpstore"
	"github.com/DenBeke/collie/internal/server"
)

// start serves the routes of a server with the given DATABASE_URL, and returns
// a client for it and a function that stops it.
func start(t *testing.T, databaseURL string) (*httpstore.EventStoreClient, func()) {
	t.Helper()
	s, err := server.New(server.Config{DatabaseURL: databaseURL, Auth: server.AuthConfig{Disabled: true}})
	if err != nil {
		t.Fatal(err)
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

func eventTypes(t *testing.T, client *httpstore.EventStoreClient) []string {
	t.Helper()
	events, _, err := client.Read(context.Background(), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var types []string
	for event, err := range events {
		if err != nil {
			t.Fatal(err)
		}
		types = append(types, event.Type)
	}
	return types
}

func TestServer_KeepsEventsAcrossRestarts(t *testing.T) {
	databaseURL := "file:" + filepath.Join(t.TempDir(), "events.ndjson")

	client, stop := start(t, databaseURL)
	appended := []collie.Event{{Type: "CourseDefined"}, {Type: "StudentEnrolled"}}
	if err := client.Append(context.Background(), appended, nil); err != nil {
		t.Fatal(err)
	}
	if types := eventTypes(t, client); len(types) != 2 {
		t.Fatalf("read %v, want 2 events", types)
	}
	stop()

	client, stop = start(t, databaseURL)
	defer stop()
	types := eventTypes(t, client)
	if len(types) != 2 || types[0] != "CourseDefined" || types[1] != "StudentEnrolled" {
		t.Errorf("after a restart read %v", types)
	}
}

func TestServer_Memory(t *testing.T) {
	client, stop := start(t, "memory:")
	defer stop()

	if err := client.Append(context.Background(), []collie.Event{{Type: "CourseDefined"}}, nil); err != nil {
		t.Fatal(err)
	}
	if types := eventTypes(t, client); len(types) != 1 || types[0] != "CourseDefined" {
		t.Errorf("read %v", types)
	}
}
