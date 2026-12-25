package httpstore_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/DenBeke/collie"
	"github.com/DenBeke/collie/backend/httpstore"
	"github.com/DenBeke/collie/memory"
)

// These tests run the client against the handler, over a memory store.

func newClient(t *testing.T, opts ...httpstore.ClientOption) *httpstore.EventStoreClient {
	t.Helper()
	return httpstore.NewEventStoreClient(serve(t, memory.New()), opts...)
}

func readAll(t *testing.T, store collie.Store, query collie.Query, after uint64) ([]collie.SequencedEvent, uint64) {
	t.Helper()
	stream, head, err := store.Read(context.Background(), query, after)
	if err != nil {
		t.Fatal(err)
	}
	var events []collie.SequencedEvent
	for e, err := range stream {
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		events = append(events, e)
	}
	return events, head
}

func TestEventStoreClient_AppendAndRead(t *testing.T) {
	store := newClient(t)
	appended := []collie.Event{
		{
			Type:     "StudentEnrolled",
			Data:     []byte(`{"name":"<alice> & bob"}`),
			Tags:     collie.NewTags("student", "s1", "course", "c1"),
			Actor:    "student:s1",
			Cause:    "request:8f3a",
			Metadata: map[string]string{"source": "web"},
		},
		{Type: "Payload", Data: []byte{0x00, 0xff, '\n'}},
		{Type: "StudentEnrolled", Tags: collie.NewTags("student", "s2", "course", "c2")},
	}
	if err := store.Append(context.Background(), appended, nil); err != nil {
		t.Fatal(err)
	}

	events, head := readAll(t, store, nil, 0)
	if head != 3 || len(events) != 3 {
		t.Fatalf("head %d and %d events, want 3 and 3", head, len(events))
	}
	for i, e := range events {
		if !reflect.DeepEqual(e.Event, appended[i]) {
			t.Errorf("event %d came back as %+v, want %+v", i, e.Event, appended[i])
		}
		if e.SequenceNumber != uint64(i+1) || e.RecordedAt.IsZero() {
			t.Errorf("event %d has sequence number %d, recorded at %v", i, e.SequenceNumber, e.RecordedAt)
		}
	}

	courseC2 := collie.Query{{Types: []string{"StudentEnrolled"}, Tags: collie.NewTags("course", "c2")}}
	if events, _ := readAll(t, store, courseC2, 0); len(events) != 1 || events[0].SequenceNumber != 3 {
		t.Errorf("read of the course returned %+v", events)
	}
	if events, _ := readAll(t, store, nil, 2); len(events) != 1 || events[0].SequenceNumber != 3 {
		t.Errorf("read after 2 returned %+v", events)
	}
}

func TestEventStoreClient_AppendCondition(t *testing.T) {
	store := newClient(t)
	event := collie.Event{Type: "StudentEnrolled", Tags: collie.NewTags("course", "c1")}
	condition := &collie.AppendCondition{
		Query: collie.Query{{Types: []string{"StudentEnrolled"}, Tags: collie.NewTags("course", "c1")}},
	}

	if err := store.Append(context.Background(), []collie.Event{event}, condition); err != nil {
		t.Fatal(err)
	}
	err := store.Append(context.Background(), []collie.Event{event}, condition)
	if !errors.Is(err, collie.ErrAppendConditionViolated) {
		t.Errorf("second append returned %v, want ErrAppendConditionViolated", err)
	}
	err = store.Append(context.Background(), []collie.Event{event}, &collie.AppendCondition{})
	if !errors.Is(err, collie.ErrUnkeyableCondition) {
		t.Errorf("append with a match-all condition returned %v, want ErrUnkeyableCondition", err)
	}

	condition.After = 1
	if err := store.Append(context.Background(), []collie.Event{event}, condition); err != nil {
		t.Errorf("append after the head returned %v", err)
	}
}

// countReads serves a memory store and counts the requests for events.
func countReads(t *testing.T) (*httpstore.EventStoreClient, *atomic.Int32) {
	t.Helper()
	var reads atomic.Int32
	handler := httpstore.NewEventStoreHandler(memory.New())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/eventstore/read" {
			reads.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return httpstore.NewEventStoreClient(server.URL), &reads
}

func TestEventStoreClient_ReadIsLazy(t *testing.T) {
	store, reads := countReads(t)
	events := []collie.Event{{Type: "A"}, {Type: "B"}, {Type: "C"}}
	if err := store.Append(context.Background(), events, nil); err != nil {
		t.Fatal(err)
	}

	// The head alone costs no read: the reactor asks for it this way.
	stream, head, err := store.Read(context.Background(), nil, 0)
	if err != nil || head != 3 {
		t.Fatalf("head %d, error %v", head, err)
	}
	if got := reads.Load(); got != 0 {
		t.Errorf("%d reads before the events were iterated", got)
	}

	// An iteration that stops early leaves the store usable, and each
	// iteration is a read of its own.
	for e, err := range stream {
		if err != nil || e.Type != "A" {
			t.Fatalf("first event is %+v, error %v", e, err)
		}
		break
	}
	var types []string
	for e, err := range stream {
		if err != nil {
			t.Fatal(err)
		}
		types = append(types, e.Type)
	}
	if strings.Join(types, "") != "ABC" || reads.Load() != 2 {
		t.Errorf("second iteration returned %v after %d reads", types, reads.Load())
	}
}

func TestEventStoreClient_ReadFails(t *testing.T) {
	gone := errors.New("the disk is gone")
	inner := memory.New()
	if err := inner.Append(context.Background(), []collie.Event{{Type: "CourseDefined"}}, nil); err != nil {
		t.Fatal(err)
	}

	// cutOff answers a read with one event and no last line.
	cutOff := http.NewServeMux()
	cutOff.Handle("GET /v1/eventstore/head", httpstore.NewEventStoreHandler(inner))
	cutOff.HandleFunc("POST /v1/eventstore/read", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"type":"CourseDefined","seq":1}`+"\n")
	})
	cutOffServer := httptest.NewServer(cutOff)
	t.Cleanup(cutOffServer.Close)

	stores := []struct {
		name  string
		store *httpstore.EventStoreClient
		check func(error) bool
	}{
		{"the store fails mid-read", httpstore.NewEventStoreClient(serve(t, brokenStore{Store: inner, during: gone})),
			func(err error) bool { return strings.Contains(err.Error(), "the disk is gone") }},
		{"the response is cut off", httpstore.NewEventStoreClient(cutOffServer.URL),
			func(err error) bool { return errors.Is(err, io.ErrUnexpectedEOF) }},
	}
	for _, s := range stores {
		stream, _, err := s.store.Read(context.Background(), nil, 0)
		if err != nil {
			t.Fatalf("%s: %v", s.name, err)
		}
		var events int
		var failure error
		for _, err := range stream {
			if err != nil {
				failure = err
				break
			}
			events++
		}
		// The event before the failure arrives, and then the read must not
		// look complete.
		if events != 1 || failure == nil || !s.check(failure) {
			t.Errorf("%s: %d events, then %v", s.name, events, failure)
		}
	}

	// A store that fails before the read starts fails Read itself.
	broken := httpstore.NewEventStoreClient(serve(t, brokenStore{before: gone, onAppend: gone}))
	if _, _, err := broken.Read(context.Background(), nil, 0); err == nil || !strings.Contains(err.Error(), "the disk is gone") {
		t.Errorf("read returned %v", err)
	}
	if err := broken.Append(context.Background(), []collie.Event{{Type: "A"}}, nil); err == nil || !strings.Contains(err.Error(), "the disk is gone") {
		t.Errorf("append returned %v", err)
	}
}

func TestEventStoreClient_NotTheHandler(t *testing.T) {
	// An answer that is not the handler's, such as a proxy's, is an error by
	// its status.
	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	store := httpstore.NewEventStoreClient(server.URL)

	err := store.Append(context.Background(), []collie.Event{{Type: "A"}}, nil)
	if err == nil || !strings.Contains(err.Error(), "404") {
		t.Errorf("append returned %v", err)
	}
	if _, _, err := store.Read(context.Background(), nil, 0); err == nil || !strings.Contains(err.Error(), "404") {
		t.Errorf("read returned %v", err)
	}
}

// withToken sends every request with a token.
type withToken struct{ token string }

func (c withToken) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+c.token)
	return http.DefaultTransport.RoundTrip(r)
}

func TestEventStoreClient_WithHTTPClient(t *testing.T) {
	handler := httpstore.NewEventStoreHandler(memory.New())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" {
			http.Error(w, "no token", http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	anonymous := httpstore.NewEventStoreClient(server.URL)
	if err := anonymous.Append(context.Background(), []collie.Event{{Type: "A"}}, nil); err == nil || !strings.Contains(err.Error(), "401") {
		t.Errorf("append without a token returned %v", err)
	}

	store := httpstore.NewEventStoreClient(server.URL+"/", httpstore.WithHTTPClient(&http.Client{Transport: withToken{"secret"}}))
	if err := store.Append(context.Background(), []collie.Event{{Type: "A"}}, nil); err != nil {
		t.Fatal(err)
	}
	if events, head := readAll(t, store, nil, 0); len(events) != 1 || head != 1 {
		t.Errorf("%d events and head %d, want 1 and 1", len(events), head)
	}
}
