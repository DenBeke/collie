package collie_test

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/DenBeke/collie"
	"github.com/DenBeke/collie/memory"
)

func TestMiddlewareStore_PassesHeadAndError(t *testing.T) {
	store := seed(t, 4, "Other", nil)
	noop := func(context.Context, *collie.SequencedEvent) error { return nil }

	wrapped := collie.NewMiddlewareStore(store, collie.WithReadMiddleware(noop))
	if _, head, err := wrapped.Read(context.Background(), nil, 0); err != nil || head != 4 {
		t.Fatalf("head=%d err=%v, want 4 and nil", head, err)
	}

	broken := collie.NewMiddlewareStore(headlessStore{}, collie.WithReadMiddleware(noop))
	if _, _, err := broken.Read(context.Background(), nil, 0); err == nil {
		t.Fatal("expected the head error to pass through")
	}
}

func TestMiddlewareStore_AppendLeavesTheCallersEventsAlone(t *testing.T) {
	rewrite := func(_ context.Context, e *collie.Event) error {
		e.Metadata["added"] = "by middleware"
		delete(e.Metadata, "original")
		e.Tags[0] = collie.NewTag("order", "rewritten")
		e.Tags = append(e.Tags, collie.NewTag("extra", "tag"))
		e.Data = []byte(`{"rewritten":true}`)
		return nil
	}
	store := collie.NewMiddlewareStore(memory.New(), collie.WithAppendMiddleware(rewrite))

	event, err := collie.NewEvent("OrderPlaced", map[string]string{"orderId": "123"}, collie.NewTags("order", "123"))
	if err != nil {
		t.Fatal(err)
	}
	event.Metadata = map[string]string{"original": "value"}
	events := []collie.Event{event}

	wantMetadata := maps.Clone(event.Metadata)
	wantTags := slices.Clone(event.Tags)
	wantData := string(event.Data)

	if err := store.Append(context.Background(), events, nil); err != nil {
		t.Fatal(err)
	}

	if !maps.Equal(events[0].Metadata, wantMetadata) {
		t.Errorf("metadata changed: got %v, want %v", events[0].Metadata, wantMetadata)
	}
	if !slices.Equal(events[0].Tags, wantTags) {
		t.Errorf("tags changed: got %v, want %v", events[0].Tags, wantTags)
	}
	if string(events[0].Data) != wantData {
		t.Errorf("data changed: got %s, want %s", events[0].Data, wantData)
	}
}
