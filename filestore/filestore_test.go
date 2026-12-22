package filestore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DenBeke/collie"
	"github.com/DenBeke/collie/filestore"
)

func open(t *testing.T, path string, opts ...filestore.Option) *filestore.Store {
	t.Helper()
	store, err := filestore.Open(path, opts...)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func newStore(t *testing.T, opts ...filestore.Option) *filestore.Store {
	t.Helper()
	return open(t, filepath.Join(t.TempDir(), "events.ndjson"), opts...)
}

func event(t *testing.T, eventType string, tags ...string) collie.Event {
	t.Helper()
	e, err := collie.NewEvent(eventType, nil, collie.NewTags(tags...))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func mustAppend(t *testing.T, store *filestore.Store, events ...collie.Event) {
	t.Helper()
	if err := store.Append(context.Background(), events, nil); err != nil {
		t.Fatalf("append: %v", err)
	}
}

func readAll(t *testing.T, store *filestore.Store, query collie.Query, after uint64) []collie.SequencedEvent {
	t.Helper()
	stream, _, err := store.Read(context.Background(), query, after)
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
	return events
}

func sequenceNumbers(events []collie.SequencedEvent) []uint64 {
	var numbers []uint64
	for _, e := range events {
		numbers = append(numbers, e.SequenceNumber)
	}
	return numbers
}

func TestAppendAndRead(t *testing.T) {
	store := newStore(t)
	before := time.Now()

	alice, err := collie.NewEvent("UserSignedUp", map[string]string{"name": "alice"}, collie.NewTags("username", "alice"))
	if err != nil {
		t.Fatal(err)
	}
	alice.Actor, alice.Cause, alice.Metadata = "user:1", "request:7", map[string]string{"key": "k1"}
	mustAppend(t, store, alice, event(t, "UserSignedUp", "username", "bob"))

	events := readAll(t, store, nil, 0)
	if got := sequenceNumbers(events); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("sequence numbers %v, want [1 2]", got)
	}
	got := events[0]
	if got.Type != "UserSignedUp" || string(got.Data) != `{"name":"alice"}` || !slices.Equal(got.Tags, alice.Tags) {
		t.Errorf("event came back as %+v", got)
	}
	if got.Actor != "user:1" || got.Cause != "request:7" || got.Metadata["key"] != "k1" {
		t.Errorf("envelope came back as actor=%q cause=%q metadata=%v", got.Actor, got.Cause, got.Metadata)
	}
	if got.RecordedAt.Before(before.Truncate(time.Second)) || !got.RecordedAt.Equal(events[1].RecordedAt) {
		t.Errorf("recorded at %v and %v, want one moment of acceptance for the append", got.RecordedAt, events[1].RecordedAt)
	}
}

func TestRead_Queries(t *testing.T) {
	store := newStore(t)
	mustAppend(t, store,
		event(t, "UserSignedUp", "username", "alice", "tenant", "t1"), // 1
		event(t, "UserSignedUp", "username", "bob", "tenant", "t2"),   // 2
		event(t, "UserRenamed", "username", "alice", "tenant", "t1"),  // 3
		event(t, "Transferred", "account", "A", "account", "B"),       // 4
		event(t, "Transferred", "account", "C", "account", "C"),       // 5
		event(t, "Other"), // 6
	)

	tests := []struct {
		name  string
		query collie.Query
		after uint64
		want  []uint64
	}{
		{"everything", nil, 0, []uint64{1, 2, 3, 4, 5, 6}},
		{"after", nil, 4, []uint64{5, 6}},
		{"after the head", nil, 6, nil},
		{"one tag", collie.Query{{Tags: collie.NewTags("tenant", "t1")}}, 0, []uint64{1, 3}},
		{"one tag, after", collie.Query{{Tags: collie.NewTags("tenant", "t1")}}, 1, []uint64{3}},
		{"an unknown tag", collie.Query{{Tags: collie.NewTags("tenant", "t9")}}, 0, nil},
		{"one type", collie.Query{{Types: []string{"UserSignedUp"}}}, 0, []uint64{1, 2}},
		{"two types", collie.Query{{Types: []string{"Other", "UserRenamed"}}}, 0, []uint64{3, 6}},
		{"type and tag", collie.Query{{Types: []string{"UserRenamed"}, Tags: collie.NewTags("username", "alice")}}, 0, []uint64{3}},
		{"two tags", collie.Query{{Tags: collie.NewTags("tenant", "t1", "username", "alice")}}, 0, []uint64{1, 3}},
		{"two tags no event has both", collie.Query{{Tags: collie.NewTags("tenant", "t2", "username", "alice")}}, 0, nil},
		{"one key, two values", collie.Query{{Tags: collie.NewTags("account", "A", "account", "B")}}, 0, []uint64{4}},
		{"one key, values of two events", collie.Query{{Tags: collie.NewTags("account", "A", "account", "C")}}, 0, nil},
		{"the same tag twice on an event", collie.Query{{Tags: collie.NewTags("account", "C")}}, 0, []uint64{5}},
		{"two items, an event matching both comes once", collie.Query{
			{Tags: collie.NewTags("username", "alice")},
			{Types: []string{"UserSignedUp"}},
		}, 0, []uint64{1, 2, 3}},
		{"an item without type or tag matches everything", collie.Query{
			{Tags: collie.NewTags("username", "alice")},
			{},
		}, 3, []uint64{4, 5, 6}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := sequenceNumbers(readAll(t, store, tt.query, tt.after)); !slices.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRead_Head(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()

	_, head, err := store.Read(ctx, nil, 0)
	if err != nil || head != 0 {
		t.Fatalf("empty log: head=%d err=%v, want 0 and nil", head, err)
	}

	mustAppend(t, store, event(t, "Other"), event(t, "Other"))
	events, head, err := store.Read(ctx, collie.Query{{Types: []string{"Wanted"}}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if head != 2 {
		t.Fatalf("head=%d, want 2 even though nothing matches", head)
	}

	// Appended after Read: above the head, and not part of what Read returned.
	mustAppend(t, store, event(t, "Wanted"))
	for e, err := range events {
		t.Fatalf("got event %d (err %v) from a read taken before it was appended", e.SequenceNumber, err)
	}
}

func TestAppendCondition(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	mustAppend(t, store, event(t, "Transferred", "account", "A", "account", "B"))

	touching := func(account string, after uint64) *collie.AppendCondition {
		return &collie.AppendCondition{
			Query: collie.Query{{Types: []string{"Transferred"}, Tags: collie.NewTags("account", account)}},
			After: after,
		}
	}
	next := []collie.Event{event(t, "Transferred", "account", "A", "account", "C")}

	for _, account := range []string{"A", "B"} {
		if err := store.Append(ctx, next, touching(account, 0)); !errors.Is(err, collie.ErrAppendConditionViolated) {
			t.Fatalf("account %s was touched after 0: got %v, want ErrAppendConditionViolated", account, err)
		}
	}
	if got := len(readAll(t, store, nil, 0)); got != 1 {
		t.Fatalf("%d events after refused appends, want 1", got)
	}

	if err := store.Append(ctx, next, touching("A", 1)); err != nil {
		t.Fatalf("nothing touched account A after 1: %v", err)
	}
	if err := store.Append(ctx, next, touching("D", 0)); err != nil {
		t.Fatalf("nothing ever touched account D: %v", err)
	}
	// Another type on the same tag is outside the condition.
	if err := store.Append(ctx, next, &collie.AppendCondition{
		Query: collie.Query{{Types: []string{"AccountClosed"}, Tags: collie.NewTags("account", "A")}},
	}); err != nil {
		t.Fatalf("no AccountClosed for account A: %v", err)
	}
}

// Without a tag the condition is not keyable. The default store refuses it, as
// the memory and PostgreSQL stores do by default; WithGlobalLock takes it, as
// there.
func TestAppend_UnkeyableCondition(t *testing.T) {
	ctx := context.Background()
	other := []collie.Event{event(t, "Other")}
	byType := &collie.AppendCondition{Query: collie.Query{{Types: []string{"Other"}}}}

	if err := newStore(t).Append(ctx, other, byType); !errors.Is(err, collie.ErrUnkeyableCondition) {
		t.Fatalf("default store: got %v, want ErrUnkeyableCondition", err)
	}

	store := newStore(t, filestore.WithGlobalLock())
	if err := store.Append(ctx, other, byType); err != nil {
		t.Fatalf("WithGlobalLock: %v", err)
	}
	if err := store.Append(ctx, other, byType); !errors.Is(err, collie.ErrAppendConditionViolated) {
		t.Fatalf("WithGlobalLock, an Other exists: got %v, want ErrAppendConditionViolated", err)
	}
	// An empty query matches every event.
	if err := store.Append(ctx, other, &collie.AppendCondition{After: 0}); !errors.Is(err, collie.ErrAppendConditionViolated) {
		t.Fatalf("WithGlobalLock, match-all after 0: got %v, want ErrAppendConditionViolated", err)
	}
	if err := store.Append(ctx, other, &collie.AppendCondition{After: 1}); err != nil {
		t.Fatalf("WithGlobalLock, match-all after the head: %v", err)
	}
}

func TestAppend_ConcurrentOnOneBoundary(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	condition := &collie.AppendCondition{
		Query: collie.Query{{Types: []string{"UserSignedUp"}, Tags: collie.NewTags("username", "alice")}},
	}
	signUp := []collie.Event{event(t, "UserSignedUp", "username", "alice")}

	const writers = 10
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() { errs <- store.Append(ctx, signUp, condition) })
	}
	wg.Wait()
	close(errs)

	succeeded := 0
	for err := range errs {
		if err == nil {
			succeeded++
		} else if !errors.Is(err, collie.ErrAppendConditionViolated) {
			t.Errorf("unexpected error: %v", err)
		}
	}
	if succeeded != 1 {
		t.Fatalf("%d appends succeeded, want exactly 1", succeeded)
	}
	if got := len(readAll(t, store, nil, 0)); got != 1 {
		t.Fatalf("%d events in the log, want 1", got)
	}
}

func TestOpen_KeepsTheLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.ndjson")
	store := open(t, path)
	mustAppend(t, store, event(t, "UserSignedUp", "username", "alice"), event(t, "Other"))
	before := readAll(t, store, nil, 0)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store = open(t, path)
	after := readAll(t, store, nil, 0)
	if fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("after reopening:\n got %v\nwant %v", after, before)
	}

	// The index is back as well: the condition sees the event from before.
	signUp := []collie.Event{event(t, "UserSignedUp", "username", "alice")}
	err := store.Append(context.Background(), signUp, &collie.AppendCondition{
		Query: collie.Query{{Types: []string{"UserSignedUp"}, Tags: collie.NewTags("username", "alice")}},
	})
	if !errors.Is(err, collie.ErrAppendConditionViolated) {
		t.Fatalf("got %v, want ErrAppendConditionViolated", err)
	}
	mustAppend(t, store, signUp...)
	if got := sequenceNumbers(readAll(t, store, collie.Query{{Tags: collie.NewTags("username", "alice")}}, 0)); !slices.Equal(got, []uint64{1, 3}) {
		t.Fatalf("alice's events are %v, want [1 3]", got)
	}
}

func TestOpen_Locked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.ndjson")
	store := open(t, path)

	if _, err := filestore.Open(path); !errors.Is(err, filestore.ErrLocked) {
		t.Fatalf("second open: got %v, want ErrLocked", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	open(t, path)
}

// A crash can leave the file ending in half a line, or in the first lines of an
// append of several events. Neither was confirmed to its writer, so Open cuts
// the file back to its last whole append.
func TestOpen_CutsOffAnIncompleteAppend(t *testing.T) {
	tests := []struct {
		name string
		// cut returns how much of the three-event file a crash left behind.
		cut func(lines [][]byte) []byte
	}{
		{"half a line", func(lines [][]byte) []byte {
			return slices.Concat(lines[0], lines[1][:len(lines[1])/2])
		}},
		{"a line without its line end", func(lines [][]byte) []byte {
			return slices.Concat(lines[0], lines[1], bytes.TrimSuffix(lines[2], []byte("\n")))
		}},
		{"the first event of an append of two", func(lines [][]byte) []byte {
			return slices.Concat(lines[0], lines[1])
		}},
		{"and half of its second event", func(lines [][]byte) []byte {
			return slices.Concat(lines[0], lines[1], lines[2][:len(lines[2])/2])
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "events.ndjson")
			store := open(t, path)
			mustAppend(t, store, event(t, "First"))
			mustAppend(t, store, event(t, "Second"), event(t, "Third"))
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			whole, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			lines := bytes.SplitAfter(whole, []byte("\n"))
			if err := os.WriteFile(path, tt.cut(lines), 0o600); err != nil {
				t.Fatal(err)
			}

			store = open(t, path)
			if got := sequenceNumbers(readAll(t, store, nil, 0)); !slices.Equal(got, []uint64{1}) {
				t.Fatalf("events %v after reopening, want [1]", got)
			}
			mustAppend(t, store, event(t, "Fourth"))
			events := readAll(t, store, nil, 0)
			if len(events) != 2 || events[1].SequenceNumber != 2 || events[1].Type != "Fourth" {
				t.Fatalf("after the next append: %v", events)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			open(t, path)
		})
	}
}

// A line that is not an event is no crash damage unless it is the end of the
// file. Open refuses the file and does not touch it.
func TestOpen_RefusesADamagedFile(t *testing.T) {
	tests := []struct {
		name   string
		damage func(lines [][]byte) []byte
		want   string
	}{
		{"a line that is not JSON", func(lines [][]byte) []byte {
			return slices.Concat(lines[0], []byte("not an event\n"), lines[1])
		}, "line 2 is not an event"},
		{"a missing line", func(lines [][]byte) []byte {
			return lines[1]
		}, "line 1 has seq 2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "events.ndjson")
			store := open(t, path)
			mustAppend(t, store, event(t, "First"))
			mustAppend(t, store, event(t, "Second"))
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			whole, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			damaged := tt.damage(bytes.SplitAfter(whole, []byte("\n")))
			if err := os.WriteFile(path, damaged, 0o600); err != nil {
				t.Fatal(err)
			}

			_, err = filestore.Open(path)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want an error with %q", err, tt.want)
			}
			if after, _ := os.ReadFile(path); !bytes.Equal(after, damaged) {
				t.Fatal("a refused file was changed")
			}
		})
	}
}

// Data comes back byte for byte, whatever it is. Compact JSON, which is what
// NewEvent makes, stands in the file as it is, so that the file reads as JSON
// all the way down.
func TestData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.ndjson")
	store := open(t, path)

	payloads := [][]byte{
		[]byte(`{"name":"<alice> & bob","note":"line one\nline two"}`),
		[]byte("{\n  \"name\": \"alice\"\n}"),
		{0x00, 0xff, '\n', 0x10},
		nil,
		[]byte(`null`),
	}
	for _, data := range payloads {
		mustAppend(t, store, collie.Event{Type: "Payload", Data: data})
	}

	check := func(store *filestore.Store) {
		t.Helper()
		events := readAll(t, store, nil, 0)
		if len(events) != len(payloads) {
			t.Fatalf("%d events, want %d", len(events), len(payloads))
		}
		for i, e := range events {
			if !bytes.Equal(e.Data, payloads[i]) {
				t.Errorf("payload %d came back as %q, want %q", i, e.Data, payloads[i])
			}
		}
	}
	check(store)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	check(open(t, path))

	file, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(file), "\n"), "\n")
	if len(lines) != len(payloads) {
		t.Fatalf("%d lines for %d events:\n%s", len(lines), len(payloads), file)
	}
	if want := `"type":"Payload","data":{"name":"<alice> & bob","note":"line one\nline two"}}`; !strings.HasSuffix(lines[0], want) {
		t.Errorf("first line is\n%s\nwant it to end in\n%s", lines[0], want)
	}
	if !strings.HasPrefix(lines[0], `{"seq":1,"recorded_at":"`) {
		t.Errorf("first line is\n%s", lines[0])
	}
}
