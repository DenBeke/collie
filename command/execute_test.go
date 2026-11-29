package command_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/DenBeke/collie"
	"github.com/DenBeke/collie/attachments"
	"github.com/DenBeke/collie/command"
	"github.com/DenBeke/collie/encryption"
	"github.com/DenBeke/collie/memory"
)

// seed appends n events of the given type and returns the store.
func seed(t *testing.T, n int, eventType string, tags []collie.Tag) *memory.Store {
	t.Helper()
	store := memory.New()
	ctx := context.Background()
	for range n {
		event, err := collie.NewEvent(eventType, nil, tags)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Append(ctx, []collie.Event{event}, nil); err != nil {
			t.Fatal(err)
		}
	}
	return store
}

// countAll returns the number of events in the store (nil query matches all).
func countAll(t *testing.T, store collie.Store) int {
	t.Helper()
	count := 0
	stream, _, err := store.Read(context.Background(), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range stream {
		if err != nil {
			t.Fatal(err)
		}
		count++
	}
	return count
}

func TestExecute_AppendsOnSuccess(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	if _, err := command.Execute(ctx, store, &signUp{Username: "alice"}); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if count := countAll(t, store); count != 1 {
		t.Fatalf("expected 1 event, got %d", count)
	}
}

func TestExecute_AbortsOnDecideError(t *testing.T) {
	ctx := context.Background()
	store := seed(t, 1, "UserSignedUp", collie.NewTags("username", "alice"))

	_, err := command.Execute(ctx, store, &signUp{Username: "alice"})
	if err == nil || !strings.Contains(err.Error(), "already taken") {
		t.Fatalf("expected 'already taken' error, got %v", err)
	}
	// Decide aborted: no new event appended (still just the seeded one).
	if count := countAll(t, store); count != 1 {
		t.Fatalf("expected 1 event (no append on abort), got %d", count)
	}
}

func TestExecute_NoOpWhenNoEvents(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	if _, err := command.Execute(ctx, store, noopCommand{}); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if count := countAll(t, store); count != 0 {
		t.Fatalf("expected 0 events, got %d", count)
	}
}

func TestExecute_UnconditionalWhenNoProjections(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	if _, err := command.Execute(ctx, store, unconditionalCommand{}); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if count := countAll(t, store); count != 1 {
		t.Fatalf("expected 1 event, got %d", count)
	}
}

func TestExecute_RetriesOnConflict(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	cmd := newConflictOnce(store)
	if _, err := command.Execute(ctx, store, cmd, command.WithMaxAttempts(3)); err != nil {
		t.Fatalf("execute with retry: %v", err)
	}
	if cmd.state.attempts != 2 {
		t.Fatalf("expected 2 attempts (1 conflict + 1 success), got %d", cmd.state.attempts)
	}
	// The injected competing event plus the command's own event.
	if count := countAll(t, store); count != 2 {
		t.Fatalf("expected 2 events, got %d", count)
	}
}

func TestExecute_NoRetryByDefault(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	cmd := newConflictOnce(store)
	_, err := command.Execute(ctx, store, cmd) // default: one attempt
	if !errors.Is(err, collie.ErrAppendConditionViolated) {
		t.Fatalf("expected ErrAppendConditionViolated, got %v", err)
	}
	if cmd.state.attempts != 1 {
		t.Fatalf("expected 1 attempt, got %d", cmd.state.attempts)
	}
}

// TestExecute_RetryDecidesFromFreshState is the regression test for
// clone-per-attempt: a command that builds its projection once and caches it
// in a field would, without the per-attempt copy, hand the already-populated
// projection to the retry's decision model — the whole history re-applies onto
// existing state (the count doubles) and Decide falsely hits capacity.
func TestExecute_RetryDecidesFromFreshState(t *testing.T) {
	ctx := context.Background()
	store := seed(t, 1, "Touched", nil)

	cmd := newCachingCommand(store)
	if _, err := command.Execute(ctx, store, cmd, command.WithMaxAttempts(3)); err != nil {
		t.Fatalf("execute with retry: %v", err)
	}
	// The seeded event, the injected competing event, and the command's own.
	if count := countAll(t, store); count != 3 {
		t.Fatalf("expected 3 events, got %d", count)
	}
}

// TestExecute_CallerCommandStaysPristine proves Execute never mutates the
// caller's command: attempts run on shallow copies, so the projection an
// attempt stashed never appears on the original.
func TestExecute_CallerCommandStaysPristine(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	cmd := newCachingCommand(store)
	if _, err := command.Execute(ctx, store, cmd, command.WithMaxAttempts(3)); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if cmd.seen != nil {
		t.Fatal("expected the caller's command untouched: stashed projection must stay nil")
	}
	if cmd.state.attempts != 2 {
		t.Fatalf("expected shared pointer state to survive copies (2 attempts), got %d", cmd.state.attempts)
	}
}

// errUsernameTaken is a domain sentinel a command wraps into its Decide error,
// proving application error types survive the trip through Execute.
var errUsernameTaken = errors.New("username taken")

// rejectingCommand always rejects with a wrapped domain sentinel.
type rejectingCommand struct{}

func (rejectingCommand) Projections(context.Context) ([]collie.Projection, error) {
	return nil, nil
}
func (rejectingCommand) Decide(context.Context) ([]collie.Event, error) {
	return nil, fmt.Errorf("%w: %q", errUsernameTaken, "alice")
}

// TestExecute_DecisionErrorClassification proves the error taxonomy on domain
// rejections: errors.Is matches ErrCommandRejected, the message is the domain
// message unchanged, and application sentinels wrapped by Decide stay reachable.
func TestExecute_DecisionErrorClassification(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	_, err := command.Execute(ctx, store, rejectingCommand{})
	if err == nil {
		t.Fatal("expected a rejection")
	}
	if !errors.Is(err, command.ErrCommandRejected) {
		t.Fatalf("expected errors.Is(err, ErrCommandRejected), got %v", err)
	}
	if err.Error() != `username taken: "alice"` {
		t.Fatalf("expected the domain message unchanged, got %q", err.Error())
	}
	if !errors.Is(err, errUsernameTaken) {
		t.Fatalf("expected the domain sentinel to be reachable, got %v", err)
	}
	var decision *command.DecisionError
	if !errors.As(err, &decision) || decision.Err.Error() != `username taken: "alice"` {
		t.Fatalf("expected errors.As to yield the DecisionError, got %v", err)
	}
	if countAll(t, store) != 0 {
		t.Fatal("expected no events appended on rejection")
	}
}

// TestExecute_ConflictIsNotADecisionError proves the two 4xx-ish classes stay
// distinct: an exhausted optimistic retry matches ErrAppendConditionViolated
// but not ErrCommandRejected.
func TestExecute_ConflictIsNotADecisionError(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	_, err := command.Execute(ctx, store, newConflictOnce(store)) // one attempt: conflict surfaces
	if !errors.Is(err, collie.ErrAppendConditionViolated) {
		t.Fatalf("expected ErrAppendConditionViolated, got %v", err)
	}
	if errors.Is(err, command.ErrCommandRejected) {
		t.Fatalf("conflict must not classify as a command rejection: %v", err)
	}
}

func TestExecute_ReturnsTheAppendedEvents(t *testing.T) {
	events, err := command.Execute(context.Background(), memory.New(), &signUp{Username: "alice"})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	event := events[0]
	if event.Type != "UserSignedUp" || string(event.Data) != `"alice"` || event.TagValues("username")[0] != "alice" {
		t.Fatalf("expected the decided event, got %+v", event)
	}
}

// The first attempt decides number 1 and loses to a competing event, so the
// events that come back are the second attempt's: number 2.
func TestExecute_ReturnsTheLastAttemptsEvents(t *testing.T) {
	store := memory.New()
	raced := false

	events, err := command.Execute(context.Background(), store, &takeNumber{store: store, raced: &raced},
		command.WithMaxAttempts(2))
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(events) != 1 || string(events[0].Data) != "2" {
		t.Fatalf("expected the second attempt's event with number 2, got %v", events)
	}
}

func TestExecute_ReturnsNoEventsOnNoOpOrError(t *testing.T) {
	ctx := context.Background()
	store := memory.New()

	failingPrepare := newPreparingCommand(store)
	failingPrepare.prepareErr = errors.New("llm unavailable")

	for name, cmd := range map[string]command.Command{
		"no-op":          noopCommand{},
		"rejection":      rejectingCommand{},
		"access denied":  &gatedCommand{state: &gateState{}, deny: errNotYours},
		"failed prepare": failingPrepare,
		"failed append":  newConflictOnce(store),
	} {
		events, err := command.Execute(ctx, store, cmd)
		if name != "no-op" && err == nil {
			t.Errorf("%s: expected an error", name)
		}
		if events != nil {
			t.Errorf("%s: expected no events, got %v", name, events)
		}
	}
}

// The events come back as Decide returned them: the encryption and attachments
// middleware change what the store holds, not what the caller gets.
func TestExecute_ReturnsEventsUntouchedByMiddleware(t *testing.T) {
	ctx := context.Background()
	raw := memory.New()
	att := attachments.NewAttachmentMiddleware(attachments.NewMemoryBlobStore())
	enc := encryption.NewEventEncryptor(encryption.NewMemoryKeyStore())
	store := collie.NewMiddlewareStore(raw, collie.WithAppendMiddleware(att.OnAppend, enc.OnAppend))

	events, err := command.Execute(ctx, store, uploadDocument{})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	returned := events[0]
	if !strings.Contains(string(returned.Data), "report.pdf") || !strings.Contains(string(returned.Data), "the-content") {
		t.Fatalf("expected the plain payload back, got %s", returned.Data)
	}
	if _, moved := returned.Metadata[attachments.MappingMetadataKey]; moved {
		t.Fatalf("expected the caller's metadata untouched, got %v", returned.Metadata)
	}

	stream, _, err := raw.Read(ctx, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for stored, err := range stream {
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(stored.Data), "report.pdf") || strings.Contains(string(stored.Data), "the-content") {
			t.Fatalf("expected the store to hold encrypted data without the attachment, got %s", stored.Data)
		}
	}
}

// --- test commands ---

// takeNumber decides the next number from the Numbered events it read. On its
// first attempt a competing event takes that number first.
type takeNumber struct {
	store collie.Store
	raced *bool
	taken collie.DefaultProjection[int]
}

var numbered = collie.NewTags("numbered", "all")

func (cmd *takeNumber) Projections(context.Context) ([]collie.Projection, error) {
	cmd.taken = collie.DefaultProjection[int]{
		Query: collie.QueryItem{Types: []string{"Numbered"}, Tags: numbered},
		Handlers: map[string]collie.HandleFunc[int]{
			"Numbered": func(taken int, _ collie.SequencedEvent) (int, error) { return taken + 1, nil },
		},
	}
	return []collie.Projection{&cmd.taken}, nil
}

func (cmd *takeNumber) Decide(ctx context.Context) ([]collie.Event, error) {
	event, err := collie.NewEvent("Numbered", cmd.taken.State+1, numbered)
	if err != nil {
		return nil, err
	}
	if !*cmd.raced {
		*cmd.raced = true
		if err := cmd.store.Append(ctx, []collie.Event{event}, nil); err != nil {
			return nil, err
		}
	}
	return []collie.Event{event}, nil
}

// uploadDocument appends one event with an encrypted payload and an attachment.
type uploadDocument struct{}

func (uploadDocument) Projections(context.Context) ([]collie.Projection, error) { return nil, nil }
func (uploadDocument) Decide(context.Context) ([]collie.Event, error) {
	event, err := collie.NewEvent("DocumentUploaded",
		map[string]string{"name": "report.pdf", "content": "the-content"},
		collie.NewTags("user", "u1"),
		encryption.WithEncryptionKeys("user"),
		attachments.WithAttachments("content"),
	)
	if err != nil {
		return nil, err
	}
	return []collie.Event{event}, nil
}

// noopCommand declares nothing and decides nothing.
type noopCommand struct{}

func (noopCommand) Projections(context.Context) ([]collie.Projection, error) { return nil, nil }
func (noopCommand) Decide(context.Context) ([]collie.Event, error)           { return nil, nil }

// unconditionalCommand declares no projections and always appends one event.
type unconditionalCommand struct{}

func (unconditionalCommand) Projections(context.Context) ([]collie.Projection, error) {
	return nil, nil
}
func (unconditionalCommand) Decide(context.Context) ([]collie.Event, error) {
	event, err := collie.NewEvent("Pinged", nil, nil)
	if err != nil {
		return nil, fmt.Errorf("could not create Pinged event: %w", err)
	}
	return []collie.Event{event}, nil
}

// conflictOnce forces exactly one append-condition conflict: on the first attempt
// it slips a competing event into the store after the decision model is built
// (in Decide), so Execute's guarded append fails; the retry then succeeds.
// Execute runs each attempt on a shallow copy of the command, so cross-attempt
// bookkeeping lives behind a pointer field the copies share — the documented
// way to carry state across attempts.
// touched is the boundary every Touched event in these tests belongs to. The
// commands below decide on all of them, and a condition needs a tag to be
// keyable, so the events carry a constant one.
var touched = collie.NewTags("touched", "all")

type conflictState struct {
	attempts int
	injected bool
}

type conflictOnce struct {
	store collie.Store
	state *conflictState
}

func newConflictOnce(store collie.Store) *conflictOnce {
	return &conflictOnce{store: store, state: &conflictState{}}
}

func (cmd *conflictOnce) Projections(context.Context) ([]collie.Projection, error) {
	cmd.state.attempts++
	return []collie.Projection{
		&collie.DefaultProjection[int]{
			Query: collie.QueryItem{Types: []string{"Touched"}, Tags: touched},
			Handlers: map[string]collie.HandleFunc[int]{
				"Touched": func(seen int, _ collie.SequencedEvent) (int, error) { return seen + 1, nil },
			},
		},
	}, nil
}

func (cmd *conflictOnce) Decide(ctx context.Context) ([]collie.Event, error) {
	if !cmd.state.injected {
		cmd.state.injected = true
		competing, err := collie.NewEvent("Touched", nil, touched)
		if err != nil {
			return nil, fmt.Errorf("could not create competing event: %w", err)
		}
		if err := cmd.store.Append(ctx, []collie.Event{competing}, nil); err != nil {
			return nil, fmt.Errorf("could not append competing event: %w", err)
		}
	}
	event, err := collie.NewEvent("Touched", nil, touched)
	if err != nil {
		return nil, fmt.Errorf("could not create Touched event: %w", err)
	}
	return []collie.Event{event}, nil
}

// cachingCommand builds its projection once and stashes it in a field, reading
// it in Decide — the pattern the per-attempt copy makes safe. Like conflictOnce
// it injects one competing event in Decide to force a retry, and it rejects
// when the count reaches capacity — which a doubled count would falsely hit.
type cachingCommand struct {
	store collie.Store
	state *conflictState
	seen  *collie.DefaultProjection[int]
}

func newCachingCommand(store collie.Store) *cachingCommand {
	return &cachingCommand{store: store, state: &conflictState{}}
}

func (cmd *cachingCommand) Projections(context.Context) ([]collie.Projection, error) {
	cmd.state.attempts++
	if cmd.seen == nil {
		cmd.seen = &collie.DefaultProjection[int]{
			Query: collie.QueryItem{Tags: touched},
			Handlers: map[string]collie.HandleFunc[int]{
				"Touched": func(seen int, _ collie.SequencedEvent) (int, error) { return seen + 1, nil },
			},
		}
	}
	return []collie.Projection{cmd.seen}, nil
}

func (cmd *cachingCommand) Decide(ctx context.Context) ([]collie.Event, error) {
	if cmd.seen.State >= 3 {
		return nil, fmt.Errorf("capacity reached: %d touched", cmd.seen.State)
	}
	if !cmd.state.injected {
		cmd.state.injected = true
		competing, err := collie.NewEvent("Touched", nil, touched)
		if err != nil {
			return nil, fmt.Errorf("could not create competing event: %w", err)
		}
		if err := cmd.store.Append(ctx, []collie.Event{competing}, nil); err != nil {
			return nil, fmt.Errorf("could not append competing event: %w", err)
		}
	}
	event, err := collie.NewEvent("Touched", nil, touched)
	if err != nil {
		return nil, fmt.Errorf("could not create Touched event: %w", err)
	}
	return []collie.Event{event}, nil
}
