package collie

import (
	"context"
	"fmt"
	"iter"
	"maps"
	"slices"
)

// AppendMiddleware transforms events before they are persisted. It may write
// into the event's Metadata and Tags, which are the store's own copies. Data is
// shared with the caller: replace it with a new slice, never write into it.
type AppendMiddleware func(ctx context.Context, e *Event) error

// ReadMiddleware transforms events after they are read from the store.
type ReadMiddleware func(ctx context.Context, e *SequencedEvent) error

// MiddlewareStore wraps a Store and applies middleware to events flowing
// through Append and Read.
type MiddlewareStore struct {
	inner  Store
	append []AppendMiddleware
	read   []ReadMiddleware
}

// MiddlewareOption configures a MiddlewareStore.
type MiddlewareOption func(*MiddlewareStore)

// WithAppendMiddleware registers middleware that runs on each event before
// it is persisted. Middleware runs in the order registered.
func WithAppendMiddleware(m ...AppendMiddleware) MiddlewareOption {
	return func(s *MiddlewareStore) { s.append = append(s.append, m...) }
}

// WithReadMiddleware registers middleware that runs on each event after
// it is read from the store. Middleware runs in the order registered.
func WithReadMiddleware(m ...ReadMiddleware) MiddlewareOption {
	return func(s *MiddlewareStore) { s.read = append(s.read, m...) }
}

// NewMiddlewareStore creates a Store that applies middleware around an inner Store.
func NewMiddlewareStore(store Store, opts ...MiddlewareOption) *MiddlewareStore {
	s := &MiddlewareStore{inner: store}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Append runs append middleware on each event, then delegates to the inner store.
func (s *MiddlewareStore) Append(ctx context.Context, events []Event, condition *AppendCondition) error {
	// The middleware works on copies, so the caller's events stay as they were
	// and can be appended again. Metadata and Tags are cloned because middleware
	// writes into them. Data is not: it can be large, and middleware replaces it.
	processed := make([]Event, len(events))
	copy(processed, events)
	for i := range processed {
		processed[i].Metadata = maps.Clone(processed[i].Metadata)
		processed[i].Tags = slices.Clone(processed[i].Tags)
		for _, m := range s.append {
			if err := m(ctx, &processed[i]); err != nil {
				return fmt.Errorf("append middleware: %w", err)
			}
		}
	}
	return s.inner.Append(ctx, processed, condition)
}

func (s *MiddlewareStore) Read(ctx context.Context, query Query, after uint64) (iter.Seq2[SequencedEvent, error], uint64, error) {
	inner, head, err := s.inner.Read(ctx, query, after)
	if err != nil || len(s.read) == 0 {
		return inner, head, err
	}
	return func(yield func(SequencedEvent, error) bool) {
		for e, err := range inner {
			if err != nil {
				if !yield(e, err) {
					return
				}
				continue
			}
			for _, m := range s.read {
				if err = m(ctx, &e); err != nil {
					break
				}
			}
			if !yield(e, err) {
				return
			}
		}
	}, head, nil
}
