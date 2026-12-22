// Package filestore provides an event store that keeps its events in one local
// file, as newline-delimited JSON: one event per line, readable with any text
// tool. It is meant for one process and a log of up to a few million events;
// see the README for what that costs.
package filestore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"os"
	"sync"

	"github.com/DenBeke/collie"
)

// ErrLocked is returned by Open when another store has the file open, in this
// process or in another one.
var ErrLocked = errors.New("the event file is in use by another store")

// Store is an event store in one append-only file. Appends run one at a time
// and are on disk when Append returns; an event is readable from that moment.
// An index of the tags and types is kept in memory and rebuilt from the file by
// Open.
type Store struct {
	file       *os.File
	globalLock bool

	// appendMu lets one Append at a time check its condition and write.
	appendMu sync.Mutex
	// failed is set when a failed append could not be taken out of the file
	// again. Guarded by appendMu.
	failed error

	// mu guards index. Only Append changes the index, holding appendMu as well.
	mu    sync.RWMutex
	index *index
}

// Option configures a Store.
type Option func(*Store)

// WithGlobalLock makes Append take any condition, as the memory and PostgreSQL
// stores do WithGlobalLock. Without it a condition must be keyable, or Append
// returns collie.ErrUnkeyableCondition. Appends run one at a time either way:
// the option only decides which conditions are taken, so that code written
// against this store is not refused by another.
func WithGlobalLock() Option {
	return func(s *Store) { s.globalLock = true }
}

// Open opens the event file at path, creating it if it does not exist, and
// reads it completely to build the index. The file belongs to the store until
// Close: a second Open of the same file returns ErrLocked.
//
// A file that ends in a line or an append that was not written completely,
// after a crash, is cut back to its last whole append: those events were never
// confirmed to their writer. Any other line that is not an event makes Open
// fail and leaves the file as it is.
func Open(path string, opts ...Option) (*Store, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("could not open the event file: %w", err)
	}
	s := &Store{file: file}
	for _, opt := range opts {
		opt(s)
	}
	if err := s.load(); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("could not open the event file %s: %w", path, err)
	}
	return s, nil
}

// Close releases the file. The store cannot be used afterwards.
func (s *Store) Close() error {
	s.appendMu.Lock()
	defer s.appendMu.Unlock()
	return s.file.Close()
}

// load locks the file, builds the index from its lines and cuts off an
// incomplete end.
func (s *Store) load() error {
	if err := lock(s.file); err != nil {
		return err
	}
	ix, read, err := buildIndex(s.file)
	if err != nil {
		return err
	}
	if read > ix.size() {
		// What follows the last whole append was never confirmed to its writer.
		err := s.file.Truncate(ix.size())
		if err == nil {
			err = s.file.Sync()
		}
		if err != nil {
			return fmt.Errorf("could not cut off an incomplete append: %w", err)
		}
	}
	s.index = ix
	return nil
}

func (s *Store) Read(ctx context.Context, query collie.Query, after uint64) (iter.Seq2[collie.SequencedEvent, error], uint64, error) {
	events, head := s.read(ctx, query, after)
	return events, head, nil
}

// read returns the events matching query after the given sequence number, up to
// the head it returns: the log as it was when read was called.
func (s *Store) read(ctx context.Context, query collie.Query, after uint64) (iter.Seq2[collie.SequencedEvent, error], uint64) {
	s.mu.RLock()
	offsets := s.index.offsets
	candidates := s.index.candidates(query, after)
	s.mu.RUnlock()

	return func(yield func(collie.SequencedEvent, error) bool) {
		for seq := range candidates {
			if err := ctx.Err(); err != nil {
				yield(collie.SequencedEvent{}, err)
				return
			}
			e, err := s.eventAt(offsets[seq-1], offsets[seq])
			if err != nil {
				yield(collie.SequencedEvent{}, fmt.Errorf("could not read event %d: %w", seq, err))
				return
			}
			// The index only narrows the search; the query decides.
			if query.Matches(e) && !yield(e, nil) {
				return
			}
		}
	}, uint64(len(offsets) - 1)
}

// eventAt reads the event whose line runs from start to end in the file.
func (s *Store) eventAt(start, end int64) (collie.SequencedEvent, error) {
	buf := make([]byte, end-start)
	if _, err := s.file.ReadAt(buf, start); err != nil {
		return collie.SequencedEvent{}, err
	}
	var l line
	if err := json.Unmarshal(buf, &l); err != nil {
		return collie.SequencedEvent{}, err
	}
	return l.event(), nil
}

func (s *Store) Append(ctx context.Context, events []collie.Event, condition *collie.AppendCondition) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.appendMu.Lock()
	defer s.appendMu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if err := s.check(ctx, condition); err != nil {
		return err
	}
	if len(events) == 0 {
		return nil
	}

	// No other Append runs, so the index does not change under this one.
	lines, lengths, err := encodeLines(events, s.index.head())
	if err != nil {
		return err
	}
	if err := s.write(lines); err != nil {
		return err
	}

	// Readable only now, when the events are on disk.
	s.mu.Lock()
	for i, e := range events {
		s.index.add(e.Type, e.Tags, lengths[i])
	}
	s.mu.Unlock()
	return nil
}

// check returns an error when the store does not take the condition, or when
// an event in the log violates it.
func (s *Store) check(ctx context.Context, condition *collie.AppendCondition) error {
	if condition == nil {
		return nil
	}
	if !s.globalLock && !condition.Keyable() {
		return collie.ErrUnkeyableCondition
	}
	matching, _ := s.read(ctx, condition.Query, condition.After)
	for _, err := range matching {
		if err != nil {
			return fmt.Errorf("could not check the append condition: %w", err)
		}
		return collie.ErrAppendConditionViolated
	}
	return nil
}

// write puts the lines at the end of the file and syncs them to disk.
func (s *Store) write(lines []byte) error {
	_, err := s.file.Write(lines)
	if err == nil {
		err = s.file.Sync()
	}
	if err == nil {
		return nil
	}
	// Take back what was written, so that the file ends where the index does.
	// If that fails too, the next append would land behind lines the index
	// does not know, so the store takes no more appends.
	if truncateErr := s.file.Truncate(s.index.size()); truncateErr != nil {
		s.failed = fmt.Errorf("the event file no longer matches its index after a failed append; reopen the store: %w", errors.Join(err, truncateErr))
		return s.failed
	}
	return fmt.Errorf("could not write to the event file: %w", err)
}
