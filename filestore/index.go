package filestore

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"
	"sort"

	"github.com/DenBeke/collie"
)

// index says where each event is in the file and which events carry a tag or
// have a type. It is built from the file at Open and lives in memory only.
//
// Every slice only ever grows at its end, so a reader may take one under the
// store's lock and go on reading it after the lock is released.
type index struct {
	// offsets[n] is where event n+1 starts, and offsets[n+1] where it ends.
	offsets []int64
	// The sequence numbers of the events with a tag or a type, ascending.
	tags  map[collie.Tag][]uint64
	types map[string][]uint64
}

func newIndex() *index {
	return &index{
		offsets: []int64{0},
		tags:    make(map[collie.Tag][]uint64),
		types:   make(map[string][]uint64),
	}
}

// head is the last sequence number in the index.
func (ix *index) head() uint64 {
	return uint64(len(ix.offsets) - 1)
}

// size is where the last indexed event ends in the file.
func (ix *index) size() int64 {
	return ix.offsets[len(ix.offsets)-1]
}

// add indexes the next event, which takes length bytes in the file.
func (ix *index) add(eventType string, tags []collie.Tag, length int) {
	ix.offsets = append(ix.offsets, ix.size()+int64(length))
	seq := ix.head()
	ix.types[eventType] = append(ix.types[eventType], seq)
	for _, tag := range tags {
		list := ix.tags[tag]
		// An event may carry the same tag twice.
		if len(list) > 0 && list[len(list)-1] == seq {
			continue
		}
		ix.tags[tag] = append(list, seq)
	}
}

// buildIndex indexes the events in file, and returns how many bytes it read.
// Lines after the last whole append are read but not indexed: the file is whole
// up to the index's size.
func buildIndex(file io.Reader) (ix *index, read int64, err error) {
	type indexed struct {
		Seq  uint64       `json:"seq"`
		Type string       `json:"type"`
		Tags []collie.Tag `json:"tags"`
		More bool         `json:"more"`

		length int
	}
	ix = newIndex()
	reader := bufio.NewReaderSize(file, 1<<20)
	var buf []byte
	// The lines of an append whose last line has not been read yet.
	var pending []indexed
	for number := uint64(1); ; number++ {
		buf, err = readLine(reader, buf[:0])
		read += int64(len(buf))
		if errors.Is(err, io.EOF) {
			// What is left has no line end: a write that was cut short.
			return ix, read, nil
		}
		if err != nil {
			return nil, 0, err
		}
		l := indexed{length: len(buf)}
		if err := json.Unmarshal(buf, &l); err != nil {
			return nil, 0, fmt.Errorf("line %d is not an event: %w", number, err)
		}
		if l.Seq != number {
			return nil, 0, fmt.Errorf("line %d has seq %d: every line must have its line number as seq", number, l.Seq)
		}
		pending = append(pending, l)
		if l.More {
			continue
		}
		for _, p := range pending {
			ix.add(p.Type, p.Tags, p.length)
		}
		pending = pending[:0]
	}
}

// readLine appends the next line of reader to buf, line end included. At the
// end of the file it returns io.EOF, with what was left after the last line end.
func readLine(reader *bufio.Reader, buf []byte) ([]byte, error) {
	for {
		part, err := reader.ReadSlice('\n')
		buf = append(buf, part...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return buf, err
		}
	}
}

// candidates returns, in ascending order, the sequence numbers after `after`
// of every event that can match query. It narrows the search and does not
// decide: an item with several tags is looked up by its rarest tag alone, so
// the caller still checks each event against the query.
func (ix *index) candidates(query collie.Query, after uint64) iter.Seq[uint64] {
	head := ix.head()
	if after >= head {
		return func(func(uint64) bool) {}
	}
	everything := func(yield func(uint64) bool) {
		for seq := after + 1; seq <= head; seq++ {
			if !yield(seq) {
				return
			}
		}
	}
	if len(query) == 0 {
		return everything
	}

	var lists [][]uint64
	for _, item := range query {
		switch {
		case len(item.Tags) > 0:
			rarest := ix.tags[item.Tags[0]]
			for _, tag := range item.Tags[1:] {
				if list := ix.tags[tag]; len(list) < len(rarest) {
					rarest = list
				}
			}
			lists = append(lists, rarest)
		case len(item.Types) > 0:
			for _, eventType := range item.Types {
				lists = append(lists, ix.types[eventType])
			}
		default:
			return everything
		}
	}
	for i, list := range lists {
		lists[i] = list[sort.Search(len(list), func(n int) bool { return list[n] > after }):]
	}
	return merge(lists)
}

// merge yields the values of the ascending lists in ascending order, each one
// once.
func merge(lists [][]uint64) iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		lists := slices.Clone(lists)
		for {
			var next uint64
			found := false
			for _, list := range lists {
				if len(list) > 0 && (!found || list[0] < next) {
					next, found = list[0], true
				}
			}
			if !found || !yield(next) {
				return
			}
			for i, list := range lists {
				if len(list) > 0 && list[0] == next {
					lists[i] = list[1:]
				}
			}
		}
	}
}
