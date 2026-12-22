package filestore

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/DenBeke/collie"
)

// line is one event as it stands in the file: a JSON object on a line of its
// own. The field names follow the columns of the PostgreSQL store.
type line struct {
	Seq        uint64       `json:"seq"`
	RecordedAt time.Time    `json:"recorded_at"`
	Type       string       `json:"type"`
	Tags       []collie.Tag `json:"tags,omitempty"`
	// Data holds the event's Data as it is when that is compact JSON, which is
	// what NewEvent produces. Any other Data goes in DataBase64, so that every
	// payload comes back byte for byte.
	Data       json.RawMessage   `json:"data,omitempty"`
	DataBase64 []byte            `json:"data_base64,omitempty"`
	Actor      string            `json:"actor,omitempty"`
	Cause      string            `json:"cause,omitempty"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	// More marks every line of an append but its last. An append is whole when
	// its last line is there, so a file that ends on a line with More ends in
	// half an append.
	More bool `json:"more,omitempty"`
}

func newLine(e collie.SequencedEvent, more bool) line {
	l := line{
		Seq:        e.SequenceNumber,
		RecordedAt: e.RecordedAt,
		Type:       e.Type,
		Tags:       e.Tags,
		Actor:      e.Actor,
		Cause:      e.Cause,
		Metadata:   e.Metadata,
		More:       more,
	}
	if isCompactJSON(e.Data) {
		l.Data = e.Data
	} else {
		l.DataBase64 = e.Data
	}
	return l
}

func (l line) event() collie.SequencedEvent {
	data := []byte(l.Data)
	if l.DataBase64 != nil {
		data = l.DataBase64
	}
	return collie.SequencedEvent{
		Event: collie.Event{
			Type:     l.Type,
			Data:     data,
			Tags:     l.Tags,
			Actor:    l.Actor,
			Cause:    l.Cause,
			Metadata: l.Metadata,
		},
		SequenceNumber: l.Seq,
		RecordedAt:     l.RecordedAt,
	}
}

// isCompactJSON reports whether data is JSON without insignificant whitespace:
// the encoder writes such data unchanged, and it holds no line break.
func isCompactJSON(data []byte) bool {
	var compact bytes.Buffer
	if err := json.Compact(&compact, data); err != nil {
		return false
	}
	return bytes.Equal(compact.Bytes(), data)
}

// encodeLines returns the lines for one append of events to a log that ends at
// head, and the length of each line. The events get the sequence numbers after
// head and one moment of acceptance.
func encodeLines(events []collie.Event, head uint64) (lines []byte, lengths []int, err error) {
	// Acceptance is now: the events are sequenced and nothing but the write
	// stands between them and the log.
	accepted := time.Now().UTC()
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	lengths = make([]int, len(events))
	for i, e := range events {
		sequenced := collie.SequencedEvent{Event: e, SequenceNumber: head + uint64(i) + 1, RecordedAt: accepted}
		start := buf.Len()
		if err := encoder.Encode(newLine(sequenced, i < len(events)-1)); err != nil {
			return nil, nil, fmt.Errorf("could not encode event %d of the append: %w", i, err)
		}
		lengths[i] = buf.Len() - start
	}
	return buf.Bytes(), lengths, nil
}
