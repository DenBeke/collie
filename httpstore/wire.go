// Package httpstore puts an event store behind HTTP: a handler that serves any
// collie.Store, and a client that is a collie.Store itself.
//
// This file holds the JSON that goes over the wire, and nothing else: one type
// per request and response body, and the conversions to and from the collie
// types. The JSON is the protocol, so a client and a server of different
// versions meet here. Rename a field in collie and nothing changes on the wire;
// rename one in this file and it does.
package httpstore

import (
	"bytes"
	"encoding/json"
	"io"
	"time"

	"github.com/DenBeke/collie"
)

// wireEvent is an event as it is appended. The field names follow the lines of
// the file store.
type wireEvent struct {
	// Type is left out when empty only so that the last line of a read, which is
	// no event, does not carry one.
	Type string       `json:"type,omitempty"`
	Tags []collie.Tag `json:"tags,omitempty"`
	// Data holds the event's Data as it is when that is compact JSON, which is
	// what NewEvent produces. Any other Data goes in DataBase64, so that every
	// payload arrives byte for byte.
	Data       json.RawMessage   `json:"data,omitempty"`
	DataBase64 []byte            `json:"data_base64,omitempty"`
	Actor      string            `json:"actor,omitempty"`
	Cause      string            `json:"cause,omitempty"`
	Metadata   map[string]string `json:"metadata,omitempty"`
}

func newWireEvent(e collie.Event) wireEvent {
	w := wireEvent{
		Type:     e.Type,
		Tags:     e.Tags,
		Actor:    e.Actor,
		Cause:    e.Cause,
		Metadata: e.Metadata,
	}
	if isCompactJSON(e.Data) {
		w.Data = e.Data
	} else {
		w.DataBase64 = e.Data
	}
	return w
}

func (w wireEvent) event() collie.Event {
	data := []byte(w.Data)
	if w.DataBase64 != nil {
		data = w.DataBase64
	}
	return collie.Event{
		Type:     w.Type,
		Data:     data,
		Tags:     w.Tags,
		Actor:    w.Actor,
		Cause:    w.Cause,
		Metadata: w.Metadata,
	}
}

// wireQueryItem is a collie.QueryItem: the same fields, named for the wire.
type wireQueryItem struct {
	Types []string     `json:"types,omitempty"`
	Tags  []collie.Tag `json:"tags,omitempty"`
}

func newWireQuery(query collie.Query) []wireQueryItem {
	if query == nil {
		return nil
	}
	items := make([]wireQueryItem, len(query))
	for i, item := range query {
		items[i] = wireQueryItem(item)
	}
	return items
}

func queryOf(items []wireQueryItem) collie.Query {
	if items == nil {
		return nil
	}
	query := make(collie.Query, len(items))
	for i, item := range items {
		query[i] = collie.QueryItem(item)
	}
	return query
}

// wireCondition is a collie.AppendCondition.
type wireCondition struct {
	Query []wireQueryItem `json:"query"`
	After uint64          `json:"after"`
}

// appendRequest is the body of POST /v1/append. Without a condition the append
// is unconditional.
type appendRequest struct {
	Events    []wireEvent    `json:"events"`
	Condition *wireCondition `json:"condition,omitempty"`
}

func newAppendRequest(events []collie.Event, condition *collie.AppendCondition) appendRequest {
	request := appendRequest{Events: make([]wireEvent, len(events))}
	for i, e := range events {
		request.Events[i] = newWireEvent(e)
	}
	if condition != nil {
		request.Condition = &wireCondition{Query: newWireQuery(condition.Query), After: condition.After}
	}
	return request
}

func (r appendRequest) events() []collie.Event {
	events := make([]collie.Event, len(r.Events))
	for i, w := range r.Events {
		events[i] = w.event()
	}
	return events
}

func (r appendRequest) condition() *collie.AppendCondition {
	if r.Condition == nil {
		return nil
	}
	return &collie.AppendCondition{Query: queryOf(r.Condition.Query), After: r.Condition.After}
}

// readRequest is the body of POST /v1/read. Without a query every event
// matches.
type readRequest struct {
	Query []wireQueryItem `json:"query,omitempty"`
	After uint64          `json:"after,omitempty"`
}

func newReadRequest(query collie.Query, after uint64) readRequest {
	return readRequest{Query: newWireQuery(query), After: after}
}

func (r readRequest) query() collie.Query {
	return queryOf(r.Query)
}

// readLine is one line of the response to POST /v1/read. Every line but the
// last is an event. The last line has End set when the read is complete, or
// Error when it failed after the response had started. A response that stops
// without such a line was cut off.
type readLine struct {
	wireEvent
	Seq        uint64     `json:"seq,omitempty"`
	RecordedAt time.Time  `json:"recorded_at,omitzero"`
	End        bool       `json:"end,omitempty"`
	Error      *wireError `json:"error,omitempty"`
}

func newEventLine(e collie.SequencedEvent) readLine {
	return readLine{
		wireEvent:  newWireEvent(e.Event),
		Seq:        e.SequenceNumber,
		RecordedAt: e.RecordedAt,
	}
}

func (l readLine) sequenced() collie.SequencedEvent {
	return collie.SequencedEvent{
		Event:          l.event(),
		SequenceNumber: l.Seq,
		RecordedAt:     l.RecordedAt,
	}
}

// wireError is an error from the server. Code is for the client to act on,
// Message for a person to read.
type wireError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// errorResponse is the body of every response that is not a success.
type errorResponse struct {
	Error wireError `json:"error"`
}

// headResponse is the body of the response to GET /v1/head.
type headResponse struct {
	Head uint64 `json:"head"`
}

// newEncoder returns an encoder that writes each value on a line of its own
// and leaves <, > and & as they are. The default would escape them inside an
// event's Data too, and the data would not arrive byte for byte.
func newEncoder(w io.Writer) *json.Encoder {
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	return encoder
}

// isCompactJSON reports whether data is JSON without insignificant whitespace:
// the encoder writes such data unchanged.
func isCompactJSON(data []byte) bool {
	var compact bytes.Buffer
	if err := json.Compact(&compact, data); err != nil {
		return false
	}
	return bytes.Equal(compact.Bytes(), data)
}
