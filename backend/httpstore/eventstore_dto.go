package httpstore

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/DenBeke/collie"
)

// eventDTO is an event as it is appended. The field names follow the lines of
// the file store.
type eventDTO struct {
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

func newEventDTO(e collie.Event) eventDTO {
	dto := eventDTO{
		Type:     e.Type,
		Tags:     e.Tags,
		Actor:    e.Actor,
		Cause:    e.Cause,
		Metadata: e.Metadata,
	}
	if isCompactJSON(e.Data) {
		dto.Data = e.Data
	} else {
		dto.DataBase64 = e.Data
	}
	return dto
}

func (dto eventDTO) toEvent() collie.Event {
	data := []byte(dto.Data)
	if dto.DataBase64 != nil {
		data = dto.DataBase64
	}
	return collie.Event{
		Type:     dto.Type,
		Data:     data,
		Tags:     dto.Tags,
		Actor:    dto.Actor,
		Cause:    dto.Cause,
		Metadata: dto.Metadata,
	}
}

// queryItemDTO is a collie.QueryItem: the same fields, named for the wire.
type queryItemDTO struct {
	Types []string     `json:"types,omitempty"`
	Tags  []collie.Tag `json:"tags,omitempty"`
}

func newQueryDTO(query collie.Query) []queryItemDTO {
	if query == nil {
		return nil
	}
	items := make([]queryItemDTO, len(query))
	for i, item := range query {
		items[i] = queryItemDTO(item)
	}
	return items
}

func toQuery(items []queryItemDTO) collie.Query {
	if items == nil {
		return nil
	}
	query := make(collie.Query, len(items))
	for i, item := range items {
		query[i] = collie.QueryItem(item)
	}
	return query
}

// conditionDTO is a collie.AppendCondition.
type conditionDTO struct {
	Query []queryItemDTO `json:"query"`
	After uint64         `json:"after"`
}

// appendRequest is the body of POST /v1/eventstore/append. Without a condition
// the append is unconditional.
type appendRequest struct {
	Events    []eventDTO    `json:"events"`
	Condition *conditionDTO `json:"condition,omitempty"`
}

func newAppendRequest(events []collie.Event, condition *collie.AppendCondition) appendRequest {
	request := appendRequest{Events: make([]eventDTO, len(events))}
	for i, e := range events {
		request.Events[i] = newEventDTO(e)
	}
	if condition != nil {
		request.Condition = &conditionDTO{Query: newQueryDTO(condition.Query), After: condition.After}
	}
	return request
}

func (r appendRequest) toEvents() []collie.Event {
	events := make([]collie.Event, len(r.Events))
	for i, dto := range r.Events {
		events[i] = dto.toEvent()
	}
	return events
}

func (r appendRequest) toCondition() *collie.AppendCondition {
	if r.Condition == nil {
		return nil
	}
	return &collie.AppendCondition{Query: toQuery(r.Condition.Query), After: r.Condition.After}
}

// readRequest is the body of POST /v1/eventstore/read. Without a query every
// event matches.
type readRequest struct {
	Query []queryItemDTO `json:"query,omitempty"`
	After uint64         `json:"after,omitempty"`
}

func newReadRequest(query collie.Query, after uint64) readRequest {
	return readRequest{Query: newQueryDTO(query), After: after}
}

func (r readRequest) toQuery() collie.Query {
	return toQuery(r.Query)
}

// readLine is one line of the response to POST /v1/eventstore/read. Every line
// but the last is an event. The last line has End set when the read is
// complete, or Error when it failed after the response had started. A response
// that stops without such a line was cut off.
type readLine struct {
	eventDTO
	Seq        uint64    `json:"seq,omitempty"`
	RecordedAt time.Time `json:"recorded_at,omitzero"`
	End        bool      `json:"end,omitempty"`
	Error      *errorDTO `json:"error,omitempty"`
}

func newEventLine(e collie.SequencedEvent) readLine {
	return readLine{
		eventDTO:   newEventDTO(e.Event),
		Seq:        e.SequenceNumber,
		RecordedAt: e.RecordedAt,
	}
}

func (l readLine) toSequencedEvent() collie.SequencedEvent {
	return collie.SequencedEvent{
		Event:          l.toEvent(),
		SequenceNumber: l.Seq,
		RecordedAt:     l.RecordedAt,
	}
}

// headResponse is the body of the response to GET /v1/eventstore/head.
type headResponse struct {
	Head uint64 `json:"head"`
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
