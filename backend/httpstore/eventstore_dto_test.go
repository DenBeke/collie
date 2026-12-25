package httpstore

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/DenBeke/collie"
)

// The JSON in these tests is the protocol. A test that fails here means a
// client and a server of different versions no longer understand each other.

func encode(t *testing.T, value any) string {
	t.Helper()
	var buf bytes.Buffer
	if err := newEncoder(&buf).Encode(value); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func decode[T any](t *testing.T, encoded string) T {
	t.Helper()
	var value T
	if err := json.Unmarshal([]byte(encoded), &value); err != nil {
		t.Fatal(err)
	}
	return value
}

func TestAppendRequest(t *testing.T) {
	events := []collie.Event{{
		Type:     "StudentEnrolled",
		Data:     []byte(`{"seat":12}`),
		Tags:     collie.NewTags("student", "s1", "course", "c1"),
		Actor:    "student:s1",
		Cause:    "request:8f3a",
		Metadata: map[string]string{"source": "web"},
	}}
	condition := &collie.AppendCondition{
		Query: collie.Query{{Types: []string{"StudentEnrolled"}, Tags: collie.NewTags("course", "c1")}},
		After: 42,
	}

	encoded := encode(t, newAppendRequest(events, condition))
	want := `{"events":[{"type":"StudentEnrolled","tags":[{"key":"student","value":"s1"},{"key":"course","value":"c1"}],` +
		`"data":{"seat":12},"actor":"student:s1","cause":"request:8f3a","metadata":{"source":"web"}}],` +
		`"condition":{"query":[{"types":["StudentEnrolled"],"tags":[{"key":"course","value":"c1"}]}],"after":42}}` + "\n"
	if encoded != want {
		t.Errorf("request is\n%swant\n%s", encoded, want)
	}

	decoded := decode[appendRequest](t, encoded)
	if got := decoded.toEvents(); !reflect.DeepEqual(got, events) {
		t.Errorf("events came back as %+v, want %+v", got, events)
	}
	if got := decoded.toCondition(); !reflect.DeepEqual(got, condition) {
		t.Errorf("condition came back as %+v, want %+v", got, condition)
	}
}

func TestAppendRequest_WithoutCondition(t *testing.T) {
	encoded := encode(t, newAppendRequest([]collie.Event{{Type: "CourseDefined"}}, nil))
	if want := `{"events":[{"type":"CourseDefined"}]}` + "\n"; encoded != want {
		t.Errorf("request is\n%swant\n%s", encoded, want)
	}
	if condition := decode[appendRequest](t, encoded).toCondition(); condition != nil {
		t.Errorf("condition came back as %+v, want none", condition)
	}
}

func TestReadRequest(t *testing.T) {
	query := collie.Query{{Types: []string{"StudentEnrolled"}}, {Tags: collie.NewTags("course", "c1")}}

	encoded := encode(t, newReadRequest(query, 42))
	want := `{"query":[{"types":["StudentEnrolled"]},{"tags":[{"key":"course","value":"c1"}]}],"after":42}` + "\n"
	if encoded != want {
		t.Errorf("request is\n%swant\n%s", encoded, want)
	}
	if got := decode[readRequest](t, encoded).toQuery(); !reflect.DeepEqual(got, query) {
		t.Errorf("query came back as %+v, want %+v", got, query)
	}

	if encoded := encode(t, newReadRequest(nil, 0)); encoded != "{}\n" {
		t.Errorf("a read of every event is %s", encoded)
	}
}

func TestReadLine(t *testing.T) {
	event := collie.SequencedEvent{
		Event: collie.Event{
			Type:  "StudentEnrolled",
			Data:  []byte(`{"seat":12}`),
			Tags:  collie.NewTags("student", "s1"),
			Actor: "student:s1",
		},
		SequenceNumber: 43,
		RecordedAt:     time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC),
	}

	encoded := encode(t, newEventLine(event))
	want := `{"type":"StudentEnrolled","tags":[{"key":"student","value":"s1"}],"data":{"seat":12},"actor":"student:s1",` +
		`"seq":43,"recorded_at":"2026-12-25T10:00:00Z"}` + "\n"
	if encoded != want {
		t.Errorf("line is\n%swant\n%s", encoded, want)
	}
	if got := decode[readLine](t, encoded).toSequencedEvent(); !reflect.DeepEqual(got, event) {
		t.Errorf("event came back as %+v, want %+v", got, event)
	}

	if encoded := encode(t, readLine{End: true}); encoded != `{"end":true}`+"\n" {
		t.Errorf("the last line is %s", encoded)
	}
	failed := readLine{Error: &errorDTO{Code: "internal", Message: "the disk is gone"}}
	if encoded := encode(t, failed); encoded != `{"error":{"code":"internal","message":"the disk is gone"}}`+"\n" {
		t.Errorf("the last line of a failed read is %s", encoded)
	}
}

func TestData(t *testing.T) {
	payloads := [][]byte{
		[]byte(`{"name":"<alice> & bob","note":"line one\nline two"}`),
		[]byte("{\n  \"name\": \"alice\"\n}"),
		{0x00, 0xff, '\n', 0x10},
		nil,
		[]byte(`null`),
	}
	for i, data := range payloads {
		encoded := encode(t, newEventDTO(collie.Event{Type: "Payload", Data: data}))
		if got := decode[eventDTO](t, encoded).toEvent().Data; !bytes.Equal(got, data) || (got == nil) != (data == nil) {
			t.Errorf("payload %d came back as %q, want %q", i, got, data)
		}
	}

	encoded := encode(t, newEventDTO(collie.Event{Type: "Payload", Data: payloads[0]}))
	if want := `{"type":"Payload","data":{"name":"<alice> & bob","note":"line one\nline two"}}` + "\n"; encoded != want {
		t.Errorf("event is\n%swant\n%s", encoded, want)
	}
}
