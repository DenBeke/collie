package httpstore_test

import (
	"context"
	"errors"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DenBeke/collie"
	"github.com/DenBeke/collie/backend/httpstore"
	"github.com/DenBeke/collie/memory"
)

// These tests speak plain HTTP to the handler, as a client in any language
// would.

func serve(t *testing.T, store collie.Store, opts ...httpstore.HandlerOption) string {
	t.Helper()
	server := httptest.NewServer(httpstore.NewEventStoreHandler(store, opts...))
	t.Cleanup(server.Close)
	return server.URL
}

type response struct {
	status      int
	contentType string
	body        string
}

func do(t *testing.T, method, url, body string) response {
	t.Helper()
	request, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	content, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response{status: resp.StatusCode, contentType: resp.Header.Get("Content-Type"), body: string(content)}
}

func (r response) want(t *testing.T, status int, body string) {
	t.Helper()
	if r.status != status || r.body != body {
		t.Errorf("response is %d\n%swant %d\n%s", r.status, r.body, status, body)
	}
}

const enrolled = `{"type":"StudentEnrolled","tags":[{"key":"course","value":"c1"}],"data":{"seat":12},"actor":"student:s1"}`

const courseC1 = `[{"types":["StudentEnrolled"],"tags":[{"key":"course","value":"c1"}]}]`

func TestHandler_AppendReadHead(t *testing.T) {
	url := serve(t, memory.New())

	do(t, "GET", url+"/v1/eventstore/head", "").want(t, 200, `{"head":0}`+"\n")
	do(t, "POST", url+"/v1/eventstore/read", `{}`).want(t, 200, `{"end":true}`+"\n")

	do(t, "POST", url+"/v1/eventstore/append", `{"events":[`+enrolled+`,{"type":"CourseDefined"}]}`).want(t, 204, "")
	do(t, "GET", url+"/v1/eventstore/head", "").want(t, 200, `{"head":2}`+"\n")

	read := do(t, "POST", url+"/v1/eventstore/read", `{}`)
	if read.status != 200 || read.contentType != "application/x-ndjson" {
		t.Fatalf("read is %d %s", read.status, read.contentType)
	}
	lines := strings.Split(strings.TrimSuffix(read.body, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("%d lines, want 2 events and the last line:\n%s", len(lines), read.body)
	}
	// The event comes back as it was sent, with what the store added behind it.
	if want := strings.TrimSuffix(enrolled, "}") + `,"seq":1,"recorded_at":"`; !strings.HasPrefix(lines[0], want) {
		t.Errorf("first line is\n%s\nwant it to start with\n%s", lines[0], want)
	}
	if !strings.HasPrefix(lines[1], `{"type":"CourseDefined","seq":2,`) {
		t.Errorf("second line is\n%s", lines[1])
	}
	if lines[2] != `{"end":true}` {
		t.Errorf("last line is\n%s", lines[2])
	}

	// A query and a position narrow the read.
	read = do(t, "POST", url+"/v1/eventstore/read", `{"query":`+courseC1+`}`)
	if strings.Count(read.body, "\n") != 2 || !strings.Contains(read.body, `"seq":1,`) {
		t.Errorf("read of the course is\n%s", read.body)
	}
	do(t, "POST", url+"/v1/eventstore/read", `{"query":`+courseC1+`,"after":1}`).want(t, 200, `{"end":true}`+"\n")
}

func TestHandler_AppendCondition(t *testing.T) {
	url := serve(t, memory.New())
	conditional := `{"events":[` + enrolled + `],"condition":{"query":` + courseC1 + `,"after":0}}`

	do(t, "POST", url+"/v1/eventstore/append", conditional).want(t, 204, "")
	do(t, "POST", url+"/v1/eventstore/append", conditional).want(t, 409,
		`{"error":{"code":"condition_violated","message":"append condition violated"}}`+"\n")

	unkeyable := do(t, "POST", url+"/v1/eventstore/append", `{"events":[`+enrolled+`],"condition":{"query":[],"after":0}}`)
	if unkeyable.status != 422 || !strings.HasPrefix(unkeyable.body, `{"error":{"code":"unkeyable_condition","message":"`) {
		t.Errorf("response is %d\n%s", unkeyable.status, unkeyable.body)
	}

	do(t, "GET", url+"/v1/eventstore/head", "").want(t, 200, `{"head":1}`+"\n")
}

func TestHandler_BadRequest(t *testing.T) {
	url := serve(t, memory.New(), httpstore.WithMaxRequestBytes(400))

	requests := []struct {
		name, path, body string
		status           int
	}{
		{"not JSON", "/v1/eventstore/append", `{"events":`, 400},
		// A condition under another name must not become an append without one.
		{"unknown field", "/v1/eventstore/append", `{"events":[` + enrolled + `],"conditions":{"query":` + courseC1 + `,"after":0}}`, 400},
		{"too large", "/v1/eventstore/append", `{"events":[{"type":"Large","data":"` + strings.Repeat("x", 400) + `"}]}`, 413},
		{"unknown field in a read", "/v1/eventstore/read", `{"aftr":3}`, 400},
	}
	for _, request := range requests {
		got := do(t, "POST", url+request.path, request.body)
		if got.status != request.status || !strings.HasPrefix(got.body, `{"error":{"code":"bad_request","message":"`) {
			t.Errorf("%s: response is %d\n%s", request.name, got.status, got.body)
		}
	}

	do(t, "GET", url+"/v1/eventstore/head", "").want(t, 200, `{"head":0}`+"\n")
}

// brokenStore is a store that fails: Read with before, the iteration with
// during after the events of the store inside it, and Append with onAppend.
type brokenStore struct {
	collie.Store
	before, during, onAppend error
}

func (s brokenStore) Read(ctx context.Context, query collie.Query, after uint64) (iter.Seq2[collie.SequencedEvent, error], uint64, error) {
	if s.before != nil {
		return nil, 0, s.before
	}
	events, head, err := s.Store.Read(ctx, query, after)
	return func(yield func(collie.SequencedEvent, error) bool) {
		for event, err := range events {
			if !yield(event, err) {
				return
			}
		}
		yield(collie.SequencedEvent{}, s.during)
	}, head, err
}

func (s brokenStore) Append(ctx context.Context, events []collie.Event, condition *collie.AppendCondition) error {
	return s.onAppend
}

func TestHandler_StoreFails(t *testing.T) {
	gone := errors.New("the disk is gone")
	internal := `{"error":{"code":"internal","message":"the disk is gone"}}` + "\n"

	// Before the response has started, the status says it.
	url := serve(t, brokenStore{before: gone, onAppend: gone})
	do(t, "GET", url+"/v1/eventstore/head", "").want(t, 500, internal)
	do(t, "POST", url+"/v1/eventstore/read", `{}`).want(t, 500, internal)
	do(t, "POST", url+"/v1/eventstore/append", `{"events":[`+enrolled+`]}`).want(t, 500, internal)

	// After that, only the last line can.
	inner := memory.New()
	if err := inner.Append(context.Background(), []collie.Event{{Type: "CourseDefined"}}, nil); err != nil {
		t.Fatal(err)
	}
	read := do(t, "POST", serve(t, brokenStore{Store: inner, during: gone})+"/v1/eventstore/read", `{}`)
	lines := strings.SplitAfter(read.body, "\n")
	if read.status != 200 || len(lines) != 3 || !strings.HasPrefix(lines[0], `{"type":"CourseDefined","seq":1,`) || lines[1] != internal {
		t.Errorf("read is %d\n%s", read.status, read.body)
	}
}
