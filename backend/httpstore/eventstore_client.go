package httpstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"strings"

	"github.com/DenBeke/collie"
)

// Compile-time check that EventStoreClient implements collie.Store.
var _ collie.Store = (*EventStoreClient)(nil)

// EventStoreClient is a collie.Store that talks to an event store on another
// machine, over HTTP. The other end is the handler from NewEventStoreHandler.
//
// Wrap it in collie.NewMiddlewareStore like any other store. Middleware such
// as envelope and encryption then runs in your application, before the events
// are sent. The server cannot do that for you: it never sees your context.
type EventStoreClient struct {
	baseURL    string
	httpClient *http.Client
}

// ClientOption configures an EventStoreClient.
type ClientOption func(*EventStoreClient)

// WithHTTPClient sets the http.Client used for every request. The default is
// http.DefaultClient. Use it to add credentials or TLS settings.
//
// Do not set a Timeout on that client: it would also cut off a long read
// halfway. To limit how long a call may take, pass a context with a deadline
// to Read or Append.
func WithHTTPClient(httpClient *http.Client) ClientOption {
	return func(c *EventStoreClient) { c.httpClient = httpClient }
}

// NewEventStoreClient creates a client for the server at baseURL, for example
// "https://events.example.com".
func NewEventStoreClient(baseURL string, opts ...ClientOption) *EventStoreClient {
	c := &EventStoreClient{baseURL: strings.TrimRight(baseURL, "/"), httpClient: http.DefaultClient}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Read makes two kinds of request. Calling Read asks the server for its head.
// Ranging over the returned events asks for the events, and they arrive one by
// one, so a long read does not have to fit in memory.
//
// If you never range over the events, they are never requested. Ranging twice
// requests them twice.
func (c *EventStoreClient) Read(ctx context.Context, query collie.Query, after uint64) (iter.Seq2[collie.SequencedEvent, error], uint64, error) {
	head, err := c.head(ctx)
	if err != nil {
		return nil, 0, err
	}
	// Nothing is requested here. Go calls this function when the caller writes
	// "for event, err := range ...", and passes the body of that loop as yield.
	eventsIterator := func(yield func(collie.SequencedEvent, error) bool) {
		c.streamEvents(ctx, query, after, yield)
	}
	return eventsIterator, head, nil
}

// streamEvents requests the events from the server and hands them to yield one
// by one, until the server is done, something fails, or yield returns false.
// A failure is handed to yield as an error, and nothing follows it.
//
// yield is the body of the caller's for loop. Calling it runs that body once,
// for one event. It returns false when the caller left the loop, with break
// or return, and then no more events may be handed over.
func (c *EventStoreClient) streamEvents(ctx context.Context, query collie.Query, after uint64, yield func(collie.SequencedEvent, error) bool) {
	response, err := c.send(ctx, http.MethodPost, "/v1/eventstore/read", newReadRequest(query, after))
	if err != nil {
		yield(collie.SequencedEvent{}, fmt.Errorf("could not read events: %w", err))
		return
	}
	// If the caller stops early, closing the response makes the server stop
	// too.
	defer response.Body.Close()

	lines := json.NewDecoder(response.Body)
	for {
		event, done, err := nextEvent(lines)
		if err != nil {
			yield(collie.SequencedEvent{}, err)
			return
		}
		if done || !yield(event, nil) {
			return
		}
	}
}

// nextEvent reads the next line of a read response. The line is one of three
// things: an event, the "end" line that closes a complete read (done is true),
// or an error from the server.
func nextEvent(lines *json.Decoder) (event collie.SequencedEvent, done bool, err error) {
	var line readLine
	if err := lines.Decode(&line); err != nil {
		// Running out of response before the "end" line means the read was
		// cut off.
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return collie.SequencedEvent{}, false, fmt.Errorf("the read was cut off: %w", err)
	}
	if line.Error != nil {
		return collie.SequencedEvent{}, false, fmt.Errorf("could not read events: %w", line.Error.toError())
	}
	if line.End {
		return collie.SequencedEvent{}, true, nil
	}
	return line.toSequencedEvent(), false, nil
}

// Append sends the events to the server in one request.
//
// Append never retries. If the connection fails, the server may or may not
// have stored the events, and the error cannot tell you which.
func (c *EventStoreClient) Append(ctx context.Context, events []collie.Event, condition *collie.AppendCondition) error {
	response, err := c.send(ctx, http.MethodPost, "/v1/eventstore/append", newAppendRequest(events, condition))
	if err != nil {
		// Not wrapped: send already says what went wrong, and a refused
		// condition comes back as the plain collie error, as from other stores.
		return err
	}
	_ = response.Body.Close()
	return nil
}

// head asks the server for its last sequence number.
func (c *EventStoreClient) head(ctx context.Context) (uint64, error) {
	response, err := c.send(ctx, http.MethodGet, "/v1/eventstore/head", nil)
	if err != nil {
		return 0, fmt.Errorf("could not read the head of the log: %w", err)
	}
	defer response.Body.Close()
	var head headResponse
	if err := json.NewDecoder(response.Body).Decode(&head); err != nil {
		return 0, fmt.Errorf("could not read the head of the log: %w", err)
	}
	return head.Head, nil
}

// send sends one request and returns the response if the status is a success.
// The caller must close that response. Any other status is returned as an
// error. A nil body sends no body.
func (c *EventStoreClient) send(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var encoded bytes.Buffer
	if body != nil {
		if err := newEncoder(&encoded).Encode(body); err != nil {
			return nil, fmt.Errorf("could not encode the request: %w", err)
		}
	}
	request, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, &encoded)
	if err != nil {
		return nil, fmt.Errorf("could not build the request: %w", err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("could not send the request: %w", err)
	}
	// Accept every 2xx status, not only the ones the server sends today. A
	// newer server can then answer with more without breaking this client.
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		return response, nil
	}
	// The caller only gets the response on success, so close it here.
	err = errorOf(response)
	_ = response.Body.Close()
	return nil, err
}

// maxErrorBytes is how much of an error response the client reads: 64 KiB.
const maxErrorBytes = 64 * 1024

// errorOf turns an error response into a Go error. If the body is not an
// error from our handler, for example a 502 from a proxy, the error only
// mentions the status.
func errorOf(response *http.Response) error {
	var body errorResponse
	err := json.NewDecoder(io.LimitReader(response.Body, maxErrorBytes)).Decode(&body)
	if err != nil || body.Error.Code == "" {
		return fmt.Errorf("the server answered %s", response.Status)
	}
	return body.Error.toError()
}
