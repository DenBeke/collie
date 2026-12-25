package httpstore

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/DenBeke/collie"
)

// defaultMaxRequestBytes is the largest request body the handler takes unless
// WithMaxRequestBytes says otherwise: 4 MiB.
const defaultMaxRequestBytes = 4 * 1024 * 1024

type eventHandler struct {
	store           collie.Store
	maxRequestBytes int64
}

// HandlerOption configures the handler.
type HandlerOption func(*eventHandler)

// WithMaxRequestBytes sets the largest request body the handler takes, 4 MiB
// by default. An append is read into memory completely before it reaches the
// store, so this bounds what one request can hold.
func WithMaxRequestBytes(n int64) HandlerOption {
	return func(h *eventHandler) { h.maxRequestBytes = n }
}

// NewEventHandler serves store over HTTP:
//
//	GET  /v1/events/head    the store's last sequence number
//	POST /v1/events/read    the events matching a query, one per line
//	POST /v1/events/append  append events, with or without a condition
//
// The handler has no authentication of its own: wrap it. Whoever reaches it
// can read and append everything. What a caller may write is not the handler's
// business either: wrap the store. The request's context reaches the store, so
// what the wrapper around the handler learned about the caller does too.
func NewEventHandler(store collie.Store, opts ...HandlerOption) http.Handler {
	h := &eventHandler{store: store, maxRequestBytes: defaultMaxRequestBytes}
	for _, opt := range opts {
		opt(h)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/events/head", h.handleHead)
	mux.HandleFunc("POST /v1/events/read", h.handleRead)
	mux.HandleFunc("POST /v1/events/append", h.handleAppend)
	return mux
}

func (h *eventHandler) handleHead(w http.ResponseWriter, r *http.Request) {
	// Read returns the head without the events being iterated, so nothing is read.
	_, head, err := h.store.Read(r.Context(), nil, 0)
	if err != nil {
		writeError(w, http.StatusInternalServerError, codeInternal, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, headResponse{Head: head})
}

func (h *eventHandler) handleRead(w http.ResponseWriter, r *http.Request) {
	var request readRequest
	if !h.decode(w, r, &request) {
		return
	}
	// The request's context ends when the client goes away, which stops the read.
	events, _, err := h.store.Read(r.Context(), request.query(), request.After)
	if err != nil {
		writeError(w, http.StatusInternalServerError, codeInternal, err.Error())
		return
	}

	// From here on the status is sent, so a failure can only be said in the
	// last line.
	w.Header().Set("Content-Type", "application/x-ndjson")
	encoder := newEncoder(w)
	for event, err := range events {
		if err != nil {
			_ = encoder.Encode(readLine{Error: &wireError{Code: codeInternal, Message: err.Error()}})
			return
		}
		if err := encoder.Encode(newEventLine(event)); err != nil {
			return // the client is gone
		}
	}
	_ = encoder.Encode(readLine{End: true})
}

func (h *eventHandler) handleAppend(w http.ResponseWriter, r *http.Request) {
	var request appendRequest
	if !h.decode(w, r, &request) {
		return
	}
	err := h.store.Append(r.Context(), request.events(), request.condition())
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, collie.ErrAppendConditionViolated):
		writeError(w, http.StatusConflict, codeConditionViolated, err.Error())
	case errors.Is(err, collie.ErrUnkeyableCondition):
		writeError(w, http.StatusUnprocessableEntity, codeUnkeyableCondition, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, codeInternal, err.Error())
	}
}

// decode reads the request body into request, or answers with the error and
// returns false. A field it does not know is an error: a misspelled
// "condition" would otherwise be an append without one.
func (h *eventHandler) decode(w http.ResponseWriter, r *http.Request, request any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, h.maxRequestBytes))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(request)
	if err == nil {
		return true
	}
	status := http.StatusBadRequest
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		status = http.StatusRequestEntityTooLarge
	}
	writeError(w, status, codeBadRequest, "could not read the request: "+err.Error())
	return false
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = newEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorResponse{Error: wireError{Code: code, Message: message}})
}
