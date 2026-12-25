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

type eventStoreHandler struct {
	store           collie.Store
	maxRequestBytes int64
}

// HandlerOption configures the handler.
type HandlerOption func(*eventStoreHandler)

// WithMaxRequestBytes sets the largest request body the handler takes, 4 MiB
// by default. An append is read into memory completely before it reaches the
// store, so this bounds what one request can hold.
func WithMaxRequestBytes(n int64) HandlerOption {
	return func(h *eventStoreHandler) { h.maxRequestBytes = n }
}

// NewEventStoreHandler serves store over HTTP:
//
//	GET  /v1/eventstore/head    the store's last sequence number
//	POST /v1/eventstore/read    the events matching a query, one per line
//	POST /v1/eventstore/append  append events, with or without a condition
//
// The handler does no authentication or authorization. Anyone who can reach
// it can read and append everything.
//
// To check who is calling, wrap the handler in HTTP middleware. To restrict
// what a caller may write, wrap the store before passing it in. The handler
// passes the request's context to the store, so the store wrapper can see
// what the HTTP middleware put there.
func NewEventStoreHandler(store collie.Store, opts ...HandlerOption) http.Handler {
	h := &eventStoreHandler{store: store, maxRequestBytes: defaultMaxRequestBytes}
	for _, opt := range opts {
		opt(h)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/eventstore/head", h.handleHead)
	mux.HandleFunc("POST /v1/eventstore/read", h.handleRead)
	mux.HandleFunc("POST /v1/eventstore/append", h.handleAppend)
	return mux
}

func (h *eventStoreHandler) handleHead(w http.ResponseWriter, r *http.Request) {
	// Read returns the head without the events being iterated, so nothing is read.
	_, head, err := h.store.Read(r.Context(), nil, 0)
	if err != nil {
		writeError(w, http.StatusInternalServerError, codeInternal, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, headResponse{Head: head})
}

func (h *eventStoreHandler) handleRead(w http.ResponseWriter, r *http.Request) {
	var request readRequest
	if !h.decode(w, r, &request) {
		return
	}
	// The request's context ends when the client goes away, which stops the read.
	events, _, err := h.store.Read(r.Context(), request.toQuery(), request.After)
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
			_ = encoder.Encode(readLine{Error: &errorDTO{Code: codeInternal, Message: err.Error()}})
			return
		}
		if err := encoder.Encode(newEventLine(event)); err != nil {
			return // the client is gone
		}
	}
	_ = encoder.Encode(readLine{End: true})
}

func (h *eventStoreHandler) handleAppend(w http.ResponseWriter, r *http.Request) {
	var request appendRequest
	if !h.decode(w, r, &request) {
		return
	}
	err := h.store.Append(r.Context(), request.toEvents(), request.toCondition())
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
func (h *eventStoreHandler) decode(w http.ResponseWriter, r *http.Request, request any) bool {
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
	writeJSON(w, status, errorResponse{Error: errorDTO{Code: code, Message: message}})
}
