// Package httpstore puts collie's stores behind HTTP. For each store there is
// a handler that serves any implementation of it, and a client that is an
// implementation itself. Today that is the event store: NewEventHandler and
// NewEventStore.
//
// The files ending in _wire.go hold the JSON that goes over the wire, and
// nothing else: one type per request and response body, and the conversions to
// and from the collie types. The JSON is the protocol, so a client and a server
// of different versions meet there. Rename a field in collie and nothing
// changes on the wire; rename one in those files and it does.
package httpstore

import (
	"encoding/json"
	"io"
)

// The codes a wireError carries.
const (
	codeConditionViolated  = "condition_violated"  // collie.ErrAppendConditionViolated
	codeUnkeyableCondition = "unkeyable_condition" // collie.ErrUnkeyableCondition
	codeBadRequest         = "bad_request"         // the server could not take the request
	codeInternal           = "internal"            // the store behind the server failed
)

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

// newEncoder returns an encoder that writes each value on a line of its own
// and leaves <, > and & as they are. The default would escape them inside an
// event's Data too, and the data would not arrive byte for byte.
func newEncoder(w io.Writer) *json.Encoder {
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	return encoder
}
