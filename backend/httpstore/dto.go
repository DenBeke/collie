// Package httpstore puts collie's stores behind HTTP. For each store there is
// a handler that serves any implementation of it, and a client that is an
// implementation itself. Today that is the event store: NewEventStoreHandler
// and NewEventStoreClient.
//
// The files ending in _dto.go hold the JSON that goes over the wire, and
// nothing else: one type per request and response body, and the conversions to
// and from the collie types. The JSON is the protocol, so a client and a server
// of different versions meet there. Rename a field in collie and nothing
// changes on the wire; rename one in those files and it does.
package httpstore

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/DenBeke/collie"
)

// The codes a errorDTO carries.
const (
	codeConditionViolated  = "condition_violated"  // collie.ErrAppendConditionViolated
	codeUnkeyableCondition = "unkeyable_condition" // collie.ErrUnkeyableCondition
	codeBadRequest         = "bad_request"         // the server could not take the request
	codeInternal           = "internal"            // the store behind the server failed
)

// errorDTO is an error from the server. Code is for the client to act on,
// Message for a person to read.
type errorDTO struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// toError is the error as the client returns it. The codes that stand for an error
// of collie come back as that error, so errors.Is sees through the wire. A code
// this client does not know is an error like any other.
func (e errorDTO) toError() error {
	switch e.Code {
	case codeConditionViolated:
		return collie.ErrAppendConditionViolated
	case codeUnkeyableCondition:
		return collie.ErrUnkeyableCondition
	default:
		return fmt.Errorf("the server answered %s: %s", e.Code, e.Message)
	}
}

// errorResponse is the body of every response that is not a success.
type errorResponse struct {
	Error errorDTO `json:"error"`
}

// newEncoder returns an encoder that writes each value on a line of its own
// and leaves <, > and & as they are. The default would escape them inside an
// event's Data too, and the data would not arrive byte for byte.
func newEncoder(w io.Writer) *json.Encoder {
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	return encoder
}
