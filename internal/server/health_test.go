package server

import (
	"context"
	"errors"
	"iter"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"

	"github.com/DenBeke/collie"
)

// brokenStore is a store whose backend is gone: every call fails.
type brokenStore struct{}

func (brokenStore) Read(context.Context, collie.Query, uint64) (iter.Seq2[collie.SequencedEvent, error], uint64, error) {
	return nil, 0, errors.New("connection refused to db.internal:5432")
}

func (brokenStore) Append(context.Context, []collie.Event, *collie.AppendCondition) error {
	return errors.New("connection refused to db.internal:5432")
}

// When the store does not answer, the health check says so with a 503, and
// keeps the reason to itself: everyone can call it.
func TestHealth_UnavailableWhenTheStoreFails(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/health", nil)
	c := echo.New().NewContext(request, recorder)

	if err := handleHealth(c, brokenStore{}); err != nil {
		t.Fatal(err)
	}

	body := strings.TrimSpace(recorder.Body.String())
	if recorder.Code != http.StatusServiceUnavailable || body != `{"status":"unavailable"}` {
		t.Errorf("GET /health answered %d %s", recorder.Code, body)
	}
}
