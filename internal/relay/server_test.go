package relay

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthHandler(t *testing.T) {
	server := New("127.0.0.1:0")

	req := httptest.NewRequest(
		http.MethodGet,
		"http://127.0.0.1:8081/healthz",
		nil,
	)
	rec := httptest.NewRecorder()

	server.httpServer.Handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", rec.Code)
	}

	if rec.Body.String() != "OK" {
		t.Errorf("expected OK, got %q", rec.Body.String())
	}
}
