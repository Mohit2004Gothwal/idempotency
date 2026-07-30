package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestExampleBehaviorMatchesDocs(t *testing.T) {
	h := newChargeHandler()

	makeReq := func(key, body string) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/charge", strings.NewReader(body))
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		return req
	}

	first := httptest.NewRecorder()
	h.ServeHTTP(first, makeReq("abc123", `{"amount":500}`))
	if first.Code != http.StatusCreated {
		t.Fatalf("first request status = %d, want %d", first.Code, http.StatusCreated)
	}
	if !strings.Contains(first.Body.String(), `"handler_invocation": 1`) {
		t.Fatalf("first response body = %q, want handler invocation 1", first.Body.String())
	}
	if got := first.Header().Get("Idempotent-Replayed"); got != "" {
		t.Fatalf("first response replay header = %q, want empty", got)
	}

	retry := httptest.NewRecorder()
	h.ServeHTTP(retry, makeReq("abc123", `{"amount":500}`))
	if retry.Code != http.StatusCreated {
		t.Fatalf("retry status = %d, want %d", retry.Code, http.StatusCreated)
	}
	if got := retry.Header().Get("Idempotent-Replayed"); got != "true" {
		t.Fatalf("retry replay header = %q, want true", got)
	}
	if !strings.Contains(retry.Body.String(), `"handler_invocation": 1`) {
		t.Fatalf("retry response body = %q, want cached handler invocation 1", retry.Body.String())
	}

	conflict := httptest.NewRecorder()
	h.ServeHTTP(conflict, makeReq("abc123", `{"amount":999}`))
	if conflict.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d, want %d", conflict.Code, http.StatusConflict)
	}

	noKey := httptest.NewRecorder()
	h.ServeHTTP(noKey, makeReq("", `{"amount":500}`))
	if noKey.Code != http.StatusCreated {
		t.Fatalf("no-key request status = %d, want %d", noKey.Code, http.StatusCreated)
	}
	if !strings.Contains(noKey.Body.String(), `"handler_invocation": 2`) {
		t.Fatalf("no-key response body = %q, want handler invocation 2", noKey.Body.String())
	}
}
