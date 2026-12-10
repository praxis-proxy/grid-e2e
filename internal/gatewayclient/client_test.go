package gatewayclient

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestChatCompletionWireContract(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected request: %s %s headers=%v", r.Method, r.URL, r.Header)
		}
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		messages, ok := payload["messages"].([]any)
		if payload["model"] != "mock-model" || !ok || len(messages) != 1 {
			t.Errorf("unexpected chat payload: %v", payload)
		} else if message, ok := messages[0].(map[string]any); !ok || message["role"] != "user" || message["content"] != "probe" {
			t.Errorf("unexpected message: %v", messages[0])
		}
		w.Header().Set("X-Mock-Provider", "mock-a")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "backend unavailable")
	}))
	defer server.Close()
	response, err := New(server.URL).ChatCompletion(context.Background(), ChatRequest{Model: "mock-model", Messages: User("probe")})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusBadGateway || response.Header.Get("X-Mock-Provider") != "mock-a" || response.String() != "backend unavailable" {
		t.Fatalf("HTTP failure evidence was lost: %+v", response)
	}
}

func TestPostPreservesQualificationBodyAndRequestID(t *testing.T) {
	t.Parallel()
	// This is the compact JSON shape hashed by the llm-d request oracle.
	body := json.RawMessage(`{"messages":[{"content":"receipt","role":"user"}],"model":"grid-test-model"}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if sha256.Sum256(got) != sha256.Sum256(body) || r.Header.Get("X-Request-ID") != "qualification-id" {
			t.Errorf("qualification request changed: body=%s request-id=%q", got, r.Header.Get("X-Request-ID"))
		}
		w.Header().Set("X-Request-ID", r.Header.Get("X-Request-ID"))
		_, _ = io.WriteString(w, "pool-a-response")
	}))
	defer server.Close()
	response, err := New(server.URL).Post(context.Background(), "/v1/chat/completions", body, Header("X-Request-ID", "qualification-id"))
	if err != nil {
		t.Fatal(err)
	}
	if response.Header.Get("X-Request-ID") != "qualification-id" || response.String() != "pool-a-response" {
		t.Fatalf("qualification receipt changed: %+v", response)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := New(server.URL).Post(ctx, "/v1/chat/completions", body); err == nil {
		t.Fatal("canceled request unexpectedly succeeded")
	}
}
