package traffic

import (
	"net/http"
	"strings"
	"testing"
)

func TestGatewayResponseContract(t *testing.T) {
	t.Parallel()
	const completion = `{"object":"chat.completion","choices":[{"message":{"role":"assistant","content":"mock response"}}]}`
	for _, tc := range []struct {
		name     string
		response Response
		wantErr  string
	}{
		{"direct backend success", Response{"mock-a", http.StatusOK, completion}, ""},
		{"HTTP error", Response{"mock-a", http.StatusBadGateway, completion}, "status = 502"},
		{"wrong provider", Response{"mock-b", http.StatusOK, completion}, `served by "mock-b"`},
		{"missing attribution", Response{"", http.StatusOK, completion}, `served by ""`},
		{"invalid JSON", Response{"mock-a", http.StatusOK, "not JSON"}, "decode chat completion"},
		{"wrong object", Response{"mock-a", http.StatusOK, `{"object":"error","choices":[{}]}`}, "unexpected chat completion"},
		{"no choices", Response{"mock-a", http.StatusOK, `{"object":"chat.completion","choices":[]}`}, "unexpected chat completion"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.response.Verify("mock-a")
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("verify() = %v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}
