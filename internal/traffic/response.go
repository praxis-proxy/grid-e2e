package traffic

import (
	"encoding/json"
	"fmt"
	"net/http"
)

// ProviderHeader is set by each mock backend from its own configured identity.
const ProviderHeader = "X-Grid-Demo-Provider"

// Response identifies the mock backend that served a request. Direct
// backend routes do not emit provider-hop request IDs or serving revisions;
// overlay delivery is checked separately from the observed routing behavior.
type Response struct {
	Provider   string
	StatusCode int
	Body       string
}

// Verify requires both backend attribution and a chat completion; HTTP 200
// alone cannot satisfy the base suite's routing contract.
func (response Response) Verify(wantProvider string) error {
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("gateway response status = %d, body = %s", response.StatusCode, response.Body)
	}
	if response.Provider == "" || response.Provider != wantProvider {
		return fmt.Errorf("request was served by %q, want %q", response.Provider, wantProvider)
	}
	var completion struct {
		Object  string `json:"object"`
		Choices []any  `json:"choices"`
	}
	if err := json.Unmarshal([]byte(response.Body), &completion); err != nil {
		return fmt.Errorf("decode chat completion: %w (body=%s)", err, response.Body)
	}
	if completion.Object != "chat.completion" || len(completion.Choices) == 0 {
		return fmt.Errorf("unexpected chat completion body: %s", response.Body)
	}
	return nil
}
