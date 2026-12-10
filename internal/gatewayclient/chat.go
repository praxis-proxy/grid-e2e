package gatewayclient

import (
	"context"
	"fmt"
	"github.com/praxis-proxy/grid-e2e/internal/traffic"
)

// Chat sends a phase-labelled probe and preserves backend attribution and errors.
// Polling and assertions belong to the calling test.
func (c *Client) Chat(ctx context.Context, marker string) (traffic.Response, error) {
	response, err := c.ChatCompletion(ctx, ChatRequest{Model: "mock-model", Messages: User(fmt.Sprintf("grid-e2e %s", marker))})
	if err != nil {
		return traffic.Response{}, err
	}
	return traffic.Response{Provider: response.Header.Get(traffic.ProviderHeader), StatusCode: response.StatusCode, Body: response.String()}, nil
}
