// Package gatewayclient drives the OpenAI-compatible endpoints qualified by
// this project. It contains only the buffered requests used by Grid tests.
package gatewayclient

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"
)

type Client struct {
	baseURL string
	http    *http.Client
}
type Option func(*Client)

func WithTimeout(timeout time.Duration) Option { return func(c *Client) { c.http.Timeout = timeout } }
func New(baseURL string, options ...Option) *Client {
	c := &Client{baseURL: strings.TrimRight(baseURL, "/"), http: &http.Client{Timeout: 30 * time.Second}}
	for _, option := range options {
		option(c)
	}
	return c
}

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func User(content string) []Message { return []Message{{Role: "user", Content: content}} }

type ChatRequest struct {
	Model    string    `json:"model"`
	Messages []Message `json:"messages"`
}
type Response struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

func (r *Response) String() string { return string(r.Body) }

type RequestOption func(*http.Request)

func Header(key, value string) RequestOption {
	return func(request *http.Request) { request.Header.Set(key, value) }
}
func (c *Client) ChatCompletion(ctx context.Context, payload ChatRequest, options ...RequestOption) (*Response, error) {
	return c.Post(ctx, "/v1/chat/completions", payload, options...)
}
func (c *Client) Post(ctx context.Context, path string, payload any, options ...RequestOption) (*Response, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	for _, option := range options {
		option(request)
	}
	response, err := c.http.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	return &Response{StatusCode: response.StatusCode, Header: response.Header, Body: data}, nil
}
