// Package llm calls an OpenAI-compatible chat completions endpoint, such as
// Ollama's /v1 or OpenRouter, for one structured answer.
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// Request is one question: a system prompt, the user's text, and the JSON
// Schema the answer must match.
type Request struct {
	System     string
	User       string
	SchemaName string
	Schema     json.RawMessage
	MaxTokens  int
}

// Response is the model's answer and what the endpoint reported about it.
type Response struct {
	// Content is the answer as the model wrote it.
	Content string
	// Model is the model the endpoint says answered.
	Model string
	// FinishReason is "stop" for a complete answer and "length" for one cut
	// off at MaxTokens.
	FinishReason     string
	PromptTokens     int
	CompletionTokens int
}

// The reasons a call fails.
const (
	ReasonUnreachable = "unreachable"
	ReasonTimeout     = "timeout"
	ReasonHTTP        = "http_error"
	ReasonUnparseable = "unparseable_response"
)

// Error is a call that produced no answer. Reason is one of the Reason
// constants and Status the HTTP status, when there was one. It carries no
// prompt and no answer.
type Error struct {
	Reason string
	Status int
	err    error
}

func (e *Error) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("completions endpoint: %s (HTTP %d)", e.Reason, e.Status)
	}
	return "completions endpoint: " + e.Reason
}

func (e *Error) Unwrap() error { return e.err }

// Client calls one endpoint with one model.
type Client struct {
	// URL is the API's base, such as http://host:11434/v1.
	URL    string
	Model  string
	APIKey string
	// Reasoning is sent as reasoning_effort when set.
	Reasoning string
	HTTP      *http.Client
}

// Host is the endpoint's host, for provenance and telemetry.
func (c *Client) Host() string {
	u, err := url.Parse(c.URL)
	if err != nil {
		return ""
	}
	return u.Host
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type jsonSchema struct {
	Name   string          `json:"name"`
	Strict bool            `json:"strict"`
	Schema json.RawMessage `json:"schema"`
}

type responseFormat struct {
	Type       string     `json:"type"`
	JSONSchema jsonSchema `json:"json_schema"`
}

type chatRequest struct {
	Model           string         `json:"model"`
	Messages        []chatMessage  `json:"messages"`
	ResponseFormat  responseFormat `json:"response_format"`
	MaxTokens       int            `json:"max_tokens"`
	Temperature     float64        `json:"temperature"`
	Stream          bool           `json:"stream"`
	ReasoningEffort string         `json:"reasoning_effort,omitempty"`
}

type chatResponse struct {
	Model   string `json:"model"`
	Choices []struct {
		FinishReason string      `json:"finish_reason"`
		Message      chatMessage `json:"message"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
}

const maxResponseBytes = 4 << 20

// Complete asks the model once. The schema is sent where the endpoint
// enforces it, at response_format.json_schema.schema.
func (c *Client) Complete(ctx context.Context, req Request) (Response, error) {
	body, err := json.Marshal(chatRequest{
		Model:           c.Model,
		Messages:        []chatMessage{{Role: "system", Content: req.System}, {Role: "user", Content: req.User}},
		ResponseFormat:  responseFormat{Type: "json_schema", JSONSchema: jsonSchema{Name: req.SchemaName, Strict: true, Schema: req.Schema}},
		MaxTokens:       req.MaxTokens,
		ReasoningEffort: c.Reasoning,
	})
	if err != nil {
		return Response{}, fmt.Errorf("encoding the completion request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.URL, "/")+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return Response{}, fmt.Errorf("building the completion request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	resp, err := c.HTTP.Do(httpReq)
	if err != nil {
		reason := ReasonUnreachable
		if errors.Is(err, context.DeadlineExceeded) {
			reason = ReasonTimeout
		}
		return Response{}, &Error{Reason: reason, err: ctx.Err()}
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		reason := ReasonUnreachable
		if errors.Is(err, context.DeadlineExceeded) {
			reason = ReasonTimeout
		}
		return Response{}, &Error{Reason: reason, err: ctx.Err()}
	}
	if resp.StatusCode != http.StatusOK {
		return Response{}, &Error{Reason: ReasonHTTP, Status: resp.StatusCode}
	}
	var parsed chatResponse
	if err := json.Unmarshal(raw, &parsed); err != nil || len(parsed.Choices) == 0 {
		return Response{}, &Error{Reason: ReasonUnparseable, Status: resp.StatusCode}
	}
	choice := parsed.Choices[0]
	return Response{
		Content: choice.Message.Content, Model: parsed.Model, FinishReason: choice.FinishReason,
		PromptTokens: parsed.Usage.PromptTokens, CompletionTokens: parsed.Usage.CompletionTokens,
	}, nil
}
