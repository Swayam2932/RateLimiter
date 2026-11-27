package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type CheckRequest struct {
	ClientID string `json:"client_id"`
	Endpoint string `json:"endpoint"`
	Cost     int64  `json:"cost,omitempty"`
}

type Decision struct {
	Allowed      bool   `json:"allowed"`
	Remaining    int64  `json:"remaining"`
	Limit        int64  `json:"limit"`
	ResetAtUnix  int64  `json:"reset_at_unix"`
	RetryAfterMS int64  `json:"retry_after_ms"`
	RuleID       string `json:"rule_id"`
	Algorithm    string `json:"algorithm_used"`
	Degraded     bool   `json:"degraded"`
}

type Client struct {
	baseURL string
	apiKey  string
	http    *http.Client
}

func New(baseURL, apiKey string, httpClient *http.Client) (*Client, error) {
	baseURL = strings.TrimRight(baseURL, "/")
	if baseURL == "" {
		return nil, fmt.Errorf("base URL is required")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 2 * time.Second}
	}
	return &Client{baseURL: baseURL, apiKey: apiKey, http: httpClient}, nil
}

func (c *Client) Check(ctx context.Context, input CheckRequest) (Decision, error) {
	data, err := json.Marshal(input)
	if err != nil {
		return Decision{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/check", bytes.NewReader(data))
	if err != nil {
		return Decision{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return Decision{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusTooManyRequests {
		return Decision{}, fmt.Errorf("rate limiter returned %s", resp.Status)
	}
	var decision Decision
	if err := json.NewDecoder(resp.Body).Decode(&decision); err != nil {
		return Decision{}, fmt.Errorf("decode rate limit response: %w", err)
	}
	return decision, nil
}
