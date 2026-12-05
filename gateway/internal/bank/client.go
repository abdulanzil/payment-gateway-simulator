// Package bank is the HTTP client for the bank service.
package bank

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"
)

type AuthorizeRequest struct {
	Amount         int64  `json:"amount"`
	Currency       string `json:"currency"`
	CardNumber     string `json:"card_number"`
	Reference      string `json:"reference"`
	IdempotencyKey string `json:"idempotency_key"`
}

type AuthorizeResponse struct {
	Approved bool   `json:"approved"`
	Reason   string `json:"reason,omitempty"`
}

// Charge is one row of the bank ledger (only the fields reconciliation uses).
type Charge struct {
	Key    string `json:"key"`
	Amount int64  `json:"amount"`
	Status string `json:"status"`
}

// ErrTimeout: no answer before the client timeout.
var ErrTimeout = errors.New("bank timed out")

// ErrUnavailable: couldn't connect, so the bank never got the request.
var ErrUnavailable = errors.New("bank unavailable")

// ErrServerError: the bank got the request but answered 5xx. It may or may
// not have charged.
var ErrServerError = errors.New("bank server error")

type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient returns a client with a per-request timeout.
func NewClient(baseURL string, timeout time.Duration) *Client {
	return &Client{baseURL: baseURL, http: &http.Client{Timeout: timeout}}
}

// Authorize returns the bank's decision, or ErrTimeout / ErrUnavailable / ErrServerError.
func (c *Client) Authorize(ctx context.Context, req AuthorizeRequest) (AuthorizeResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return AuthorizeResponse{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/authorize", bytes.NewReader(body))
	if err != nil {
		return AuthorizeResponse{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(httpReq)
	if err != nil {
		var netErr interface{ Timeout() bool }
		if errors.As(err, &netErr) && netErr.Timeout() {
			return AuthorizeResponse{}, ErrTimeout
		}
		return AuthorizeResponse{}, ErrUnavailable
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 500 {
		return AuthorizeResponse{}, ErrServerError
	}
	if resp.StatusCode != http.StatusOK {
		return AuthorizeResponse{}, fmt.Errorf("bank rejected request: %s", resp.Status)
	}

	var out AuthorizeResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return AuthorizeResponse{}, fmt.Errorf("decode bank response: %w", err)
	}
	return out, nil
}

// Ledger returns all charges the bank has recorded.
func (c *Client) Ledger(ctx context.Context) ([]Charge, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/ledger", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("bank ledger: %s", resp.Status)
	}
	var out struct {
		Charges []Charge `json:"charges"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out.Charges, nil
}

// Reverse refunds the charge with the given idempotency key.
func (c *Client) Reverse(ctx context.Context, key string) error {
	body, err := json.Marshal(map[string]string{"key": key})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/reverse", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("bank reverse: %s", resp.Status)
	}
	return nil
}
