// Package webhooks sends signed webhooks to the merchant and retries failures.
package webhooks

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"gateway/internal/store"
)

const (
	maxAttempts  = 5
	pollInterval = 2 * time.Second
	baseBackoff  = 5 * time.Second
)

type Dispatcher struct {
	store       *store.Store
	merchantURL string
	secret      []byte
	http        *http.Client
	log         *slog.Logger
}

// NewDispatcher returns a dispatcher that signs payloads with secret.
func NewDispatcher(s *store.Store, merchantURL, secret string, log *slog.Logger) *Dispatcher {
	return &Dispatcher{
		store:       s,
		merchantURL: merchantURL,
		secret:      []byte(secret),
		http:        &http.Client{Timeout: 5 * time.Second},
		log:         log,
	}
}

// Run polls for due webhooks until ctx is cancelled.
func (d *Dispatcher) Run(ctx context.Context) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.deliverDue(ctx)
		}
	}
}

// deliverDue sends up to 10 due webhooks and records each result.
func (d *Dispatcher) deliverDue(ctx context.Context) {
	due, tx, err := d.store.ClaimDueWebhooks(ctx, 10)
	if err != nil {
		d.log.Error("claim webhooks", "err", err)
		return
	}
	defer tx.Commit()

	for _, delivery := range due {
		if err := d.send(ctx, delivery); err != nil {
			attempt := delivery.Attempts + 1
			exhausted := attempt >= maxAttempts
			next := time.Now().Add(backoff(attempt))
			if err := d.store.MarkWebhookFailed(ctx, tx, delivery.ID, err.Error(), next, exhausted); err != nil {
				d.log.Error("mark webhook failed", "id", delivery.ID, "err", err)
			}
			d.log.Warn("webhook attempt failed", "id", delivery.ID, "attempt", attempt,
				"exhausted", exhausted, "err", err)
			continue
		}
		if err := d.store.MarkWebhookDelivered(ctx, tx, delivery.ID); err != nil {
			d.log.Error("mark webhook delivered", "id", delivery.ID, "err", err)
		}
		d.log.Info("webhook delivered", "id", delivery.ID, "event", delivery.EventType,
			"attempt", delivery.Attempts+1)
	}
}

// backoff: 5s, 10s, 20s, 40s
func backoff(attempt int) time.Duration {
	return baseBackoff << (attempt - 1)
}

// send posts one webhook with an HMAC-SHA256 signature header.
func (d *Dispatcher) send(ctx context.Context, delivery store.WebhookDelivery) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		d.merchantURL, bytes.NewReader(delivery.Payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Gateway-Event", delivery.EventType)
	req.Header.Set("X-Gateway-Signature", Sign(d.secret, delivery.Payload))

	resp, err := d.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("merchant answered %s", resp.Status)
	}
	return nil
}

// Sign returns the hex HMAC-SHA256 of payload under key.
func Sign(key, payload []byte) string {
	mac := hmac.New(sha256.New, key)
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}
