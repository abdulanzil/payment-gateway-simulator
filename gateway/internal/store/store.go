// Package store has the Postgres schema and queries.
package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/lib/pq"
)

//go:embed schema.sql
var schema string

type Order struct {
	ID        string    `json:"id"`
	Amount    int64     `json:"amount"`
	Currency  string    `json:"currency"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type Payment struct {
	ID             string    `json:"id"`
	OrderID        string    `json:"order_id"`
	CardLast4      string    `json:"card_last4"`
	IdempotencyKey string    `json:"idempotency_key"`
	Status         string    `json:"status"`
	FailureReason  string    `json:"failure_reason,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

type PaymentEvent struct {
	PaymentID string    `json:"-"`
	Type      string    `json:"type"`
	Detail    string    `json:"detail,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type WebhookDelivery struct {
	ID            string          `json:"id"`
	PaymentID     string          `json:"payment_id"`
	EventType     string          `json:"event_type"`
	Payload       json.RawMessage `json:"payload"`
	Status        string          `json:"status"`
	Attempts      int             `json:"attempts"`
	LastError     string          `json:"last_error,omitempty"`
	NextAttemptAt time.Time       `json:"next_attempt_at"`
}

// PaymentWithTrace is a payment plus amount, events and webhooks, for the UI.
type PaymentWithTrace struct {
	Payment
	Amount   int64             `json:"amount"`
	Currency string            `json:"currency"`
	Events   []PaymentEvent    `json:"events"`
	Webhooks []WebhookDelivery `json:"webhooks"`
}

// PaymentResult is everything FinishPayment writes for one payment.
type PaymentResult struct {
	PaymentID      string
	OrderID        string
	Status         string
	FailureReason  string // empty when approved
	OrderStatus    string
	WebhookEvent   string // empty: no webhook is queued
	WebhookPayload []byte
}

// PaymentKey is the per-payment data reconciliation needs.
type PaymentKey struct {
	IdempotencyKey string
	Status         string
}

type Store struct {
	db *sql.DB
}

// Open connects and applies schema.sql.
func Open(ctx context.Context, databaseURL string) (*Store, error) {
	db, err := sql.Open("postgres", databaseURL)
	if err != nil {
		return nil, err
	}
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	if _, err := db.ExecContext(ctx, schema); err != nil {
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	return &Store{db: db}, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

// CreateOrder inserts an order with status "created".
func (s *Store) CreateOrder(ctx context.Context, amount int64, currency string) (Order, error) {
	o := Order{ID: newID("ord"), Amount: amount, Currency: currency, Status: "created"}
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO orders (id, amount, currency) VALUES ($1, $2, $3) RETURNING created_at`,
		o.ID, o.Amount, o.Currency).Scan(&o.CreatedAt)
	return o, err
}

// GetOrder returns the order, or sql.ErrNoRows.
func (s *Store) GetOrder(ctx context.Context, id string) (Order, error) {
	var o Order
	err := s.db.QueryRowContext(ctx,
		`SELECT id, amount, currency, status, created_at FROM orders WHERE id = $1`, id).
		Scan(&o.ID, &o.Amount, &o.Currency, &o.Status, &o.CreatedAt)
	return o, err
}

// CreatePayment inserts a payment with status "authorizing".
func (s *Store) CreatePayment(ctx context.Context, orderID, cardLast4, idempotencyKey string) (Payment, error) {
	p := Payment{ID: newID("pay"), OrderID: orderID, CardLast4: cardLast4,
		IdempotencyKey: idempotencyKey, Status: "authorizing"}
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO payments (id, order_id, card_last4, idempotency_key) VALUES ($1, $2, $3, $4)
		 RETURNING created_at, updated_at`,
		p.ID, p.OrderID, p.CardLast4, p.IdempotencyKey).Scan(&p.CreatedAt, &p.UpdatedAt)
	return p, err
}

// GetPayment returns the payment, or sql.ErrNoRows.
func (s *Store) GetPayment(ctx context.Context, id string) (Payment, error) {
	var p Payment
	err := s.db.QueryRowContext(ctx,
		`SELECT id, order_id, card_last4, idempotency_key, status, COALESCE(failure_reason, ''),
		        created_at, updated_at
		 FROM payments WHERE id = $1`, id).
		Scan(&p.ID, &p.OrderID, &p.CardLast4, &p.IdempotencyKey, &p.Status, &p.FailureReason,
			&p.CreatedAt, &p.UpdatedAt)
	return p, err
}

// FinishPayment saves the payment status, the order status and the webhook
// in one transaction, so a crash can't leave a finished payment without its
// webhook (outbox pattern).
func (s *Store) FinishPayment(ctx context.Context, r PaymentResult) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() // no-op after Commit

	if _, err := tx.ExecContext(ctx,
		`UPDATE payments SET status = $2, failure_reason = NULLIF($3, ''), updated_at = now()
		 WHERE id = $1`, r.PaymentID, r.Status, r.FailureReason); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE orders SET status = $2 WHERE id = $1`, r.OrderID, r.OrderStatus); err != nil {
		return err
	}
	if r.WebhookEvent != "" {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO webhook_deliveries (id, payment_id, event_type, payload)
			 VALUES ($1, $2, $3, $4)`, newID("wh"), r.PaymentID, r.WebhookEvent, r.WebhookPayload); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListPaymentKeys returns the key and status of every payment, oldest first.
func (s *Store) ListPaymentKeys(ctx context.Context) ([]PaymentKey, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT idempotency_key, status FROM payments ORDER BY created_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PaymentKey
	for rows.Next() {
		var k PaymentKey
		if err := rows.Scan(&k.IdempotencyKey, &k.Status); err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// ListPayments returns recent payments, newest first, with events and webhooks.
func (s *Store) ListPayments(ctx context.Context, limit int) ([]PaymentWithTrace, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT p.id, p.order_id, p.card_last4, p.idempotency_key, p.status, COALESCE(p.failure_reason, ''),
		        p.created_at, p.updated_at, o.amount, o.currency
		 FROM payments p JOIN orders o ON o.id = p.order_id
		 ORDER BY p.created_at DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []PaymentWithTrace{} // [] not null in JSON when empty
	var ids []string
	for rows.Next() {
		var p PaymentWithTrace
		if err := rows.Scan(&p.ID, &p.OrderID, &p.CardLast4, &p.IdempotencyKey, &p.Status, &p.FailureReason,
			&p.CreatedAt, &p.UpdatedAt, &p.Amount, &p.Currency); err != nil {
			return nil, err
		}
		p.Events = []PaymentEvent{}
		p.Webhooks = []WebhookDelivery{}
		out = append(out, p)
		ids = append(ids, p.ID)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return out, nil
	}

	byID := map[string]*PaymentWithTrace{}
	for i := range out {
		byID[out[i].ID] = &out[i]
	}

	evRows, err := s.db.QueryContext(ctx,
		`SELECT payment_id, type, detail, created_at FROM payment_events
		 WHERE payment_id = ANY($1) ORDER BY id`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer evRows.Close()
	for evRows.Next() {
		var e PaymentEvent
		if err := evRows.Scan(&e.PaymentID, &e.Type, &e.Detail, &e.CreatedAt); err != nil {
			return nil, err
		}
		byID[e.PaymentID].Events = append(byID[e.PaymentID].Events, e)
	}

	whRows, err := s.db.QueryContext(ctx,
		`SELECT id, payment_id, event_type, payload, status, attempts, COALESCE(last_error, ''), next_attempt_at
		 FROM webhook_deliveries WHERE payment_id = ANY($1) ORDER BY created_at`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer whRows.Close()
	for whRows.Next() {
		var d WebhookDelivery
		if err := whRows.Scan(&d.ID, &d.PaymentID, &d.EventType, &d.Payload, &d.Status,
			&d.Attempts, &d.LastError, &d.NextAttemptAt); err != nil {
			return nil, err
		}
		byID[d.PaymentID].Webhooks = append(byID[d.PaymentID].Webhooks, d)
	}
	return out, nil
}

// AddEvent appends a row to the payment's event log.
func (s *Store) AddEvent(ctx context.Context, paymentID, eventType, detail string) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO payment_events (payment_id, type, detail) VALUES ($1, $2, $3)`,
		paymentID, eventType, detail)
	return err
}

// ResetAll truncates every table.
func (s *Store) ResetAll(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx,
		`TRUNCATE webhook_deliveries, payment_events, payments, orders RESTART IDENTITY CASCADE`)
	return err
}

// ClaimDueWebhooks locks due deliveries and returns them with the open tx.
// SKIP LOCKED so more than one dispatcher can run at once.
func (s *Store) ClaimDueWebhooks(ctx context.Context, limit int) ([]WebhookDelivery, *sql.Tx, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT id, payment_id, event_type, payload, status, attempts, COALESCE(last_error, ''), next_attempt_at
		 FROM webhook_deliveries
		 WHERE status = 'pending' AND next_attempt_at <= now()
		 ORDER BY next_attempt_at
		 LIMIT $1
		 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		tx.Rollback()
		return nil, nil, err
	}
	defer rows.Close()

	var out []WebhookDelivery
	for rows.Next() {
		var d WebhookDelivery
		if err := rows.Scan(&d.ID, &d.PaymentID, &d.EventType, &d.Payload, &d.Status,
			&d.Attempts, &d.LastError, &d.NextAttemptAt); err != nil {
			tx.Rollback()
			return nil, nil, err
		}
		out = append(out, d)
	}
	return out, tx, nil
}

// MarkWebhookDelivered marks the delivery as delivered.
func (s *Store) MarkWebhookDelivered(ctx context.Context, tx *sql.Tx, id string) error {
	_, err := tx.ExecContext(ctx,
		`UPDATE webhook_deliveries SET status = 'delivered', attempts = attempts + 1, updated_at = now()
		 WHERE id = $1`, id)
	return err
}

// MarkWebhookFailed schedules a retry, or marks it failed if exhausted.
func (s *Store) MarkWebhookFailed(ctx context.Context, tx *sql.Tx, id, cause string, nextAttempt time.Time, exhausted bool) error {
	status := "pending"
	if exhausted {
		status = "failed"
	}
	_, err := tx.ExecContext(ctx,
		`UPDATE webhook_deliveries
		 SET status = $2, attempts = attempts + 1, last_error = $3, next_attempt_at = $4, updated_at = now()
		 WHERE id = $1`, id, status, cause, nextAttempt)
	return err
}

// newID returns something like pay_9f2c4a1d8e3b7f60.
func newID(prefix string) string {
	b := make([]byte, 8)
	rand.Read(b)
	return prefix + "_" + hex.EncodeToString(b)
}
