// Package payments authorizes payments and reconciles them against the bank.
package payments

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"gateway/internal/bank"
	"gateway/internal/store"
)

// Failure reasons returned by the API.
const (
	ReasonBankTimeout     = "bank_timeout"     // status unknown
	ReasonBankError       = "bank_error"       // status unknown
	ReasonBankUnreachable = "bank_unreachable" // status failed
)

// ErrOrderNotFound is returned by Pay for an unknown order id.
var ErrOrderNotFound = errors.New("order not found")

type Service struct {
	store *store.Store
	bank  *bank.Client
}

// NewService returns a Service using the given store and bank client.
func NewService(s *store.Store, b *bank.Client) *Service {
	return &Service{store: s, bank: b}
}

// Pay authorizes a payment against the bank and records the result
// (authorizing -> approved/declined/failed/unknown).
// No automatic retry: without the same idempotency key a retry could
// charge twice. Pass an old key to retry safely, or "" for a new one.
//
// "unknown" means the bank got the request but we never saw its answer
// (timeout or 5xx), so it may have charged. No webhook is sent for it. It is
// resolved by retrying with the same key; reconciliation finds it if the bank
// charged.
func (s *Service) Pay(ctx context.Context, orderID, cardNumber, idempotencyKey string) (store.Payment, error) {
	order, err := s.store.GetOrder(ctx, orderID)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Payment{}, ErrOrderNotFound
	}
	if err != nil {
		return store.Payment{}, fmt.Errorf("get order %s: %w", orderID, err)
	}

	if idempotencyKey == "" {
		idempotencyKey = newKey()
	}

	p, err := s.store.CreatePayment(ctx, order.ID, last4(cardNumber), idempotencyKey)
	if err != nil {
		return store.Payment{}, err
	}
	s.event(ctx, p.ID, "payment.created", fmt.Sprintf("%d %s for %s", order.Amount, order.Currency, order.ID))
	s.event(ctx, p.ID, "idempotency.key", idempotencyKey)

	s.event(ctx, p.ID, "bank.authorize_sent", "")
	started := time.Now()
	res, bankErr := s.bank.Authorize(ctx, bank.AuthorizeRequest{
		Amount:         order.Amount,
		Currency:       order.Currency,
		CardNumber:     cardNumber,
		Reference:      p.ID,
		IdempotencyKey: idempotencyKey,
	})
	elapsed := time.Since(started).Round(time.Millisecond)

	status, reason := outcome(res, bankErr)
	s.event(ctx, p.ID, "bank."+status, fmt.Sprintf("after %s", elapsed))

	result := store.PaymentResult{
		PaymentID:     p.ID,
		OrderID:       order.ID,
		Status:        status,
		FailureReason: reason,
		OrderStatus:   "paid",
	}
	if status != "approved" {
		result.OrderStatus = "payment_" + status
	}
	if status != "unknown" {
		payload, err := webhookPayload(p.ID, order.ID, status, reason)
		if err != nil {
			return store.Payment{}, err
		}
		result.WebhookEvent = "payment." + status
		result.WebhookPayload = payload
	}
	if err := s.store.FinishPayment(ctx, result); err != nil {
		return store.Payment{}, err
	}

	if status == "unknown" {
		s.event(ctx, p.ID, "webhook.held", "retry with the same key or reconcile")
	} else {
		s.event(ctx, p.ID, "webhook.queued", "payment."+status)
	}

	p.Status = status
	p.FailureReason = reason
	return p, nil
}

// outcome converts the bank result into a payment status and reason.
func outcome(res bank.AuthorizeResponse, err error) (status, reason string) {
	switch {
	case errors.Is(err, bank.ErrTimeout):
		return "unknown", ReasonBankTimeout
	case errors.Is(err, bank.ErrServerError):
		return "unknown", ReasonBankError
	case errors.Is(err, bank.ErrUnavailable):
		return "failed", ReasonBankUnreachable
	case err != nil:
		return "failed", err.Error()
	case res.Approved:
		return "approved", ""
	default:
		return "declined", res.Reason
	}
}

// ReconRow is one bank charge next to the gateway status for the same key.
type ReconRow struct {
	Key           string `json:"key"`
	Amount        int64  `json:"amount"`
	BankStatus    string `json:"bank_status"`
	GatewayStatus string `json:"gateway_status"`
	Verdict       string `json:"verdict"` // matched | orphan | reversed
}

// ReconReport is what Reconcile returns.
type ReconReport struct {
	Rows        []ReconRow `json:"rows"`
	BankDebited int64      `json:"bank_debited"`
	OrphanTotal int64      `json:"orphan_total"`
	OrphanCount int        `json:"orphan_count"`
}

// Reconcile matches bank charges to gateway payments by idempotency key.
// A charge with no approved payment is an orphan and should be reversed.
func (s *Service) Reconcile(ctx context.Context) (ReconReport, error) {
	charges, err := s.bank.Ledger(ctx)
	if err != nil {
		return ReconReport{}, err
	}
	keys, err := s.store.ListPaymentKeys(ctx)
	if err != nil {
		return ReconReport{}, err
	}

	// One key can have several payments (retries). If any was approved, use that.
	statusByKey := map[string]string{}
	for _, k := range keys {
		if statusByKey[k.IdempotencyKey] != "approved" {
			statusByKey[k.IdempotencyKey] = k.Status
		}
	}

	var report ReconReport
	for _, ch := range charges {
		row := ReconRow{Key: ch.Key, Amount: ch.Amount, BankStatus: ch.Status, GatewayStatus: statusByKey[ch.Key]}
		switch {
		case ch.Status == "reversed":
			row.Verdict = "reversed"
		case row.GatewayStatus == "approved":
			row.Verdict = "matched"
			report.BankDebited += ch.Amount
		default:
			row.Verdict = "orphan"
			if row.GatewayStatus == "" {
				row.GatewayStatus = "no record"
			}
			report.BankDebited += ch.Amount
			report.OrphanTotal += ch.Amount
			report.OrphanCount++
		}
		report.Rows = append(report.Rows, row)
	}
	return report, nil
}

// Settle reverses all orphan charges and returns how many were reversed.
func (s *Service) Settle(ctx context.Context) (int, error) {
	report, err := s.Reconcile(ctx)
	if err != nil {
		return 0, err
	}
	reversed := 0
	for _, row := range report.Rows {
		if row.Verdict != "orphan" {
			continue
		}
		if err := s.bank.Reverse(ctx, row.Key); err != nil {
			return reversed, err
		}
		reversed++
	}
	return reversed, nil
}

// webhookPayload builds the JSON body of a payment.<status> webhook.
func webhookPayload(paymentID, orderID, status, reason string) ([]byte, error) {
	return json.Marshal(map[string]string{
		"payment_id":     paymentID,
		"order_id":       orderID,
		"status":         status,
		"failure_reason": reason,
	})
}

// event writes to the audit log. Errors are ignored on purpose so a
// logging failure doesn't break a payment.
func (s *Service) event(ctx context.Context, paymentID, eventType, detail string) {
	_ = s.store.AddEvent(ctx, paymentID, eventType, detail)
}

// newKey returns a random key like idem_9f2c4a1d8e3b7f60.
func newKey() string {
	b := make([]byte, 8)
	rand.Read(b)
	return "idem_" + hex.EncodeToString(b)
}

// last4 returns the last 4 digits of the card number.
func last4(cardNumber string) string {
	if len(cardNumber) < 4 {
		return cardNumber
	}
	return cardNumber[len(cardNumber)-4:]
}
