// Fake bank. Keeps one wallet and a charge ledger in memory. The card number
// decides what happens (see the test cards below).
package main

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

// Test cards
const (
	cardApprove      = "4242424242424242"
	cardInsufficient = "4000000000000002"
	cardServerError  = "4000000000000119" // 500 before charging
	cardSlow         = "4000000000005555" // replies after 5s
	cardChargeCrash  = "4000000000000259" // charges, then returns 500
)

// 50,000 INR in paise
const startingBalance int64 = 5_000_000

type controls struct {
	LatencyMS int  `json:"latency_ms"`
	Outage    bool `json:"outage"`
}

// charge is a ledger row. Key is the gateway's idempotency key, which
// reconciliation matches on.
type charge struct {
	ID        string    `json:"id"`
	Key       string    `json:"key"`
	Reference string    `json:"reference"`
	Amount    int64     `json:"amount"`
	Status    string    `json:"status"` // charged | reversed
	CreatedAt time.Time `json:"created_at"`
}

// result is cached per idempotency key so a retry gets the same answer.
type result struct {
	Approved bool   `json:"approved"`
	Reason   string `json:"reason,omitempty"`
}

type bank struct {
	mu       sync.Mutex
	controls controls
	balance  int64
	charges  []charge
	seenKeys map[string]result
	seq      int
	log      *slog.Logger
}

// main starts the bank on :8081.
func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	b := &bank{balance: startingBalance, seenKeys: map[string]result{}, log: log}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /authorize", b.authorize)
	mux.HandleFunc("GET /controls", b.getControls)
	mux.HandleFunc("POST /controls", b.setControls)
	mux.HandleFunc("GET /wallet", b.getWallet)
	mux.HandleFunc("GET /ledger", b.getLedger)
	mux.HandleFunc("POST /reverse", b.reverse)
	mux.HandleFunc("POST /reset", b.reset)

	addr := ":8081"
	log.Info("bank listening", "addr", addr, "balance", startingBalance)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
}

type authorizeRequest struct {
	Amount         int64  `json:"amount"`
	Currency       string `json:"currency"`
	CardNumber     string `json:"card_number"`
	Reference      string `json:"reference"`
	IdempotencyKey string `json:"idempotency_key"`
}

// authorize handles POST /authorize. The card number decides the outcome.
func (b *bank) authorize(w http.ResponseWriter, r *http.Request) {
	var req authorizeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	// seen this key before: return the stored result, don't charge again
	if req.IdempotencyKey != "" {
		b.mu.Lock()
		cached, seen := b.seenKeys[req.IdempotencyKey]
		b.mu.Unlock()
		if seen {
			b.log.Info("idempotent replay", "key", req.IdempotencyKey, "approved", cached.Approved)
			writeJSON(w, http.StatusOK, cached)
			return
		}
	}

	b.mu.Lock()
	c := b.controls
	b.mu.Unlock()

	if c.Outage {
		b.log.Warn("authorize rejected: outage mode", "card", last4(req.CardNumber))
		http.Error(w, "bank offline", http.StatusServiceUnavailable)
		return
	}

	// if the gateway times out first, ctx is cancelled and we return without charging
	delay := time.Duration(c.LatencyMS) * time.Millisecond
	if req.CardNumber == cardSlow && delay < 5*time.Second {
		delay = 5 * time.Second
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			b.log.Warn("authorize abandoned: caller gave up", "card", last4(req.CardNumber))
			return
		}
	}

	// fail before touching the wallet
	if req.CardNumber == cardServerError {
		b.log.Warn("authorize failed: server error card", "card", last4(req.CardNumber))
		http.Error(w, "internal bank error", http.StatusInternalServerError)
		return
	}

	approved, reason := decide(req.CardNumber)
	if !approved {
		res := result{Approved: false, Reason: reason}
		b.remember(req.IdempotencyKey, res)
		b.log.Info("authorize declined", "card", last4(req.CardNumber), "reason", reason)
		writeJSON(w, http.StatusOK, res)
		return
	}

	// debit and record the charge
	b.mu.Lock()
	// check again under the lock in case a request with the same key got here first
	if cached, seen := b.seenKeys[req.IdempotencyKey]; seen && req.IdempotencyKey != "" {
		b.mu.Unlock()
		writeJSON(w, http.StatusOK, cached)
		return
	}
	if b.balance < req.Amount {
		b.mu.Unlock()
		res := result{Approved: false, Reason: "insufficient_funds"}
		b.remember(req.IdempotencyKey, res)
		b.log.Info("authorize declined: wallet empty", "card", last4(req.CardNumber))
		writeJSON(w, http.StatusOK, res)
		return
	}
	b.balance -= req.Amount
	b.seq++
	ch := charge{
		ID:        newID("chg", b.seq),
		Key:       req.IdempotencyKey,
		Reference: req.Reference,
		Amount:    req.Amount,
		Status:    "charged",
		CreatedAt: time.Now(),
	}
	b.charges = append(b.charges, ch)
	if req.IdempotencyKey != "" {
		b.seenKeys[req.IdempotencyKey] = result{Approved: true}
	}
	balance := b.balance
	b.mu.Unlock()
	b.log.Info("charged", "card", last4(req.CardNumber), "amount", req.Amount, "balance", balance)

	// Money is already taken but the gateway gets a 500 and marks the payment
	// failed. Reconciliation has to find this one.
	if req.CardNumber == cardChargeCrash {
		b.log.Warn("charge committed but response lost", "card", last4(req.CardNumber))
		http.Error(w, "internal bank error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, result{Approved: true})
}

// remember stores the decision for key (no-op if key is empty).
func (b *bank) remember(key string, res result) {
	if key == "" {
		return
	}
	b.mu.Lock()
	b.seenKeys[key] = res
	b.mu.Unlock()
}

// decide returns the outcome for a card number (only 0002 is declined).
func decide(cardNumber string) (approved bool, reason string) {
	if cardNumber == cardInsufficient {
		return false, "insufficient_funds"
	}
	return true, ""
}

// getControls returns the current latency/outage settings.
func (b *bank) getControls(w http.ResponseWriter, _ *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	writeJSON(w, http.StatusOK, b.controls)
}

// setControls replaces the latency/outage settings.
func (b *bank) setControls(w http.ResponseWriter, r *http.Request) {
	var c controls
	if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	b.mu.Lock()
	b.controls = c
	b.mu.Unlock()
	b.log.Info("controls updated", "latency_ms", c.LatencyMS, "outage", c.Outage)
	writeJSON(w, http.StatusOK, c)
}

// getWallet returns the wallet balance in paise.
func (b *bank) getWallet(w http.ResponseWriter, _ *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]int64{"balance": b.balance})
}

// getLedger returns the balance and every charge.
func (b *bank) getLedger(w http.ResponseWriter, _ *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	list := make([]charge, len(b.charges))
	copy(list, b.charges)
	writeJSON(w, http.StatusOK, map[string]any{"balance": b.balance, "charges": list})
}

// reverse refunds the charge with the given key.
func (b *bank) reverse(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Key string `json:"key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := range b.charges {
		if b.charges[i].Key == in.Key && b.charges[i].Status == "charged" {
			b.charges[i].Status = "reversed"
			b.balance += b.charges[i].Amount
			delete(b.seenKeys, in.Key)
			b.log.Info("charge reversed", "key", in.Key, "amount", b.charges[i].Amount, "balance", b.balance)
			writeJSON(w, http.StatusOK, map[string]any{"reversed": true, "balance": b.balance})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"reversed": false})
}

// reset restores the starting balance and clears all state.
func (b *bank) reset(w http.ResponseWriter, _ *http.Request) {
	b.mu.Lock()
	b.balance = startingBalance
	b.charges = nil
	b.seenKeys = map[string]result{}
	b.controls = controls{}
	b.seq = 0
	b.mu.Unlock()
	b.log.Info("bank reset", "balance", startingBalance)
	writeJSON(w, http.StatusOK, map[string]int64{"balance": startingBalance})
}

// writeJSON writes v as JSON with the given status code.
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

// newID returns something like chg_142530_3 (time + sequence number).
func newID(prefix string, n int) string {
	return prefix + "_" + time.Now().Format("150405") + "_" + strconv.Itoa(n)
}

// last4 returns the last 4 digits of the card number, for logs.
func last4(cardNumber string) string {
	if len(cardNumber) < 4 {
		return cardNumber
	}
	return cardNumber[len(cardNumber)-4:]
}
