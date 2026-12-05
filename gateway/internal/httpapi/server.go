// Package httpapi has the REST handlers and serves the console UI.
package httpapi

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"

	"gateway/internal/payments"
	"gateway/internal/store"
)

//go:embed web
var webFS embed.FS

type server struct {
	store       *store.Store
	payments    *payments.Service
	bankURL     string
	merchantURL string
	log         *slog.Logger
}

// New returns the gateway's HTTP handler with all routes registered.
func New(s *store.Store, p *payments.Service, bankURL, merchantURL string, log *slog.Logger) http.Handler {
	srv := &server{store: s, payments: p, bankURL: bankURL, merchantURL: merchantURL, log: log}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/orders", srv.createOrder)
	mux.HandleFunc("POST /api/orders/{id}/pay", srv.pay)
	mux.HandleFunc("GET /api/payments", srv.listPayments)
	mux.HandleFunc("GET /api/payments/{id}", srv.getPayment)
	mux.HandleFunc("GET /api/reconcile", srv.reconcile)
	mux.HandleFunc("POST /api/settle", srv.settle)
	mux.HandleFunc("POST /api/reset", srv.reset)
	mux.HandleFunc("GET /api/wallet", srv.proxy(bankURL+"/wallet"))
	mux.HandleFunc("GET /api/bank/controls", srv.proxy(bankURL+"/controls"))
	mux.HandleFunc("POST /api/bank/controls", srv.proxy(bankURL+"/controls"))
	mux.HandleFunc("GET /api/merchant/status", srv.proxy(merchantURL+"/status"))
	mux.HandleFunc("POST /api/merchant/toggle", srv.proxy(merchantURL+"/toggle"))

	web, _ := fs.Sub(webFS, "web")
	mux.Handle("GET /", http.FileServerFS(web))
	return mux
}

// createOrder handles POST /api/orders. Amount is in paise.
func (s *server) createOrder(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Amount   int64  `json:"amount"`
		Currency string `json:"currency"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Amount <= 0 {
		httpError(w, http.StatusBadRequest, "amount must be a positive integer in minor units")
		return
	}
	if in.Currency == "" {
		in.Currency = "INR"
	}
	order, err := s.store.CreateOrder(r.Context(), in.Amount, in.Currency)
	if err != nil {
		s.fail(w, "create order", err)
		return
	}
	writeJSON(w, http.StatusCreated, order)
}

// pay handles POST /api/orders/{id}/pay.
func (s *server) pay(w http.ResponseWriter, r *http.Request) {
	var in struct {
		CardNumber     string `json:"card_number"`
		IdempotencyKey string `json:"idempotency_key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || len(in.CardNumber) < 12 {
		httpError(w, http.StatusBadRequest, "card_number is required")
		return
	}
	payment, err := s.payments.Pay(r.Context(), r.PathValue("id"), in.CardNumber, in.IdempotencyKey)
	if errors.Is(err, payments.ErrOrderNotFound) {
		httpError(w, http.StatusNotFound, "order not found")
		return
	}
	if err != nil {
		s.fail(w, "process payment", err)
		return
	}
	writeJSON(w, http.StatusOK, payment)
}

// listPayments handles GET /api/payments (latest 50, with events and webhooks).
func (s *server) listPayments(w http.ResponseWriter, r *http.Request) {
	list, err := s.store.ListPayments(r.Context(), 50)
	if err != nil {
		s.fail(w, "list payments", err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

// getPayment lets a merchant poll for status if a webhook never arrived.
func (s *server) getPayment(w http.ResponseWriter, r *http.Request) {
	p, err := s.store.GetPayment(r.Context(), r.PathValue("id"))
	if errors.Is(err, sql.ErrNoRows) {
		httpError(w, http.StatusNotFound, "payment not found")
		return
	}
	if err != nil {
		s.fail(w, "get payment", err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// reconcile handles GET /api/reconcile.
func (s *server) reconcile(w http.ResponseWriter, r *http.Request) {
	report, err := s.payments.Reconcile(r.Context())
	if err != nil {
		s.fail(w, "reconcile", err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

// settle handles POST /api/settle, reversing orphan charges.
func (s *server) settle(w http.ResponseWriter, r *http.Request) {
	reversed, err := s.payments.Settle(r.Context())
	if err != nil {
		s.fail(w, "settle", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"reversed": reversed})
}

// reset clears the gateway tables and resets the bank and merchant too.
func (s *server) reset(w http.ResponseWriter, r *http.Request) {
	if err := s.store.ResetAll(r.Context()); err != nil {
		s.fail(w, "reset store", err)
		return
	}
	post(r.Context(), s.bankURL+"/reset")
	post(r.Context(), s.merchantURL+"/reset")
	writeJSON(w, http.StatusOK, map[string]bool{"reset": true})
}

// post sends an empty POST and ignores the result.
func post(ctx context.Context, url string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return
	}
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
	}
}

// proxy forwards to the bank/merchant so the UI only talks to the gateway.
func (s *server) proxy(target string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		req, err := http.NewRequestWithContext(r.Context(), r.Method, target, r.Body)
		if err != nil {
			s.fail(w, "build proxy request", err)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			httpError(w, http.StatusBadGateway, "upstream unreachable")
			return
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}
}

// fail logs err and returns a generic 500.
func (s *server) fail(w http.ResponseWriter, action string, err error) {
	s.log.Error(action, "err", err)
	httpError(w, http.StatusInternalServerError, "internal error")
}

// writeJSON writes v as JSON with the given status code.
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

// httpError writes {"error": msg} with the given status code.
func httpError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
