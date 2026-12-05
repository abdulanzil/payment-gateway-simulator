// Test merchant. Receives webhooks, checks the signature, and can be turned
// off to test gateway retries.
package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
)

type merchant struct {
	mu        sync.Mutex
	accepting bool
	secret    []byte
	log       *slog.Logger
}

// main starts the merchant on :8082.
func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	m := &merchant{accepting: true, secret: []byte(env("WEBHOOK_SECRET", "dev-secret")), log: log}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhooks/payments", m.receiveWebhook)
	mux.HandleFunc("GET /status", m.status)
	mux.HandleFunc("POST /toggle", m.toggle)
	mux.HandleFunc("POST /reset", m.reset)

	addr := ":8082"
	log.Info("merchant listening", "addr", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
}

// receiveWebhook accepts a webhook if the merchant is on and the signature is valid.
func (m *merchant) receiveWebhook(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	accepting := m.accepting
	m.mu.Unlock()

	if !accepting {
		m.log.Warn("webhook rejected: merchant offline")
		http.Error(w, "merchant offline", http.StatusServiceUnavailable)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if !m.verify(body, r.Header.Get("X-Gateway-Signature")) {
		m.log.Warn("webhook rejected: bad signature")
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}

	m.log.Info("webhook accepted", "event", r.Header.Get("X-Gateway-Event"), "body", string(body))
	w.WriteHeader(http.StatusOK)
}

// verify checks the HMAC (constant-time compare).
func (m *merchant) verify(body []byte, signature string) bool {
	mac := hmac.New(sha256.New, m.secret)
	mac.Write(body)
	expected := hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(expected), []byte(signature))
}

// status reports whether webhooks are being accepted.
func (m *merchant) status(w http.ResponseWriter, _ *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	json.NewEncoder(w).Encode(map[string]bool{"accepting": m.accepting})
}

// toggle switches webhook receiving on or off.
func (m *merchant) toggle(w http.ResponseWriter, _ *http.Request) {
	m.mu.Lock()
	m.accepting = !m.accepting
	accepting := m.accepting
	m.mu.Unlock()
	m.log.Info("merchant toggled", "accepting", accepting)
	json.NewEncoder(w).Encode(map[string]bool{"accepting": accepting})
}

// reset turns webhook receiving back on.
func (m *merchant) reset(w http.ResponseWriter, _ *http.Request) {
	m.mu.Lock()
	m.accepting = true
	m.mu.Unlock()
	m.log.Info("merchant reset: accepting")
	json.NewEncoder(w).Encode(map[string]bool{"accepting": true})
}

// env returns the env var, or fallback if it's empty.
func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
