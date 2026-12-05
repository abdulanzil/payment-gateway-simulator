// Gateway service: orders, payments, reconciliation and merchant webhooks.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"gateway/internal/bank"
	"gateway/internal/httpapi"
	"gateway/internal/payments"
	"gateway/internal/store"
	"gateway/internal/webhooks"
)

type config struct {
	Addr               string
	DatabaseURL        string
	BankURL            string
	MerchantWebhookURL string
	WebhookSecret      string
	BankTimeout        time.Duration
}

// loadConfig reads settings from env vars, with defaults for local runs.
func loadConfig() config {
	return config{
		Addr:               env("ADDR", ":8080"),
		DatabaseURL:        env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/gateway?sslmode=disable"),
		BankURL:            env("BANK_URL", "http://localhost:8081"),
		MerchantWebhookURL: env("MERCHANT_WEBHOOK_URL", "http://localhost:8082/webhooks/payments"),
		WebhookSecret:      env("WEBHOOK_SECRET", "dev-secret"),
		BankTimeout:        3 * time.Second,
	}
}

// main wires up the services, starts the webhook dispatcher and HTTP server,
// and shuts down on SIGINT/SIGTERM.
func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	cfg := loadConfig()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, err := openStore(ctx, cfg.DatabaseURL, log)
	if err != nil {
		log.Error("connect to postgres", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	bankClient := bank.NewClient(cfg.BankURL, cfg.BankTimeout)
	paymentSvc := payments.NewService(st, bankClient)

	dispatcher := webhooks.NewDispatcher(st, cfg.MerchantWebhookURL, cfg.WebhookSecret, log)
	go dispatcher.Run(ctx)

	server := &http.Server{
		Addr:    cfg.Addr,
		Handler: httpapi.New(st, paymentSvc, cfg.BankURL, merchantBaseURL(cfg.MerchantWebhookURL), log),
	}
	go func() {
		log.Info("gateway listening", "addr", cfg.Addr)
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Error("serve", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Error("shutdown", "err", err)
	}
}

// openStore retries for a while since postgres may still be starting under compose.
func openStore(ctx context.Context, databaseURL string, log *slog.Logger) (*store.Store, error) {
	var lastErr error
	for i := 0; i < 10; i++ {
		st, err := store.Open(ctx, databaseURL)
		if err == nil {
			return st, nil
		}
		lastErr = err
		log.Warn("postgres not ready, retrying", "attempt", i+1)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return nil, lastErr
}

// merchantBaseURL turns http://host/webhooks/payments into http://host.
func merchantBaseURL(webhookURL string) string {
	return strings.TrimSuffix(webhookURL, "/webhooks/payments")
}

// env returns the env var, or fallback if it's empty.
func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
