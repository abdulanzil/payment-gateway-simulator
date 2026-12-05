# payment-gateway-simulator

Gateway + bank + merchant in Go, for playing with payment failure cases:
timeouts, lost bank responses, webhook retries and double charges.

```
browser -> gateway -> bank       (authorize, holds the wallet)
              |
              +-> postgres       (orders, payments, events, webhook queue)
              |
              +-> merchant       (receives signed webhooks)
```

## Running

```
cp .env.example .env
docker compose up --build
```

UI at http://localhost:8080. The "Guided lessons" tab walks through the
scenarios below. "Sandbox" lets you do everything by hand.

## Test cards

| Card             | Result                                                   |
|------------------|----------------------------------------------------------|
| 4242424242424242 | approved, wallet debited                                 |
| 4000000000000002 | declined (insufficient funds)                            |
| 4000000000000119 | bank returns 500 before charging (unknown)               |
| 4000000000005555 | bank replies after 5s, gateway times out at 3s (unknown) |
| 4000000000000259 | bank charges, then returns 500 (unknown)                 |

The wallet starts at ₹50,000. Amounts are stored in paise (int64).

## Scenarios

1. Happy path: approved, wallet debited, webhook delivered.
2. Decline: no money moves, webhook still sent.
3. Bank timeout: gateway gives up after 3s and marks the payment `unknown`,
   not failed, because it can't know if the bank charged. No webhook is sent.
   Here the bank request is cancelled, so nothing is charged.
4. Webhook retry: turn the merchant off and the webhook retries with backoff
   (5s, 10s, 20s, 40s). Turn it back on and it goes through. The merchant can
   also poll `GET /api/payments/{id}`.
5. Double charge: card 0259 charges but the gateway only sees a 500, so the
   payment is `unknown`. Retrying without the same idempotency key charges
   again. The reconciliation tab finds the orphan charge and "Settle" reverses
   it. Retrying with the same key just returns the earlier result from the
   bank.

"Reset everything" in the UI resets the wallet and clears all tables.

## Notes

- Authorization is never retried automatically, because a retry without the
  same idempotency key could charge twice. Webhooks are retried, since they're
  safe to repeat.
- A bank timeout or 5xx means the bank got the request but we don't know what
  it did, so the payment is `unknown` instead of `failed` and no webhook is
  sent. Retrying with the same key resolves it. Reconciliation finds it if
  the bank did charge.
  Only a connection error (the bank never got the request) is `failed`.
- The payment status, order status and webhook are written in one transaction
  (outbox pattern), so a crash can't leave a finished payment with no webhook.
- The idempotency key is sent to the bank and used as the match key for
  reconciliation.
- Webhook deliveries are claimed with `FOR UPDATE SKIP LOCKED`, so multiple
  dispatchers could run without a queue.
- Webhooks are signed with HMAC-SHA256 over the body (`X-Gateway-Signature`).

## Layout

```
gateway/   API, payments, reconciliation, webhooks, UI
bank/      fake bank: wallet, ledger, test cards
merchant/  webhook receiver
```
