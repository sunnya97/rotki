# Beanapp sidecar spike

This fork adds a narrow Beanapp-facing endpoint on top of rotki's existing
backend:

```http
POST /api/1/beanapp/v1/wallet-events
```

Request:

```json
{
  "chain": "ethereum",
  "address": "0x...",
  "label": "Main wallet",
  "limit": 50,
  "sync": true
}
```

Response shape:

```json
{
  "result": {
    "chain": "ethereum",
    "address": "0x...",
    "warnings": [],
    "events": [
      {
        "event_identifier": "...",
        "tx_hash": "0x...",
        "chain": "ethereum",
        "event_type": "swap",
        "occurred_at": "2026-01-02T03:04:05Z",
        "narration": "Swap 1 WETH for 2500 USDC",
        "legs": [
          {"role": "sent", "asset_symbol": "WETH", "amount": "1"},
          {"role": "received", "asset_symbol": "USDC", "amount": "2500"},
          {"role": "fee", "asset_symbol": "ETH", "amount": "0.00042"}
        ]
      }
    ]
  },
  "message": ""
}
```

Set `BEANAPP_ROTKI_TOKEN` to require `Authorization: Bearer <token>`.

This is intentionally a thin adapter. Rotki remains responsible for account
registration, transaction querying, and protocol decoding. Beanapp remains
responsible for storing canonical events and Beancount projection.
