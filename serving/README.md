# Serving

FastAPI + Uvicorn scoring service.

```
uvicorn serving.app:app --host 127.0.0.1 --port 8000
```

Environment variables:

| Variable | Default | Purpose |
|---|---|---|
| `FRAUD_API_KEY` | `demo-api-key-change-me` | Required `X-API-Key` value |
| `MODEL_PATH` | `models/model.pkl` | Pickled model bundle |
| `REDIS_HOST` | `localhost` | Redis host |
| `REDIS_PORT` | `6379` | Redis port |

Endpoints:

- `GET /health` → `{"status": "ok", "feature_cols": 33}`
- `POST /score` — body: `{card_id, amount, V1..V28}`, header `X-API-Key`, returns `{fraud_probability, redis_feature_hit, rolling_features}`.

Authentication: 401 on missing **or** wrong `X-API-Key`. Each request is logged with a truncated SHA-256 hash of `card_id`, the Redis-hit flag, and the returned probability — the audit trail required by the governance discussion in [docs/report.md § 9](../docs/report.md).

Measured latency: p50 21 ms, p95 27 ms, p99 31 ms; sustained 355 req/s on a loopback benchmark.

Example:

```
curl -X POST http://127.0.0.1:8000/score \
  -H "Content-Type: application/json" \
  -H "X-API-Key: demo-api-key-change-me" \
  -d '{"card_id":"CARD_00042","amount":149.62, ... "V28":-0.02}'
```

**Note on host binding.** Uvicorn here binds to IPv4-only (`127.0.0.1`). On Windows, targeting `http://localhost:8000` from a client causes a 2-second IPv6-fallback delay. Use `127.0.0.1` explicitly. Captured in the report (§8).
