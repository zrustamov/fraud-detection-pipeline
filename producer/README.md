# Producer

Replays `data/raw/creditcard.csv` into the Kafka topic `transactions` as JSON events, one event per row.

```
python producer/replay.py --rate 200 --topic transactions --bootstrap localhost:9092
```

Useful flags:

| Flag | Default | Purpose |
|---|---|---|
| `--rate` | 200 | events per second (0 disables throttling — measured ~2,930 evt/s) |
| `--max` | 0 | stop after N events (0 = all 284,807) |
| `--shuffle` | false | shuffle rows before sending (seed 42) |
| `--topic` | `transactions` | Kafka topic |
| `--bootstrap` | `localhost:9092` | Kafka bootstrap server |

Each emitted event is:

```json
{"card_id": "CARD_00042", "amount": 149.62, "event_ts": "2026-04-22T...",
 "label": 0, "V1": -1.35, "V2": -0.07, ..., "V28": -0.02}
```

Synthetic `card_id = CARD_{row_idx mod 5000}` — the dataset has no user column; this assignment gives ~57 transactions per card on average, which is what the downstream windowed aggregates need to carry signal. See [docs/report.md § 4](../docs/report.md).
