# Streaming feature job

Python Kafka consumer that maintains a 5-minute sliding window of `(timestamp, amount)` pairs per `card_id`, computes aggregates on every event, and writes to two sinks.

```
python streaming/feature_job.py
```

Features computed per card on each event:

- `txn_count_5m` — number of transactions in the last 5 minutes.
- `amount_sum_5m`, `amount_avg_5m`, `amount_max_5m` — rolling amount aggregates.

Sinks:

- **Redis** — `HSET features:<card_id>` with the latest feature vector (online lookup for serving).
- **Parquet** — append one row per event to `data/features/` including the 28 PCA features from the event (offline training table).

Writing both sinks from the same event loop eliminates training/serving skew by construction — a single feature function produces both paths. See [docs/report.md § 5](../docs/report.md).

**Note on choice of Python vs PySpark.** The logic maps 1:1 onto a Spark Structured Streaming `groupBy(card_id).window("5 minutes").agg(count, sum, avg, max)` query. Python was chosen for the laptop prototype; Spark would replace this file unchanged at scale.

Measured: 1,261 events/sec sustained drain rate during the full-dataset run (285,307 events in 246 seconds).
