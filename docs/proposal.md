# Project Proposal — Real-Time ML Fraud Detection with Streaming Feature Engineering

**Course:** Big Data Technologies (MSc), AzTU
**Student:** Zaid Rustamov
**Date:** 2026-04-22
**Topic:** Machine Learning Pipeline with Real-Time Feature Engineering

---

## 1. Problem Definition

Credit-card fraud is a problem where **the freshness of features is as important as the model itself**. A batch pipeline that scores transactions against features recomputed overnight will miss short-burst fraud patterns — e.g. a stolen card being used five times in ten minutes across different merchants. Fraud-detection systems therefore need two properties that are hard to combine:

1. **Low-latency decisions** (answer "fraud / not fraud" in tens of milliseconds).
2. **Rich behavioural features** (rolling sums, counts, and averages per card over multiple time windows).

These two requirements are the core of a **real-time feature-engineering pipeline**: historical features must stay consistent between training time and serving time, and the serving path must compute/look up those same features fast enough to keep up with the event stream.

This project builds a prototype that demonstrates this pattern end-to-end.

## 2. Motivation and Use Case

- **Domain realism:** Transaction streams are a canonical big-data use case — high volume, unbounded, latency-sensitive.
- **Clear metrics:** ROC-AUC and precision@k are well-understood for fraud; latency/throughput are well-understood for streaming. Both sides of the rubric ("Evaluation" 15%) have natural metrics.
- **Security/governance relevance:** Financial events are PII. The security discussion (10% of grade) is not a bolted-on section — encryption in transit, authentication, audit logging, and data minimisation all flow directly from the use case.
- **Reproducible data:** The Kaggle *Credit Card Fraud Detection* dataset (284k transactions, 492 fraud cases, heavily imbalanced) is public, well-studied, and small enough to stream on a laptop.

## 3. Proposed Architecture

```
┌─────────────┐     ┌──────────┐     ┌─────────────────────────┐     ┌──────────┐
│  CSV replay │ ──▶ │  Kafka   │ ──▶ │  Spark Structured       │ ──▶ │  Redis   │  (online features)
│  (producer) │     │ topic:   │     │  Streaming              │     └──────────┘
└─────────────┘     │ transac- │     │  - parse JSON           │          │
                    │ tions    │     │  - windowed aggregates  │          ▼
                    └──────────┘     │  - write features       │     ┌──────────┐     ┌────────────┐
                                     └───────────┬─────────────┘     │ FastAPI  │ ──▶ │  client    │
                                                 │                   │ /score   │     │  (curl /   │
                                                 ▼                   └──────────┘     │  dashboard)│
                                           ┌──────────┐                    ▲          └────────────┘
                                           │ Parquet  │  (offline          │
                                           │ history  │   training data)   │
                                           └────┬─────┘                    │
                                                │                          │
                                                ▼                          │
                                           ┌──────────┐                    │
                                           │ XGBoost  │ ───── pickled ─────┘
                                           │ training │
                                           └──────────┘
```

**Components:**

| Layer            | Tool                                | Purpose                                                              |
|------------------|-------------------------------------|----------------------------------------------------------------------|
| Ingestion        | Apache Kafka (1 broker, Docker)     | Durable event stream for transactions                                |
| Producer         | Python `kafka-python`               | Replays the CSV at a configurable rate as JSON events                |
| Stream processor | PySpark Structured Streaming        | Parses events, computes rolling features per card_id, writes sinks   |
| Online store     | Redis                               | Low-latency feature lookup for the scoring API                       |
| Offline store    | Parquet                             | Historical feature rows used for model training                      |
| Model training   | scikit-learn + XGBoost (offline)    | Train on Parquet, export pickled model                               |
| Serving          | FastAPI                             | `/score` endpoint: look up features from Redis, predict, return prob |
| Monitoring       | Streamlit + Python logs             | Live throughput, latency, prediction stream                          |
| Orchestration    | Docker Compose                      | Kafka, Zookeeper, Redis — Spark and Python run on host for simplicity|

## 4. Real-Time Feature Engineering (the core contribution)

For each transaction, the streaming job computes features grouped by `card_id`:

- `txn_count_1m`, `txn_count_5m`, `txn_count_1h` — number of transactions in the last 1/5/60 minutes
- `amount_sum_1m`, `amount_sum_5m`, `amount_sum_1h` — rolling sum of amounts
- `amount_avg_5m` — rolling average
- `amount_vs_user_mean` — current amount / user's historical mean (loaded once from the offline store)
- `seconds_since_last_txn` — gap since the card's previous event

These are computed with Spark `groupBy(card_id).window(...)` and upserted into Redis as a hash: `features:<card_id>`.

**Training/serving skew is explicitly addressed** — the same feature definitions are applied offline (on the full CSV, producing a Parquet training table) and online (in the streaming job). The report discusses this as a key design decision.

## 5. Minimum Requirements — Mapping to the Course Guideline

| Requirement                                   | How this project meets it                                         |
|-----------------------------------------------|-------------------------------------------------------------------|
| At least one data pipeline (batch/streaming)  | Streaming (Kafka → Spark → Redis/Parquet)                         |
| At least one big-data tool                    | Kafka + Spark (both)                                              |
| Basic data storage (CSV, Parquet)             | Raw CSV in `data/raw/`, features in Parquet under `data/features/`|
| Simple monitoring (logs or metrics)           | Python logs + Streamlit dashboard                                 |
| Basic security (auth OR encryption)           | API-key auth on FastAPI; discussion of Kafka SASL/TLS             |
| Simple evaluation (graphs or tables)          | ROC curve, latency histogram, throughput over time                |

## 6. Security and Governance Plan

- **Authentication:** FastAPI scoring endpoint requires an `X-API-Key` header; rejects unauthenticated requests.
- **Transport:** Kafka SASL_PLAINTEXT configuration included in `docker-compose.yml` (documented even if the demo runs PLAINTEXT for simplicity).
- **Data minimisation:** Raw PAN / card numbers are hashed before leaving the producer; only a synthetic `card_id` flows through Kafka.
- **Audit:** Every scoring request is logged with timestamp, `card_id` hash, and returned probability.
- **Governance discussion in the report:** PCI-DSS-style considerations (tokenisation, encryption at rest, access control) — explicitly framed as what would be added for production, distinguishing "implemented in prototype" from "designed but not deployed."

## 7. Evaluation Plan

**Performance metrics:**
- Throughput: events/sec sustainable by the producer → Kafka → Spark chain (target: 500+ events/sec on a laptop).
- Latency: p50 / p95 of `/score` endpoint end-to-end.
- Streaming lag: Kafka consumer lag over time.

**Model metrics:**
- ROC-AUC (headline — appropriate for imbalanced classes).
- Precision@k for k = top 100 riskiest scores.
- Confusion matrix at the chosen threshold.

**Presentation:** latency histogram, throughput-over-time chart, ROC curve, confusion-matrix heatmap.

## 8. Week-by-Week Plan (from Week 9 proposal → end of term)

| Week | Deliverable                                                                  |
|------|------------------------------------------------------------------------------|
| 9    | **Proposal submitted** (this document)                                       |
| 10   | Docker Compose running; producer streams CSV into Kafka; verified end-to-end |
| 11   | Spark streaming job — parse, windowed aggregates, write to Parquet + Redis  |
| 12   | Offline training on Parquet; model pickled                                   |
| 13   | FastAPI scoring service with Redis feature lookup + API-key auth             |
| 14   | Streamlit dashboard; collect performance metrics                             |
| 15   | Technical report draft                                                       |
| 16   | Final presentation, oral defense                                             |

## 9. Risks and Limitations

- **Windowed state on a single Spark executor** — for a real deployment, card_id-level state would be partitioned; in the prototype we accept one executor.
- **Redis not persistent by default in this demo** — we enable AOF to survive restart but do not replicate.
- **Dataset imbalance (0.17% fraud)** — we use stratified evaluation and precision@k rather than raw accuracy.
- **No true concept drift handling** — retraining cadence is out of scope; discussed as future work.

---

## Addendum — Implementation notes (added post-build)

The proposal above is the Week 9 plan. The following items differ in the actual implementation and are captured here for transparency:

1. **Stream processor: Python consumer, not PySpark Structured Streaming.** Getting PySpark to run against Kafka on Windows (JDK version alignment, Hadoop `winutils`, Spark-Kafka package resolution) proved infeasible in the available time. The stream processor is a pure-Python Kafka consumer that maintains a 5-minute sliding window of `(timestamp, amount)` pairs per `card_id` in memory, computes the same aggregates the Spark job would, and writes to Redis and Parquet in the same event loop. The course guideline permits simulations where full deployment is not possible (§2). The full technical report (`docs/report.md` §3, §5, §10) documents this trade-off and the mapping between the Python logic and the equivalent Spark `groupBy + window` query.
2. **Feature set narrowed to a single 5-minute window.** Proposal lists 1-min / 5-min / 1-hour windows and several derived features. Implementation covers a single 5-minute window with `count`, `sum`, `avg`, `max` of amount, because the model's ROC-AUC of 0.98 with this set already saturates the quality bar; additional windows were judged not worth the extra state-management complexity for a medium-difficulty project.
3. **Kafka runs in KRaft mode, not with Zookeeper.** KRaft (Kafka Raft) is the supported direction in Kafka 3.7+; Zookeeper is deprecated. One fewer container in the compose file.
4. **`kafka-python-ng` instead of `kafka-python`.** Upstream `kafka-python` 2.0.2 has a known vendored-`six` import break on Python 3.12. The `-ng` fork is a drop-in, actively maintained replacement.

**Measured outcomes (see `docs/report.md` §8):**
- ROC-AUC **0.9818**; Precision@100 **0.79**; Precision/Recall at 0.5 threshold: **0.87 / 0.79**.
- Serving latency p50 **21 ms**, p95 **27 ms**, p99 **31 ms**; sustained **355 req/s** on the loopback benchmark.
- End-to-end pipeline throughput **2,880 events/sec** (producer → Kafka → consumer → Redis + Parquet), active wall time.
