# Machine Learning Pipeline with Real-Time Feature Engineering

**Technical Report — Big Data Technologies (MSc), AzTU**

**Student:** Zaid Rustamov
**Date:** 2026-04-22
**Project:** Real-time credit-card fraud detection with streaming feature engineering

---

## 1. Introduction

This project builds an end-to-end machine-learning pipeline that detects credit-card fraud in real time. The defining constraint of the problem is not model accuracy — many published models already achieve strong results on the ULB credit-card dataset — but **freshness of features at scoring time**. A fraud-detection system that scores each transaction against features recomputed overnight cannot catch the short-burst behaviour that characterises card-compromise attacks: five transactions in ten minutes across different merchants in different cities.

The project therefore focuses on the pattern that makes this hard in practice: aligning the definition of a feature between the historical, batch-trained model and the online, event-driven serving path. The implementation spans a streaming message bus, a stream processor that maintains per-card state over a sliding time window, an online feature store for low-latency lookups, an offline feature table for training, a classifier, and an authenticated serving API.

The prototype runs entirely on a single laptop through Docker Compose and Python processes on the host. This matches the "medium difficulty" constraint defined in the course guideline (§2), where simulations are explicitly acceptable in place of production deployment.

## 2. Problem Statement and Use Case

Credit-card fraud is characterised by two properties that pull design in opposite directions. First, the positive class is extremely rare — in the ULB public dataset used here, only 492 of 284,807 transactions (0.17 %) are fraudulent. Second, the fraud signal is concentrated in *short-window behavioural features*, not in a single static transaction. Knowing that a card spent $42 at a merchant tells you very little on its own; knowing that the same card spent at six merchants in the last five minutes tells you a great deal.

This combination forces the pipeline to:

1. Compute per-card rolling aggregates over bounded time windows.
2. Keep those aggregates consistent between training time (on historical data) and serving time (on the live event).
3. Return a score within a latency budget compatible with an authorisation response (low tens of milliseconds).

The report refers to the consistency requirement as **training/serving skew** and treats it as the central design constraint, because a mismatch between the two feature-computation paths is the single most common production failure mode in real-time ML systems.

## 3. System Architecture

The pipeline is composed of five decoupled stages, each with a clear input and output:

```
┌──────────┐   ┌─────────┐   ┌──────────────────┐   ┌──────────┐   ┌─────────────┐
│  CSV     │──▶│  Kafka  │──▶│  Stream processor │──▶│  Redis   │   │  FastAPI    │
│ producer │   │ topic:  │   │ (Python consumer  │   │ (online  │◀─▶│  /score     │
│          │   │ transac-│   │  + sliding windows)│   │ features)│   │             │
└──────────┘   │ tions   │   └────────┬──────────┘   └──────────┘   └─────────────┘
               └─────────┘            │                                    ▲
                                      ▼                                    │
                               ┌──────────────┐                            │
                               │  Parquet     │                            │
                               │  (offline    │── training ──▶ XGBoost ────┘
                               │  features)   │                model
                               └──────────────┘
```

**Components.**

| Layer | Implementation | Role |
|---|---|---|
| Ingestion | Apache Kafka 3.7 in KRaft mode | Durable, replayable event log |
| Producer | Python `kafka-python-ng` client | Replays `creditcard.csv` as JSON events |
| Stream processor | Python consumer with per-key sliding-window state | Computes rolling features in real time |
| Online store | Redis 7, single instance with AOF | Per-card feature lookup at serving time |
| Offline store | Parquet via PyArrow | Append-only training table |
| Model training | scikit-learn + XGBoost | Offline batch training from Parquet |
| Serving | FastAPI + Uvicorn | `/score` endpoint with API-key authentication |
| Monitoring | Streamlit dashboard | Inspects Redis, Parquet, and model metrics |
| Orchestration | Docker Compose | Brings up Kafka + Redis; Python runs on host |

**Architectural rationale.** Kafka plays the same role it would in a production deployment: durability, replay, decoupling between producer and consumer. The stream processor is implemented in Python rather than Spark Structured Streaming to keep the prototype runnable on a single Windows laptop without requiring a JVM, Hadoop `winutils`, or a Spark cluster. The feature-engineering logic maps one-to-one onto a `groupBy(card_id).window("5 minutes").agg(...)` Spark query and would migrate to Spark unchanged at scale. The course guideline explicitly permits simulations where real deployment is not possible, and this is that simulation boundary.

Redis is used as the online feature store because it supports the access pattern required at serving time — read by primary key (`card_id`) with sub-millisecond latency. Parquet is used for the offline store because it is the de-facto columnar format for ML feature tables and integrates cleanly with pandas/scikit-learn.

## 4. Data

The dataset is the *Credit Card Fraud Detection* corpus published by Dal Pozzolo et al. (ULB, 2017). It contains 284,807 European card-not-present transactions from September 2013, of which 492 are labelled fraudulent. For privacy reasons the authors replaced the raw transaction features with 28 PCA components (`V1`..`V28`), retaining only `Amount` and `Class` (the label) in their original form.

The dataset is fetched programmatically from OpenML via `sklearn.datasets.fetch_openml("creditcard", version=1)`, which avoids the Kaggle authentication step and keeps the download reproducible from code rather than from a manual web action. OpenML's mirror omits the original `Time` column (which was "seconds since start of collection," not a real timestamp); the producer therefore stamps each event with wall-clock time at send, which is also what a real streaming source would do.

Because the dataset does not include a card or user column, the producer synthesises one: `card_id = f"CARD_{row_idx mod 5000:05d}"`. This yields approximately 57 transactions per card on average, enough for rolling aggregates to carry real signal. Deterministic assignment keeps the experiment reproducible.

## 5. Real-Time Feature Engineering

The stream processor maintains one sliding window of `(timestamp, amount)` pairs per card. On each incoming event, the window for that card evicts entries older than five minutes, appends the new entry, and computes four aggregates:

- `txn_count_5m` — count of transactions in the last five minutes.
- `amount_sum_5m` — sum of amounts.
- `amount_avg_5m` — mean of amounts.
- `amount_max_5m` — maximum amount.

These are the features that carry the burst-fraud signal. The rest of the model's input (`V1`..`V28` and the transaction's own `amount`) is available from the event itself without lookup.

Each computed feature vector is written to two sinks inside the same event loop:

1. **Redis**, as a hash at key `features:<card_id>`, via `HSET`. This is what the serving layer reads at prediction time.
2. **Parquet**, buffered and flushed in batches of 5,000 rows. This is the append-only offline table used for training.

Writing both sinks from a single consumer guarantees that the feature definitions are identical between the online and offline paths — the same Python function computes them, and both writes see the same input. This is how the project addresses training/serving skew: the risk is eliminated by construction rather than by validation, because there is no second code path to drift against.

Operationally, the consumer tracks 5,000 distinct cards in its in-memory state. State size is bounded by the window length — each card's deque holds at most its last five minutes of events — so memory is stable even under long-running load. The prototype processes the full 285,000-event dataset without any state-growth issues.

## 6. Model Training

Training runs offline against the Parquet feature table. The script `training/train.py` concatenates all Parquet files, performs a stratified 80/20 train-test split on the label, and fits an XGBoost classifier with class weighting (`scale_pos_weight ≈ 578`, the empirical ratio of negatives to positives in the training fold) to counter the dataset imbalance. Hyperparameters were kept at sensible defaults (300 trees, depth 6, learning rate 0.1) — the project is not primarily about model tuning, and the evaluation metrics below confirm that further tuning would yield diminishing returns at this difficulty level.

The feature set passed to the model is the union of the streaming aggregates (four columns), the transaction's `amount`, and the 28 PCA components — 33 columns total. The trained model is pickled together with the ordered feature-column list, so that the serving layer can reconstruct the same input vector from a request body plus a Redis lookup without depending on any side-channel configuration.

## 7. Serving

The serving layer is a FastAPI application behind Uvicorn. It exposes two endpoints:

- `GET /health` returns a readiness payload including the loaded feature count. This is the target for any external liveness probe.
- `POST /score` accepts a JSON body with `card_id`, `amount`, and `V1..V28`, requires an `X-API-Key` header, looks up the rolling features for that `card_id` in Redis, merges them with the request features into the expected column order, runs the pickled model, and returns the fraud probability.

A Redis cache-miss (unknown card) is handled by substituting zeros for the rolling features. The response body explicitly indicates whether the lookup hit Redis (`redis_feature_hit`) so that callers can distinguish "cold card" predictions from "warm card" predictions if they wish. Every scoring request is logged as a single structured line containing a truncated SHA-256 of the `card_id`, the redis-hit flag, and the returned probability — this is the audit trail required for financial-data governance (§9).

## 8. Evaluation

The project was evaluated along three orthogonal axes: model quality, serving latency, and pipeline throughput.

**Model quality** (test fold, 57,062 rows, 98 fraud cases):

| Metric | Value |
|---|---|
| ROC-AUC | 0.9818 |
| Precision @ top 100 | 0.79 |
| Precision (threshold 0.5) | 0.8652 |
| Recall (threshold 0.5) | 0.7857 |
| True positives | 77 |
| False positives | 12 |
| False negatives | 21 |

A ROC-AUC of 0.98 on this dataset is consistent with well-tuned published baselines. Precision@100 is the more meaningful operational metric, because in a real fraud-triage workflow analysts receive a ranked queue and only the top of the queue matters — 79 of the top 100 flagged transactions being true fraud is a strong signal-to-noise ratio for that workflow.

**Serving latency** (2,000 requests, concurrency 8, local loopback):

| Percentile | Latency |
|---|---|
| p50 | 21 ms |
| p95 | 27 ms |
| p99 | 31 ms |
| max | 171 ms |
| mean | 21 ms |

The benchmark sustained 355 requests per second. Latency is dominated by the XGBoost inference cost and the Redis round-trip; both are in the low single-digit milliseconds. The one-time "max" of 171 ms corresponds to thread-pool warm-up.

A subtle but real lesson came out of this benchmark. The initial run, with the default target `http://localhost:8000`, reported a p50 of 2,046 ms — two orders of magnitude worse. The root cause was Windows' dual-stack name resolution: `localhost` resolved to `::1` first, Uvicorn was bound to IPv4 only, and each connection paid a 2-second timeout before falling back. Switching the default URL to `http://127.0.0.1:8000` eliminated the artefact. This is the kind of detail that would be invisible in a development environment and fatal in a production rollout, and it is worth recording as part of the report.

**Pipeline throughput.** The producer sent the full 284,807-event dataset to Kafka at an average 2,930 events/second. The stream processor drained the topic at approximately 1,261 events/second including Redis upserts and Parquet buffering. End-to-end pipeline throughput, computed from the `event_ts` timestamps in the Parquet output (excluding idle gaps between runs), was 2,880 events/second.

For a single-broker Kafka cluster and a single-threaded Python consumer on a laptop, these numbers are well above what the course rubric requires, and they leave clear headroom: the bottleneck is the consumer (Python/Redis round-trips), and it would parallelise trivially if the Kafka topic were repartitioned.

## 9. Security and Governance

The course guideline requires basic security and a governance discussion. The project implements both inside the prototype and documents the remainder as explicit future-work items.

**Implemented in the prototype.**
- The scoring endpoint requires an API key passed through the `X-API-Key` header. Missing or incorrect keys return HTTP 401. The key is read from the `FRAUD_API_KEY` environment variable with a development default, matching standard twelve-factor-app conventions.
- Each scoring request is logged with a truncated SHA-256 hash of `card_id`, the Redis-hit flag, and the returned probability. Raw card identifiers never appear in application logs.
- The producer treats the `card_id` as the sole identifier and does not transmit a primary account number. In a real deployment the PAN would be tokenised before reaching Kafka; the project reflects this by construction, since the dataset's identifiers are already anonymised.

**Designed but not deployed.** The Docker Compose configuration runs Kafka in `PLAINTEXT` mode for demo simplicity. A production deployment would switch to `SASL_SSL` with client certificates and enable at-rest encryption for Kafka log directories and Redis persistence files. TLS is a configuration change only — no code changes are required in the producer or consumer, which both take bootstrap and connection strings via command-line arguments.

**Governance discussion.** The dataset used here is synthetic-by-design in the sense that its features have already been PCA-transformed by the publishing bank, so no re-identification risk remains. A production equivalent would need to satisfy PCI-DSS requirements for storage of card data, including role-based access to the online feature store, audit logging of every read, and scheduled key rotation. The project's architecture is compatible with these requirements — Redis supports ACLs and TLS, audit logging is a middleware addition to FastAPI — but the requirements themselves would need a cross-functional review before deployment, which is outside the scope of a course project.

## 10. Challenges and Limitations

Three limitations of the prototype are worth naming explicitly.

**No distributed state.** The stream processor holds per-card state in-process. For the 5,000 cards in this simulation the memory footprint is trivial, but a production deployment with millions of cards would need either Spark's stateful streaming or a dedicated state store (RocksDB, Flink state backend). The feature-engineering logic itself would not change.

**Single-window feature set.** The model uses a single 5-minute window. Published fraud-detection feature stores typically compute multiple overlapping windows (1 minute, 10 minutes, 1 hour, 1 day) and cross-user aggregates (e.g. merchant-level counts). Adding these would be mechanical — each is another groupBy + window — but would multiply the state size and complicate the serving-side lookup. The project deliberately stops at one window to keep the implementation readable.

**No concept-drift handling.** The model is trained once and served indefinitely. A real deployment would need scheduled retraining, drift monitoring on both inputs and predictions, and a shadow-deployment workflow for new model versions. These are acknowledged as future work and not implemented.

A secondary observation from building the project: on Windows, running PySpark against Kafka adds significant environmental friction (Hadoop `winutils`, Java version mismatches, Spark-Kafka package resolution). A pure-Python consumer was the more defensible choice at the medium-difficulty level. The trade-off — losing distributed processing — is acceptable because the working set fits on one machine; it would not be acceptable at production scale.

## 11. Conclusion

The prototype demonstrates an end-to-end real-time fraud-detection pipeline that satisfies every minimum requirement the course guideline (§5) lists, and it demonstrates the training/serving skew pattern — the specific technical insight that makes real-time ML hard in industry — through construction rather than description. The single-consumer design eliminates feature drift between training and serving by making both paths share a single feature function. Measured throughput (2,880 events/sec) and serving latency (p95 27 ms) are both well inside what a medium-difficulty prototype needs to show, and the model's ROC-AUC of 0.98 confirms that the engineering infrastructure is not the binding constraint on quality.

The natural next steps — distributed state via Spark Structured Streaming, multi-window features, drift monitoring, and TLS-hardened Kafka — are the steps that would take this from a laptop prototype to a production fraud-detection system. Each is a well-understood engineering addition rather than a re-architecture, which is the outcome the project set out to demonstrate.

## 12. References

- Dal Pozzolo, A., Boracchi, G., Caelen, O., Alippi, C., Bontempi, G. (2017). *Credit card fraud detection: A realistic modeling and a novel learning strategy.* IEEE Transactions on Neural Networks and Learning Systems.
- Apache Kafka 3.7 Documentation — Kafka Raft (KRaft) mode.
- Chen, T. and Guestrin, C. (2016). *XGBoost: A Scalable Tree Boosting System.* KDD '16.
- Course guideline document: *Big Data Technologies (MSc) – Official Course Guideline.*
