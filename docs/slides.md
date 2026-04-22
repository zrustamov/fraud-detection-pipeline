# Final Presentation — Slide-by-Slide Outline

Twelve slides, following the exact outline in the course guideline §6.
Each slide below lists: the title, the headline bullets, speaker notes
(what to say), and which visual to show.

---

## Slide 1 — Title

**Title:** Real-Time ML Fraud Detection with Streaming Feature Engineering

- MSc Big Data Technologies — AzTU, 2026
- Student: Zaid Rustamov
- Topic #: Machine Learning Pipeline with Real-Time Feature Engineering

*Speaker notes:* One-line framing — "I built a real-time fraud-detection pipeline that scores transactions in under 30 ms using features that are updated live, in-stream."

---

## Slide 2 — Problem Statement

**Title:** Why fraud detection needs real-time features

- Fraud signal is concentrated in *short-window behaviour* — e.g. five transactions in ten minutes across merchants.
- A batch pipeline that recomputes features overnight cannot catch this.
- Scoring must happen in tens of milliseconds (authorisation-response budget).
- Dataset: ULB Credit Card Fraud — 284,807 transactions, 0.17 % fraud.

*Speaker notes:* Emphasise that this is not a modelling problem — many published models achieve strong results on this dataset. It is a **feature-freshness** problem, and the engineering challenge is keeping training-time and serving-time features identical.

*Visual:* Two rows of dots — "overnight features" (missed fraud) vs "streaming features" (caught fraud).

---

## Slide 3 — Motivation and Use Case

**Title:** Why this use case for the course

- Every course rubric item maps cleanly: streaming pipeline, evaluation, security.
- Public dataset, reproducible, runs on a laptop.
- Training/serving skew — the canonical real-time ML failure mode — is visible and addressable at laptop scale.
- Natural governance story (financial PII → auth + encryption).

*Speaker notes:* Sell the choice of this use case as **the use case where every rubric dimension has a good answer without reaching for artificial constraints**.

---

## Slide 4 — System Architecture

**Title:** End-to-end architecture

- **Kafka** — durable event log (`transactions` topic).
- **Python consumer** — sliding-window feature engineering per `card_id`.
- **Redis** — online feature store (sub-ms lookup).
- **Parquet** — offline training table.
- **XGBoost** — offline-trained classifier.
- **FastAPI** — authenticated `/score` endpoint.

*Visual:* The architecture diagram from `docs/proposal.md` §3 (or `docs/report.md` §3).

*Speaker notes:* The key design choice is that **both online and offline sinks are written by a single consumer**. This eliminates training/serving skew by construction — there is only one feature function.

---

## Slide 5 — Technology Stack

**Title:** Stack

| Layer | Tool |
|---|---|
| Ingestion | Apache Kafka 3.7 (KRaft) |
| Producer | `kafka-python-ng` |
| Stream processor | Python + Redis + PyArrow |
| Model | scikit-learn + XGBoost |
| Serving | FastAPI + Uvicorn |
| Monitoring | Streamlit + Plotly |
| Orchestration | Docker Compose |

*Speaker notes:* Justify each choice briefly. KRaft (not Zookeeper) because it's the current Apache direction. `kafka-python-ng` because `kafka-python` 2.0.2 is broken on Python 3.12. Python consumer (not PySpark) because the course allows simulations at medium difficulty and PySpark on Windows adds days of environmental friction for no pedagogical gain.

---

## Slide 6 — Data Pipeline Explanation

**Title:** How an event flows through the pipeline

1. Producer reads CSV → emits JSON to Kafka (`transactions` topic).
2. Consumer reads Kafka → updates per-`card_id` 5-minute sliding window.
3. Computes aggregates: `txn_count_5m`, `amount_sum_5m`, `amount_avg_5m`, `amount_max_5m`.
4. Writes features to Redis (HSET) **and** Parquet (append).
5. Training script reads Parquet → fits XGBoost → pickles model.
6. FastAPI: request → Redis lookup → model → response.

*Visual:* Same architecture diagram, animated to trace one event through all six steps.

*Speaker notes:* Pause on step 4 — this is the **single-function, dual-sink** pattern that kills skew.

---

## Slide 7 — Implementation Demo / Screenshots

**Title:** Working prototype

- Live demo or recorded screen:
  1. `docker compose up -d` — Kafka + Redis start.
  2. Start the consumer. Start the producer at full rate.
  3. Watch events land in the Streamlit dashboard.
  4. `curl POST /score` → fraud probability comes back in ~20 ms.
  5. Show `docker exec fraud-redis redis-cli HGETALL features:CARD_00042` — feature vector is there.

*Fallback if live demo fails:* screenshots of each step.

---

## Slide 8 — Evaluation Results

**Title:** Metrics

**Model** (test fold, 57,062 rows):
- ROC-AUC **0.9818**
- Precision @ top 100 = **0.79**
- Precision / Recall at 0.5: **0.87 / 0.79**
- Confusion matrix: TP=77, FP=12, FN=21, TN=56,952

**Serving latency** (2,000 requests, concurrency 8):
- p50 = **21 ms**, p95 = **27 ms**, p99 = **31 ms**
- Sustained **355 req/s**

**Pipeline throughput** (active wall time):
- Producer → Kafka → consumer → sinks: **2,880 events/sec**

*Visual:* ROC curve + confusion-matrix heatmap (already generated into `models/`).

*Speaker notes:* Emphasise Precision@100 over raw accuracy — that is the operational metric for a fraud-triage queue.

---

## Slide 9 — Security and Governance

**Title:** What's implemented, what's designed

**Implemented:**
- API-key auth on `/score` (`X-API-Key` header, 401 otherwise).
- SHA-256-hashed `card_id` in application logs — no raw identifiers.
- PAN tokenisation by construction — dataset is PCA-anonymised.

**Designed but not deployed:**
- Kafka `SASL_SSL` (demo runs PLAINTEXT).
- Redis ACL + TLS; at-rest encryption.
- Scheduled key rotation; role-based access.

**Governance framing:** PCI-DSS-compatible design; would need cross-functional review before production deployment.

---

## Slide 10 — Challenges and Limitations

**Title:** What this prototype does not do

1. **No distributed state** — 5,000 cards in-process today; millions of cards would need Spark state or RocksDB.
2. **Single-window features** — production stacks compute 1 min / 5 min / 1 h / 1 d windows plus cross-user aggregates.
3. **No concept-drift handling** — model trained once, served indefinitely. Real deployment needs drift monitoring + shadow deploys.
4. **PySpark on Windows was infeasible** — chose pure Python consumer; mapped 1:1 onto a Spark `groupBy + window` query.

*Speaker notes:* Frame each limitation as "a well-understood engineering addition, not a re-architecture." That is the defence: the work needed to go to production is incremental, not foundational.

---

## Slide 11 — Conclusion

**Title:** Conclusion

- Delivered: end-to-end real-time fraud pipeline on a single laptop.
- Key insight demonstrated: training/serving skew is eliminated when a single feature function writes both stores.
- Every course rubric requirement met: pipeline, big-data tool, storage, monitoring, security, evaluation.
- Numbers: ROC-AUC 0.98, p95 serving latency 27 ms, 2,880 events/sec end-to-end throughput.

*Speaker notes:* One-sentence close: "The infrastructure is not the binding constraint on model quality — which is the outcome a real-time ML pipeline should aim for."

---

## Slide 12 — Q&A

**Title:** Questions

*Anticipated questions, with short answers prepared:*

- **"Why Kafka + Python instead of Kafka + Spark?"** Medium-difficulty target; dataset fits on one laptop; Windows PySpark has known environment issues. The stream-processing logic is a drop-in replacement for a Spark `groupBy + window` query.
- **"How would you handle training/serving skew?"** It is already handled — one Python function computes features and writes both sinks. The risk is eliminated by construction.
- **"What happens if Redis crashes?"** The serving layer falls back to zero-valued rolling features (documented; returned in `redis_feature_hit: false`). A production deployment would use Redis Sentinel or a replicated store.
- **"How would you scale past one broker?"** Partition the `transactions` topic by `card_id`; run N consumers in the same group; each owns a subset of partitions. The Python consumer code does not change.
- **"How would you handle concept drift?"** Scheduled retraining with a rolling window of labelled data; drift metrics on feature distributions and prediction scores; shadow-deploy the new model before promotion.
- **"Why 5-minute windows specifically?"** It is a reasonable single-window default for burst fraud. Multi-window features (1 min, 1 h, 1 d) would improve recall but were out of scope.
