# Real-Time ML Fraud Detection Pipeline

MSc Big Data Technologies — individual project, AzTU.
Topic: **Machine Learning Pipeline with Real-Time Feature Engineering**.

This prototype streams credit-card transactions through Kafka, computes 5-minute rolling features per card in a Python stream processor, writes them to Redis (online) and Parquet (offline), trains an XGBoost model on the offline table, and serves predictions over an authenticated FastAPI endpoint — all from a single laptop via Docker Compose.

## Deliverables

| Document | What it is |
|---|---|
| [docs/proposal.md](docs/proposal.md) | Week 9 project proposal (plan + post-build addendum) |
| [docs/report.md](docs/report.md) | Technical report (2,722 words) |
| [docs/slides.md](docs/slides.md) | Final presentation outline (12 slides per the course guideline) |

## Architecture

```
CSV replay ─▶ Kafka ─▶ Python stream processor ─┬─▶ Redis    (online features)
                                                └─▶ Parquet  (offline training data)

Parquet ─▶ XGBoost training ─▶ pickled model ─┐
                                              ▼
                           FastAPI /score ─ looks up features from Redis
```

## Measured results

| Metric | Value |
|---|---|
| Model ROC-AUC | **0.9818** |
| Precision @ top 100 | **0.79** |
| Precision / Recall (threshold 0.5) | **0.87 / 0.79** |
| Serving p50 / p95 / p99 latency | **21 / 27 / 31 ms** |
| Sustained serving throughput | **355 req/s** |
| End-to-end pipeline throughput | **2,880 events/sec** |

Raw numbers live in `models/metrics.json`, `models/latency.json`, `models/throughput.json`.

## Repository layout

| Path | Purpose |
|---|---|
| [docs/](docs/) | Proposal, technical report, slide outline |
| [data/raw/](data/raw/) | Source CSV (gitignored, ~149 MB) |
| [data/features/](data/features/) | Parquet feature rows produced by the streaming job |
| [producer/replay.py](producer/replay.py) | Kafka producer — replays CSV as JSON events |
| [streaming/feature_job.py](streaming/feature_job.py) | Stream processor — sliding-window feature engineering |
| [training/train.py](training/train.py) | Offline XGBoost training |
| [models/](models/) | Pickled model + metrics JSON |
| [serving/app.py](serving/app.py) | FastAPI `/score` service |
| [dashboard/app.py](dashboard/app.py) | Streamlit monitoring dashboard |
| [evaluation/](evaluation/) | Latency + throughput benchmark scripts |

## Tech stack

- **Ingestion:** Apache Kafka 3.7 (KRaft mode, via Docker Compose)
- **Producer:** Python, `kafka-python-ng`
- **Stream processor:** Python with per-key sliding windows (maps 1:1 onto Spark `groupBy + window`; see [docs/report.md § 3](docs/report.md))
- **Online feature store:** Redis 7
- **Offline store:** Parquet (PyArrow)
- **Model:** XGBoost
- **Serving:** FastAPI + Uvicorn
- **Monitoring:** Streamlit + Plotly
- **Orchestration:** Docker Compose (Kafka + Redis); Python runs on host

## Dataset

*Credit Card Fraud Detection* (Dal Pozzolo et al., ULB). 284,807 rows, 0.17 % fraud. Fetched from OpenML via scikit-learn — no Kaggle account needed. See [data/README.md](data/README.md) for the one-liner to re-fetch.

## How to run

```bash
# 0. install deps (once)
pip install -r requirements.txt

# 1. start Kafka + Redis
docker compose up -d

# 2. start the streaming feature job (shell A — leave running)
python streaming/feature_job.py

# 3. replay the CSV into Kafka (shell B)
python producer/replay.py --rate 0 --shuffle

# 4. once the consumer has drained, train the model
python training/train.py

# 5. start the scoring API (shell C — leave running)
uvicorn serving.app:app --host 127.0.0.1 --port 8000

# 6. benchmark the API
python evaluation/measure_latency.py --n 2000 --concurrency 8
python evaluation/measure_throughput.py

# 7. dashboard (shell D)
streamlit run dashboard/app.py
```

Call the API directly:

```bash
curl -X POST http://127.0.0.1:8000/score \
  -H "Content-Type: application/json" \
  -H "X-API-Key: demo-api-key-change-me" \
  -d '{"card_id":"CARD_00042","amount":149.62, ... V1..V28 floats ...}'
```

Set a production-safe key via `FRAUD_API_KEY` before starting Uvicorn in any real deployment.

## Security / governance (summary)

- API-key auth on `/score`; 401 for missing or wrong key.
- Card identifiers hashed (SHA-256, truncated) in application logs — no raw identifiers in audit trails.
- Only synthetic `card_id` flows through Kafka (dataset's features are already PCA-anonymised).
- Kafka SASL/TLS configurable but not enabled in this demo (PLAINTEXT for laptop simplicity).

Full governance discussion: [docs/report.md § 9](docs/report.md).

## Status

Project is **complete end-to-end**: prototype working, metrics collected, report + slides drafted. See [docs/proposal.md § 8](docs/proposal.md) for the original week-by-week plan.
