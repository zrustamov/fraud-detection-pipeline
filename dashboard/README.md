# Monitoring dashboard

Streamlit dashboard for inspecting the pipeline state.

```
streamlit run dashboard/app.py
```

Panels:

- **Online feature store** — cards currently tracked in Redis (count + sample).
- **Offline feature table** — number of Parquet files and rows from the latest batch.
- **Model metrics** — ROC-AUC, precision@100, precision, recall from `models/metrics.json`.
- **Confusion matrix heatmap** — from `models/metrics.json`.
- **ROC curve** — from `models/roc_curve.csv`.
- **Serving latency** — from `models/latency.json` (if `evaluation/measure_latency.py` has been run).

Runs against `localhost:6379` for Redis and reads files from `models/` and `data/features/` on the local disk.
