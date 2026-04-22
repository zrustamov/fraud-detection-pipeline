"""Streamlit monitoring dashboard for the fraud pipeline.

Shows: cards currently tracked in Redis, sample of the latest Parquet
batch, ROC curve from the last training run, and model metrics.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import redis
import streamlit as st

st.set_page_config(page_title="Fraud pipeline monitor", layout="wide")
st.title("Real-time fraud-detection pipeline")
st.caption("AzTU MSc Big Data Technologies — live monitor")

rds = redis.Redis(host="localhost", port=6379, decode_responses=True)

st.header("Online feature store (Redis)")
col1, col2, col3, col4 = st.columns(4)
try:
    keys = list(rds.scan_iter("features:*", count=10000))
    col1.metric("Cards tracked", f"{len(keys):,}")
    if keys:
        sample_key = keys[0]
        sample = rds.hgetall(sample_key)
        col2.metric("Sample card", sample_key.replace("features:", ""))
        col3.metric("Sample count_5m", sample.get("txn_count_5m", "—"))
        col4.metric("Sample avg_5m", f"{float(sample.get('amount_avg_5m', 0)):.2f}")
except Exception as e:
    st.error(f"redis error: {e}")

st.header("Offline feature table (Parquet)")
features_dir = Path("data/features")
parquet_files = sorted(features_dir.glob("*.parquet"))
st.caption(f"{len(parquet_files)} Parquet files in {features_dir}/")
if parquet_files:
    latest = parquet_files[-1]
    df = pd.read_parquet(latest)
    st.write(f"Latest batch: **{latest.name}** — {len(df)} rows")
    st.dataframe(df[["event_ts", "card_id", "amount", "label",
                     "txn_count_5m", "amount_sum_5m", "amount_avg_5m",
                     "amount_max_5m"]].head(30), use_container_width=True)

st.header("Model metrics (last training run)")
metrics_path = Path("models/metrics.json")
if metrics_path.exists():
    metrics = json.loads(metrics_path.read_text())
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("ROC-AUC", f"{metrics['roc_auc']:.4f}")
    c2.metric("Precision@100", f"{metrics['precision_at_100']:.4f}")
    c3.metric("Precision", f"{metrics['precision']:.4f}")
    c4.metric("Recall", f"{metrics['recall']:.4f}")

    cm = metrics["confusion_matrix"]
    fig_cm = go.Figure(data=go.Heatmap(
        z=cm,
        x=["pred 0", "pred 1"],
        y=["true 0", "true 1"],
        text=cm, texttemplate="%{text}",
        colorscale="Blues",
    ))
    fig_cm.update_layout(title="Confusion matrix")
    st.plotly_chart(fig_cm, use_container_width=True)
else:
    st.info("No metrics.json yet — run training/train.py first.")

roc_path = Path("models/roc_curve.csv")
if roc_path.exists():
    roc = pd.read_csv(roc_path)
    fig = px.line(roc, x="fpr", y="tpr", title="ROC curve",
                  labels={"fpr": "False positive rate", "tpr": "True positive rate"})
    fig.add_shape(type="line", x0=0, y0=0, x1=1, y1=1,
                  line=dict(dash="dash", color="gray"))
    st.plotly_chart(fig, use_container_width=True)

st.header("Serving latency")
lat_path = Path("models/latency.json")
if lat_path.exists():
    st.json(json.loads(lat_path.read_text()))
else:
    st.info("Run evaluation/measure_latency.py to populate this.")
