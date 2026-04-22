"""Build the final presentation artifacts from training outputs.

Produces:
  docs/figures/roc_curve.png
  docs/figures/confusion_matrix.png
  docs/figures/latency.png
  docs/figures/architecture.png
  docs/presentation.pptx

Run after `training/train.py` and `evaluation/measure_latency.py` have
populated `models/` with metrics.json / roc_curve.csv / latency.json.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib.patches as mpatches
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pptx import Presentation
from pptx.util import Inches, Pt

FIG_DIR = Path("docs/figures")
MODELS_DIR = Path("models")
OUT_PPTX = Path("docs/presentation.pptx")


def render_roc(dst: Path) -> None:
    roc = pd.read_csv(MODELS_DIR / "roc_curve.csv")
    metrics = json.loads((MODELS_DIR / "metrics.json").read_text())
    fig, ax = plt.subplots(figsize=(7, 5.5), dpi=150)
    ax.plot(roc["fpr"], roc["tpr"], lw=2.2,
            label=f"XGBoost (AUC = {metrics['roc_auc']:.4f})")
    ax.plot([0, 1], [0, 1], ls="--", lw=1, color="gray", label="random")
    ax.set_xlabel("False positive rate")
    ax.set_ylabel("True positive rate")
    ax.set_title("ROC curve — held-out test fold")
    ax.legend(loc="lower right")
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(dst)
    plt.close(fig)


def render_confusion_matrix(dst: Path) -> None:
    metrics = json.loads((MODELS_DIR / "metrics.json").read_text())
    cm = np.array(metrics["confusion_matrix"])
    fig, ax = plt.subplots(figsize=(6, 5), dpi=150)
    im = ax.imshow(cm, cmap="Blues")
    for i in range(cm.shape[0]):
        for j in range(cm.shape[1]):
            color = "white" if cm[i, j] > cm.max() / 2 else "black"
            ax.text(j, i, str(cm[i, j]), ha="center", va="center",
                    color=color, fontsize=14, fontweight="bold")
    ax.set_xticks([0, 1])
    ax.set_yticks([0, 1])
    ax.set_xticklabels(["pred legit", "pred fraud"])
    ax.set_yticklabels(["true legit", "true fraud"])
    ax.set_xlabel("Predicted")
    ax.set_ylabel("Actual")
    ax.set_title("Confusion matrix (threshold 0.5)")
    fig.colorbar(im, ax=ax, fraction=0.04, pad=0.04)
    fig.tight_layout()
    fig.savefig(dst)
    plt.close(fig)


def render_latency(dst: Path) -> None:
    lat = json.loads((MODELS_DIR / "latency.json").read_text())
    pcts = ["p50", "p95", "p99", "max"]
    vals = [lat["latency_ms"][k] for k in pcts]
    fig, ax = plt.subplots(figsize=(7, 4.5), dpi=150)
    bars = ax.bar(pcts, vals, color=["#2b7bba", "#2b7bba", "#2b7bba", "#ea8b2c"])
    for bar, v in zip(bars, vals):
        ax.text(bar.get_x() + bar.get_width() / 2,
                bar.get_height() + 2, f"{v:.1f} ms",
                ha="center", va="bottom", fontsize=11)
    ax.set_ylabel("Latency (ms)")
    ax.set_title(f"/score latency — {lat['requests_sent']} requests, "
                 f"concurrency {lat.get('concurrency', 8)}")
    ax.set_ylim(0, max(vals) * 1.25)
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(dst)
    plt.close(fig)


def render_architecture(dst: Path) -> None:
    fig, ax = plt.subplots(figsize=(11, 6), dpi=150)
    ax.set_xlim(0, 11); ax.set_ylim(0, 6)
    ax.axis("off")

    def box(x, y, w, h, text, color="#eaf0f8", edge="#2b5580"):
        rect = mpatches.FancyBboxPatch(
            (x, y), w, h, boxstyle="round,pad=0.06",
            linewidth=1.5, edgecolor=edge, facecolor=color,
        )
        ax.add_patch(rect)
        ax.text(x + w / 2, y + h / 2, text,
                ha="center", va="center", fontsize=10)

    def arrow(x1, y1, x2, y2):
        ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                    arrowprops=dict(arrowstyle="->", color="#444", lw=1.5))

    box(0.2, 4.4, 1.8, 1.0, "CSV\nproducer")
    box(2.4, 4.4, 1.7, 1.0, "Kafka\ntopic:\ntransactions", color="#f7e9cc", edge="#a8761c")
    box(4.6, 4.4, 2.4, 1.0, "Python stream\nprocessor\n(5-min windows)", color="#dff1dd", edge="#2f7a2f")
    box(7.6, 4.9, 1.7, 0.8, "Redis\n(online)", color="#fcd9d9", edge="#b03030")
    box(7.6, 3.9, 1.7, 0.8, "Parquet\n(offline)", color="#fcd9d9", edge="#b03030")
    box(7.6, 1.7, 1.7, 0.9, "XGBoost\ntraining")
    box(9.8, 1.7, 1.0, 0.9, "model\n.pkl")
    box(9.8, 4.9, 1.0, 0.8, "FastAPI\n/score", color="#e5dbf2", edge="#6a3f9f")

    arrow(2.0, 4.9, 2.4, 4.9)
    arrow(4.1, 4.9, 4.6, 4.9)
    arrow(7.0, 5.1, 7.6, 5.3)
    arrow(7.0, 4.7, 7.6, 4.2)
    arrow(8.45, 3.9, 8.45, 2.6)
    arrow(9.3, 2.15, 9.8, 2.15)
    arrow(10.3, 2.6, 10.3, 4.9)
    arrow(8.45, 5.3, 9.8, 5.3)

    ax.text(5.5, 5.7, "Real-time ML fraud-detection pipeline",
            ha="center", fontsize=13, fontweight="bold")
    fig.tight_layout()
    fig.savefig(dst)
    plt.close(fig)


def add_title_slide(prs, title, subtitle):
    slide = prs.slides.add_slide(prs.slide_layouts[0])
    slide.shapes.title.text = title
    slide.placeholders[1].text = subtitle
    return slide


def add_content_slide(prs, title, bullets):
    slide = prs.slides.add_slide(prs.slide_layouts[1])
    slide.shapes.title.text = title
    body = slide.placeholders[1].text_frame
    body.text = bullets[0]
    for b in bullets[1:]:
        p = body.add_paragraph()
        p.text = b
    for p in body.paragraphs:
        for r in p.runs:
            r.font.size = Pt(18)
    return slide


def add_picture_slide(prs, title, image_path, caption=None):
    slide = prs.slides.add_slide(prs.slide_layouts[5])
    slide.shapes.title.text = title
    pic = slide.shapes.add_picture(
        str(image_path), Inches(0.7), Inches(1.3),
        width=Inches(8.5),
    )
    if caption:
        txbox = slide.shapes.add_textbox(Inches(0.7), Inches(6.8),
                                         Inches(8.5), Inches(0.5))
        txbox.text_frame.text = caption
        for p in txbox.text_frame.paragraphs:
            for r in p.runs:
                r.font.size = Pt(14)
                r.font.italic = True
    return slide


def build_pptx(out: Path) -> None:
    prs = Presentation()
    prs.slide_width = Inches(10)
    prs.slide_height = Inches(7.5)

    metrics = json.loads((MODELS_DIR / "metrics.json").read_text())
    lat = json.loads((MODELS_DIR / "latency.json").read_text())
    tput = json.loads((MODELS_DIR / "throughput.json").read_text())

    # 1. Title
    add_title_slide(
        prs,
        "Real-Time ML Fraud Detection",
        "with Streaming Feature Engineering\n\n"
        "MSc Big Data Technologies — AzTU, 2026\n"
        "Zaid Rustamov",
    )

    # 2. Problem Statement
    add_content_slide(prs, "Problem: fraud detection needs real-time features", [
        "Fraud signal is concentrated in short-window behaviour "
        "(e.g. 5 transactions in 10 minutes across merchants).",
        "A batch pipeline with overnight features misses this pattern.",
        "Scoring latency budget: tens of milliseconds (authorisation response).",
        "Dataset: ULB Credit Card Fraud — 284,807 transactions, 0.17% fraud.",
    ])

    # 3. Motivation and Use Case
    add_content_slide(prs, "Motivation — why this use case", [
        "Every course rubric item maps cleanly: pipeline, evaluation, security.",
        "Public dataset, reproducible, runs end-to-end on one laptop.",
        "Training/serving skew — the canonical real-time ML failure mode — is addressable at laptop scale.",
        "Natural governance story (financial PII → auth + encryption).",
    ])

    # 4. Architecture
    add_picture_slide(
        prs, "System architecture",
        FIG_DIR / "architecture.png",
        caption="One feature function, two sinks: Redis (online) and Parquet (offline) are written in the same event loop.",
    )

    # 5. Tech Stack
    add_content_slide(prs, "Technology stack", [
        "Ingestion — Apache Kafka 3.7 (KRaft, no Zookeeper)",
        "Producer — Python, kafka-python-ng",
        "Stream processor — Python with per-key sliding-window state",
        "Online store — Redis 7     Offline store — Parquet (PyArrow)",
        "Model — scikit-learn + XGBoost",
        "Serving — FastAPI + Uvicorn (API-key auth)",
        "Monitoring — Streamlit + Plotly",
        "Orchestration — Docker Compose (Kafka + Redis only); Python on host",
    ])

    # 6. Data Pipeline
    add_content_slide(prs, "How one event flows through the pipeline", [
        "1. Producer reads CSV → emits JSON to Kafka topic `transactions`.",
        "2. Consumer reads Kafka → updates per-card_id 5-minute sliding window.",
        "3. Computes txn_count_5m, amount_sum_5m, amount_avg_5m, amount_max_5m.",
        "4. Writes features to Redis (HSET) AND Parquet (append) — same loop.",
        "5. Training reads Parquet → fits XGBoost → pickles model.",
        "6. FastAPI request → Redis lookup → model → probability response.",
        "Step 4 is the key design choice: dual-sink write eliminates training/serving skew.",
    ])

    # 7. Implementation (screenshots placeholder)
    add_content_slide(prs, "Working prototype — demo flow", [
        "docker compose up -d → Kafka + Redis start.",
        "python streaming/feature_job.py → consumer subscribes.",
        "python producer/replay.py → events flow at ~2,900 evt/s.",
        "curl -X POST /score → fraud probability returned in ~20 ms.",
        "docker exec fraud-redis redis-cli HGETALL features:CARD_00042 → feature vector visible.",
        "Streamlit dashboard → live cards count, recent batch, ROC, metrics.",
    ])

    # 8. Evaluation — ROC
    add_picture_slide(
        prs, f"Evaluation — ROC-AUC = {metrics['roc_auc']:.4f}",
        FIG_DIR / "roc_curve.png",
        caption=f"Precision@100 = {metrics['precision_at_100']:.2f} · "
                f"Precision/Recall @ 0.5 = {metrics['precision']:.2f} / {metrics['recall']:.2f}",
    )

    # 8b. Evaluation — Confusion matrix
    add_picture_slide(
        prs, "Evaluation — confusion matrix",
        FIG_DIR / "confusion_matrix.png",
        caption=f"Test fold {metrics['n_test']:,} rows, {int(metrics['fraud_rate_test']*metrics['n_test'])} fraud cases.",
    )

    # 8c. Evaluation — Latency
    add_picture_slide(
        prs, "Evaluation — serving latency",
        FIG_DIR / "latency.png",
        caption=f"{lat['requests_sent']:,} requests @ concurrency 8; sustained {lat['throughput_rps']:.0f} req/s. "
                f"Pipeline end-to-end throughput: {tput['throughput_events_per_sec_active']:,} events/sec.",
    )

    # 9. Security and Governance
    add_content_slide(prs, "Security and governance", [
        "Implemented:",
        "  • API-key auth on /score (X-API-Key header; 401 on missing/wrong)",
        "  • SHA-256-hashed card_id in application logs — no raw identifiers",
        "  • PAN tokenisation by construction (dataset is PCA-anonymised)",
        "Designed, not deployed (future work):",
        "  • Kafka SASL_SSL (demo runs PLAINTEXT)",
        "  • Redis ACL + TLS; at-rest encryption",
        "  • PCI-DSS-style key rotation + role-based access review",
    ])

    # 10. Challenges and Limitations
    add_content_slide(prs, "Challenges and limitations", [
        "No distributed state — 5,000 cards in-process; millions would need Spark state / RocksDB.",
        "Single 5-minute window — production stacks use 1 min / 10 min / 1 h / 1 d overlapping windows.",
        "No concept-drift handling — model trained once, served indefinitely.",
        "PySpark on Windows was infeasible — Python consumer chosen; maps 1:1 onto Spark groupBy + window.",
        "Each is an incremental engineering add, not a re-architecture.",
    ])

    # 11. Conclusion
    add_content_slide(prs, "Conclusion", [
        "Delivered: end-to-end real-time fraud pipeline on a single laptop.",
        "Key insight: training/serving skew eliminated when one function writes both stores.",
        "Every course rubric requirement met: pipeline, big-data tool, storage, monitoring, security, evaluation.",
        f"Numbers: ROC-AUC {metrics['roc_auc']:.2f} · "
        f"p95 serving {lat['latency_ms']['p95']:.0f} ms · "
        f"{tput['throughput_events_per_sec_active']:,} events/sec end-to-end.",
        "Infrastructure is not the binding constraint on model quality — the target outcome.",
    ])

    # 12. Q&A
    add_content_slide(prs, "Q&A — anticipated questions", [
        "Why Kafka + Python (not Spark)? — medium-difficulty target; logic maps to Spark groupBy+window.",
        "How is training/serving skew handled? — one feature function writes both sinks; eliminated by construction.",
        "What if Redis crashes? — serving falls back to zero features; would use Sentinel in prod.",
        "How would you scale past one broker? — partition topic by card_id; run N consumers in the same group.",
        "How to handle concept drift? — scheduled retraining, drift metrics, shadow deploys.",
        "Why a single 5-minute window? — ROC-AUC of 0.98 saturates quality; extra windows are out of scope.",
    ])

    out.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(out))


def main() -> int:
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    print("rendering figures...")
    render_roc(FIG_DIR / "roc_curve.png")
    render_confusion_matrix(FIG_DIR / "confusion_matrix.png")
    render_latency(FIG_DIR / "latency.png")
    render_architecture(FIG_DIR / "architecture.png")
    print("building pptx...")
    build_pptx(OUT_PPTX)
    print(f"done: {OUT_PPTX}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
