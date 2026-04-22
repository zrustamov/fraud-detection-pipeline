"""Train an XGBoost fraud-detection model on the streaming feature table.

Reads every Parquet file written by `streaming/feature_job.py`, does a
stratified train/test split, trains XGBoost with class weighting for the
~0.17% positive rate, evaluates with ROC-AUC + precision@k + confusion
matrix, and pickles the bundle (`model`, `feature_cols`) to
`models/model.pkl` so the serving layer can load it later.
"""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import (
    classification_report,
    confusion_matrix,
    precision_score,
    recall_score,
    roc_auc_score,
    roc_curve,
)
from sklearn.model_selection import train_test_split
from xgboost import XGBClassifier

LOG = logging.getLogger("train")

FEATURE_COLS = (
    ["txn_count_5m", "amount_sum_5m", "amount_avg_5m", "amount_max_5m", "amount"]
    + [f"V{i}" for i in range(1, 29)]
)


def load_features(parquet_dir: Path) -> pd.DataFrame:
    files = sorted(parquet_dir.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"no parquet files found in {parquet_dir}")
    LOG.info("loading %d parquet files from %s", len(files), parquet_dir)
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def precision_at_k(y_true: np.ndarray, y_score: np.ndarray, k: int) -> float:
    if k > len(y_true):
        k = len(y_true)
    idx = np.argsort(-y_score)[:k]
    return float(y_true[idx].mean())


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )

    df = load_features(Path("data/features"))
    LOG.info("loaded %d rows; fraud rate %.4f",
             len(df), df["label"].mean())

    X = df[FEATURE_COLS].values
    y = df["label"].astype(int).values

    X_tr, X_te, y_tr, y_te = train_test_split(
        X, y, test_size=0.2, stratify=y, random_state=42
    )
    LOG.info("train=%d test=%d fraud_train=%d fraud_test=%d",
             len(X_tr), len(X_te), int(y_tr.sum()), int(y_te.sum()))

    pos_weight = (len(y_tr) - y_tr.sum()) / max(int(y_tr.sum()), 1)
    LOG.info("scale_pos_weight=%.2f", pos_weight)

    model = XGBClassifier(
        n_estimators=300,
        max_depth=6,
        learning_rate=0.1,
        scale_pos_weight=pos_weight,
        eval_metric="logloss",
        n_jobs=-1,
        random_state=42,
        tree_method="hist",
    )
    model.fit(X_tr, y_tr)

    y_score = model.predict_proba(X_te)[:, 1]
    y_pred = (y_score >= 0.5).astype(int)

    roc_auc = roc_auc_score(y_te, y_score)
    p_at_100 = precision_at_k(y_te, y_score, 100)
    prec = precision_score(y_te, y_pred, zero_division=0)
    rec = recall_score(y_te, y_pred, zero_division=0)
    cm = confusion_matrix(y_te, y_pred)

    LOG.info("ROC-AUC=%.4f", roc_auc)
    LOG.info("P@100=%.4f  precision=%.4f  recall=%.4f", p_at_100, prec, rec)
    LOG.info("confusion matrix:\n%s", cm)
    LOG.info("classification report:\n%s",
             classification_report(y_te, y_pred, digits=4))

    models_dir = Path("models")
    models_dir.mkdir(exist_ok=True)

    joblib.dump(
        {"model": model, "feature_cols": FEATURE_COLS},
        models_dir / "model.pkl",
    )

    metrics = {
        "roc_auc": float(roc_auc),
        "precision_at_100": float(p_at_100),
        "precision": float(prec),
        "recall": float(rec),
        "confusion_matrix": cm.tolist(),
        "n_train": int(len(X_tr)),
        "n_test": int(len(X_te)),
        "fraud_rate_train": float(y_tr.mean()),
        "fraud_rate_test": float(y_te.mean()),
        "scale_pos_weight": float(pos_weight),
    }
    (models_dir / "metrics.json").write_text(json.dumps(metrics, indent=2))

    fpr, tpr, _ = roc_curve(y_te, y_score)
    pd.DataFrame({"fpr": fpr, "tpr": tpr}).to_csv(
        models_dir / "roc_curve.csv", index=False
    )

    LOG.info("saved model.pkl, metrics.json, roc_curve.csv -> models/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
