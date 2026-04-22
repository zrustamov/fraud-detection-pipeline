"""FastAPI fraud-scoring service.

POST /score
    Header: X-API-Key
    Body:   ScoreRequest (card_id, amount, V1..V28)
    Returns fraud probability.

On each request: validates the API key, pulls the card's rolling features
from Redis (key `features:<card_id>`), merges them with the request body,
runs the pickled XGBoost model, logs an audit line with a hashed card_id.
"""

from __future__ import annotations

import hashlib
import logging
import os
from pathlib import Path

import joblib
import numpy as np
import redis
from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

LOG = logging.getLogger("serving")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)

API_KEY = os.getenv("FRAUD_API_KEY", "demo-api-key-change-me")
MODEL_PATH = Path(os.getenv("MODEL_PATH", "models/model.pkl"))
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

ROLLING_FEATS = ("txn_count_5m", "amount_sum_5m", "amount_avg_5m", "amount_max_5m")

app = FastAPI(title="Fraud scoring service", version="0.1.0")

LOG.info("loading model from %s", MODEL_PATH)
_bundle = joblib.load(MODEL_PATH)
model = _bundle["model"]
feature_cols: list[str] = _bundle["feature_cols"]
LOG.info("model loaded; feature_cols=%d", len(feature_cols))

rds = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def _hash_card(card_id: str) -> str:
    return hashlib.sha256(card_id.encode()).hexdigest()[:16]


def require_api_key(x_api_key: str | None = Header(default=None, alias="X-API-Key")):
    if not x_api_key or x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="invalid or missing api key")
    return True


class ScoreRequest(BaseModel):
    card_id: str
    amount: float
    V1: float; V2: float; V3: float; V4: float; V5: float; V6: float; V7: float
    V8: float; V9: float; V10: float; V11: float; V12: float; V13: float; V14: float
    V15: float; V16: float; V17: float; V18: float; V19: float; V20: float; V21: float
    V22: float; V23: float; V24: float; V25: float; V26: float; V27: float; V28: float


class ScoreResponse(BaseModel):
    fraud_probability: float
    redis_feature_hit: bool
    rolling_features: dict = Field(..., description="features retrieved from Redis")


def lookup_rolling(card_id: str) -> tuple[dict, bool]:
    raw = rds.hgetall(f"features:{card_id}")
    if not raw:
        return {k: 0.0 for k in ROLLING_FEATS}, False
    return {k: float(raw.get(k, 0.0)) for k in ROLLING_FEATS}, True


@app.get("/health")
def health():
    return {"status": "ok", "feature_cols": len(feature_cols)}


@app.post("/score", response_model=ScoreResponse)
def score(req: ScoreRequest, _auth: bool = Depends(require_api_key)):
    rolling, hit = lookup_rolling(req.card_id)
    row = {
        **rolling,
        "amount": req.amount,
        **{f"V{i}": getattr(req, f"V{i}") for i in range(1, 29)},
    }
    x = np.array([[row[c] for c in feature_cols]])
    prob = float(model.predict_proba(x)[0, 1])

    LOG.info("score card=%s hit=%s prob=%.4f",
             _hash_card(req.card_id), hit, prob)

    return ScoreResponse(
        fraud_probability=prob,
        redis_feature_hit=hit,
        rolling_features=rolling,
    )
