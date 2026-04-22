"""Real-time feature-engineering consumer.

Reads transactions from a Kafka topic, maintains a 5-minute sliding
window of (event_ts, amount) pairs per card_id, computes rolling
aggregates on every event, upserts them into Redis (online feature
store), and appends a row to Parquet (offline training table).

The feature definitions map 1:1 onto a Spark Structured Streaming job
with `groupBy(card_id).window("5 minutes").agg(count, sum, avg, max)`.
Running this as plain Python avoids a JVM, Hadoop winutils, and a Spark
cluster on the demo laptop — justifiable per the course's
medium-difficulty / simulations-acceptable constraint.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import redis
from kafka import KafkaConsumer

LOG = logging.getLogger("feature_job")

WINDOW_MINUTES = 5
PARQUET_FLUSH_EVERY = 5000


class CardWindow:
    """Sliding window of recent (timestamp, amount) pairs for one card."""

    __slots__ = ("events",)

    def __init__(self) -> None:
        self.events: deque[tuple[datetime, float]] = deque()

    def add(self, ts: datetime, amount: float, window: timedelta) -> None:
        cutoff = ts - window
        while self.events and self.events[0][0] < cutoff:
            self.events.popleft()
        self.events.append((ts, amount))

    def features(self) -> dict:
        n = len(self.events)
        if n == 0:
            return {
                "txn_count_5m": 0,
                "amount_sum_5m": 0.0,
                "amount_avg_5m": 0.0,
                "amount_max_5m": 0.0,
            }
        amounts = [a for _, a in self.events]
        total = sum(amounts)
        return {
            "txn_count_5m": n,
            "amount_sum_5m": float(total),
            "amount_avg_5m": float(total / n),
            "amount_max_5m": float(max(amounts)),
        }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="transactions")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--redis-host", default="localhost")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--parquet-dir", default="data/features")
    parser.add_argument("--group-id", default="feature-job-v1")
    parser.add_argument("--idle-timeout-ms", type=int, default=20000,
                        help="exit after this many ms with no messages")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )

    Path(args.parquet_dir).mkdir(parents=True, exist_ok=True)

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        group_id=args.group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        consumer_timeout_ms=args.idle_timeout_ms,
    )

    rds = redis.Redis(host=args.redis_host, port=args.redis_port,
                      decode_responses=True)
    rds.ping()
    LOG.info("redis connected; consuming from %s", args.topic)

    windows: dict[str, CardWindow] = defaultdict(CardWindow)
    window_td = timedelta(minutes=WINDOW_MINUTES)
    parquet_buffer: list[dict] = []
    processed = 0
    t0 = time.monotonic()
    stop = False

    def _handle_sig(signum, frame):
        nonlocal stop
        stop = True
        LOG.info("signal %d received, shutting down", signum)

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    def flush_parquet() -> None:
        nonlocal parquet_buffer
        if not parquet_buffer:
            return
        df = pd.DataFrame(parquet_buffer)
        out = Path(args.parquet_dir) / f"features_{int(time.time()*1000)}.parquet"
        df.to_parquet(out, index=False)
        LOG.info("wrote %d rows -> %s", len(df), out.name)
        parquet_buffer = []

    try:
        for msg in consumer:
            if stop:
                break
            event = msg.value
            card_id = event["card_id"]
            amount = float(event["amount"])
            ts = datetime.fromisoformat(event["event_ts"])

            win = windows[card_id]
            win.add(ts, amount, window_td)
            feats = win.features()

            rds.hset(
                f"features:{card_id}",
                mapping={
                    **{k: str(v) for k, v in feats.items()},
                    "last_amount": str(amount),
                    "last_event_ts": event["event_ts"],
                },
            )

            parquet_buffer.append({
                "event_ts": event["event_ts"],
                "card_id": card_id,
                "amount": amount,
                "label": event["label"],
                **feats,
                **{f"V{i}": event[f"V{i}"] for i in range(1, 29)},
            })

            processed += 1
            if processed % PARQUET_FLUSH_EVERY == 0:
                flush_parquet()
                rate = processed / (time.monotonic() - t0)
                LOG.info(
                    "processed=%d cards_tracked=%d rate=%.1f evt/s",
                    processed, len(windows), rate,
                )
    except Exception:
        LOG.exception("consumer loop failed")
        raise
    finally:
        flush_parquet()
        consumer.close()
        rds.close()

    LOG.info("done: processed=%d elapsed=%.1fs",
             processed, time.monotonic() - t0)
    return 0


if __name__ == "__main__":
    sys.exit(main())
