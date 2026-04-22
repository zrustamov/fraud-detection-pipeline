"""Replay creditcard.csv into a Kafka topic as JSON events.

The OpenML creditcard dataset is static, so we simulate a live event stream
by replaying rows at a configurable rate. The dataset has no card/user
column, so a synthetic card_id is assigned by row index mod N_CARDS — this
gives repeated cards across time, which is what the downstream windowed
feature aggregates need to be meaningful.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer

LOG = logging.getLogger("producer")

N_CARDS = 5000
FEATURE_COLS = [f"V{i}" for i in range(1, 29)]


def build_event(row: pd.Series, card_id: str) -> dict:
    return {
        "card_id": card_id,
        "amount": float(row["Amount"]),
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "label": int(row["Class"]),
        **{col: float(row[col]) for col in FEATURE_COLS},
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Replay creditcard.csv into Kafka.")
    parser.add_argument("--csv", default="data/raw/creditcard.csv")
    parser.add_argument("--topic", default="transactions")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--rate", type=float, default=200.0,
                        help="events per second (0 = no throttle)")
    parser.add_argument("--max", type=int, default=0,
                        help="stop after N events (0 = all)")
    parser.add_argument("--shuffle", action="store_true",
                        help="shuffle rows before sending")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )

    csv_path = Path(args.csv)
    if not csv_path.exists():
        LOG.error("CSV not found at %s", csv_path.resolve())
        return 1

    LOG.info("loading %s", csv_path)
    df = pd.read_csv(csv_path)
    if args.shuffle:
        df = df.sample(frac=1.0, random_state=42).reset_index(drop=True)
    LOG.info("loaded %d rows (fraud rate %.4f)", len(df), df["Class"].mean())

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        linger_ms=10,
        acks=1,
    )

    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    sent = 0
    t0 = time.monotonic()

    try:
        for idx, row in df.iterrows():
            card_id = f"CARD_{idx % N_CARDS:05d}"
            event = build_event(row, card_id)
            producer.send(args.topic, key=card_id, value=event)

            sent += 1
            if sent % 1000 == 0:
                rate = sent / (time.monotonic() - t0)
                LOG.info("sent=%d actual_rate=%.1f evt/s", sent, rate)

            if args.max and sent >= args.max:
                break

            if interval:
                time.sleep(interval)

    except KeyboardInterrupt:
        LOG.info("interrupted after %d events", sent)
    finally:
        producer.flush(timeout=30)
        producer.close()

    elapsed = time.monotonic() - t0
    LOG.info("done: sent=%d elapsed=%.1fs avg_rate=%.1f evt/s",
             sent, elapsed, sent / max(elapsed, 1e-9))
    return 0


if __name__ == "__main__":
    sys.exit(main())
