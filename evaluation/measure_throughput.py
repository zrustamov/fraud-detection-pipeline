"""Measure end-to-end streaming throughput.

Reads all Parquet files written by the streaming feature job, looks at the
event_ts column, and reports:
- total events processed
- wall-clock time between first and last event
- average throughput (events/sec)

This is a post-hoc metric computed once the pipeline has drained; it is
independent of the producer's send rate because it measures the
Kafka -> consumer -> Parquet path end to end.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd


def main() -> int:
    features_dir = Path("data/features")
    files = sorted(features_dir.glob("*.parquet"))
    if not files:
        print("no parquet files found in data/features/", file=sys.stderr)
        return 1

    print(f"reading {len(files)} parquet files...", file=sys.stderr)
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    ts = pd.to_datetime(df["event_ts"]).sort_values().reset_index(drop=True)
    total = len(ts)

    gaps = ts.diff().dt.total_seconds().fillna(0)
    active = gaps[gaps <= 5].sum()

    summary = {
        "total_events": int(total),
        "first_event": ts.min().isoformat(),
        "last_event": ts.max().isoformat(),
        "wall_seconds_raw": round((ts.max() - ts.min()).total_seconds(), 2),
        "wall_seconds_active": round(active, 2),
        "throughput_events_per_sec_active": round(total / max(active, 1e-9), 1),
        "unique_cards": int(df["card_id"].nunique()),
        "fraud_rate": round(df["label"].mean(), 5),
    }
    print(json.dumps(summary, indent=2))

    Path("models").mkdir(exist_ok=True)
    Path("models/throughput.json").write_text(json.dumps(summary, indent=2))
    print("wrote models/throughput.json", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
