"""Hammer POST /score with concurrent requests, report p50/p95/p99."""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import json
import random
import statistics
import sys
import time
from pathlib import Path

import requests


def make_request_body(card_pool: int = 5000) -> dict:
    return {
        "card_id": f"CARD_{random.randint(0, card_pool - 1):05d}",
        "amount": round(random.uniform(1, 500), 2),
        **{f"V{i}": random.gauss(0, 1) for i in range(1, 29)},
    }


def one(url: str, api_key: str) -> tuple[int, float]:
    body = make_request_body()
    t0 = time.perf_counter()
    try:
        r = requests.post(
            url, json=body,
            headers={"X-API-Key": api_key},
            timeout=10,
        )
        dt = (time.perf_counter() - t0) * 1000
        return r.status_code, dt
    except requests.RequestException:
        dt = (time.perf_counter() - t0) * 1000
        return -1, dt


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://127.0.0.1:8000/score")
    p.add_argument("--api-key", default="demo-api-key-change-me")
    p.add_argument("--n", type=int, default=2000)
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--out", default="models/latency.json")
    args = p.parse_args()

    print(f"sending {args.n} requests with concurrency={args.concurrency} "
          f"to {args.url}", file=sys.stderr)

    latencies: list[float] = []
    errors = 0
    t0 = time.perf_counter()

    with cf.ThreadPoolExecutor(max_workers=args.concurrency) as ex:
        futures = [ex.submit(one, args.url, args.api_key) for _ in range(args.n)]
        for f in cf.as_completed(futures):
            code, dt = f.result()
            if code != 200:
                errors += 1
            else:
                latencies.append(dt)

    wall = time.perf_counter() - t0
    if not latencies:
        print("no successful requests", file=sys.stderr)
        return 1

    latencies.sort()
    n = len(latencies)
    summary = {
        "requests_sent": args.n,
        "successful": n,
        "errors": errors,
        "wall_seconds": round(wall, 2),
        "throughput_rps": round(n / wall, 1),
        "latency_ms": {
            "min": round(min(latencies), 2),
            "p50": round(statistics.median(latencies), 2),
            "p95": round(latencies[int(n * 0.95)], 2),
            "p99": round(latencies[min(n - 1, int(n * 0.99))], 2),
            "max": round(max(latencies), 2),
            "mean": round(statistics.fmean(latencies), 2),
        },
    }
    print(json.dumps(summary, indent=2))

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(summary, indent=2))
    print(f"wrote {out_path}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
