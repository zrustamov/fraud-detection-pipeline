# Evaluation scripts

Scripts that produce the numbers and figures used in the technical report and the final presentation.

## Latency benchmark

```
python evaluation/measure_latency.py --n 2000 --concurrency 8
```

Sends concurrent POSTs to `/score` with random card_ids and reports p50/p95/p99 latency plus sustained throughput. Output written to `models/latency.json`.

Last run: p50 **21 ms**, p95 **27 ms**, p99 **31 ms**, sustained **355 req/s**.

## Pipeline throughput

```
python evaluation/measure_throughput.py
```

Reads all Parquet files in `data/features/` and computes end-to-end throughput from the `event_ts` column, excluding idle gaps larger than 5 seconds (so partial reruns don't dilute the number). Output written to `models/throughput.json`.

Last run: **2,880 events/sec** active throughput over 285,307 events.

## Figures and slides

```
python docs/build_presentation.py
```

Renders `docs/figures/{roc_curve,confusion_matrix,latency,architecture}.png` and assembles the final `docs/presentation.pptx`. Consumes `models/metrics.json`, `models/roc_curve.csv`, `models/latency.json`, `models/throughput.json`.
