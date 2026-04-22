# Data

- `raw/creditcard.csv` — *Credit Card Fraud Detection* dataset (Dal Pozzolo et al., ULB). 284,807 rows, 0.17% fraud, ~149 MB. Gitignored.
- `features/` — Parquet files written by the Spark streaming job. Gitignored.

## Source

Fetched from OpenML (no auth needed) via scikit-learn:

```python
from sklearn.datasets import fetch_openml
df = fetch_openml("creditcard", version=1, as_frame=True, parser="pandas").frame
df.to_csv("data/raw/creditcard.csv", index=False)
```

OpenML's mirror omits the original `Time` column (which was "seconds since start of collection," not a real timestamp). The producer stamps each event with wall-clock time at send.

## Columns

- `V1`..`V28` — PCA-anonymised features (original bank dropped raw features for privacy).
- `Amount` — transaction amount.
- `Class` — label (0 = legitimate, 1 = fraud). Fraud prevalence ≈ 0.17%.

## Citation

Dal Pozzolo, A., Boracchi, G., Caelen, O., Alippi, C., Bontempi, G. *Credit card fraud detection: A realistic modeling and a novel learning strategy.* IEEE Transactions on Neural Networks and Learning Systems, 2017.
