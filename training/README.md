# Training

Offline XGBoost training on the Parquet feature table produced by [`streaming/feature_job.py`](../streaming/feature_job.py).

```
python training/train.py
```

Pipeline:

1. Concatenate all Parquet files in `data/features/`.
2. Stratified 80/20 train-test split on the `label` column.
3. Fit `XGBClassifier` (300 trees, depth 6, lr 0.1, `scale_pos_weight` set to the empirical negatives/positives ratio — ~578 here).
4. Evaluate: ROC-AUC, precision@100, precision, recall, confusion matrix.
5. Pickle `{"model": ..., "feature_cols": [...]}` to `models/model.pkl`.
6. Write `models/metrics.json` and `models/roc_curve.csv`.

Measured results on the last full run (57,062 test rows, 98 fraud cases):

- ROC-AUC **0.9818**
- Precision@100 **0.79**
- Precision / Recall @ 0.5: **0.87 / 0.79**

See [docs/report.md § 6, § 8](../docs/report.md).
