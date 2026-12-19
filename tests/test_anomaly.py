import pandas as pd

from factory.anomaly import FEATURES, evaluate, robust_z, summarise


def _history(n=20):
    rows = []
    for i in range(n):
        rows.append({"run_id": "r0", "source_id": "bookings", "source_file": f"/x/bookings_{i}.csv",
                     "business_date": f"2026-11-{i + 1:02d}", "rows_total": 330 + (i % 5) * 8, "quarantine_rate": 0.0,
                     "duplicate_rate": 0.0, "late_rate": 0.0, "avg_amount": 540 + (i % 3) * 10, "drift_rate": 0.0})
    return pd.DataFrame(rows)


def test_robust_z_flags_a_quarantine_burst_and_explains_it():
    hist = _history()
    row = hist.iloc[0].copy()
    row["quarantine_rate"] = 0.07
    s = summarise(robust_z(hist.iloc[1:], row), threshold=3.5, cap=10)
    assert s["is_anomaly"] and s["top_features"][0]["feature"] == "quarantine_rate"


def test_normal_batch_is_not_flagged_even_with_zero_mad():
    hist = _history()
    s = summarise(robust_z(hist.iloc[1:], hist.iloc[0]), threshold=3.5, cap=10)
    assert not s["is_anomaly"]


def test_evaluation_counts_planted_labels():
    feats = _history(24)
    feats.loc[3, "rows_total"] = 80  # partial extract
    feats.loc[9, "avg_amount"] = 54000  # cents instead of dollars
    feats["file"] = feats["source_file"].str.rsplit("/", n=1).str[-1]
    labels = {("bookings", "bookings_3.csv"), ("bookings", "bookings_9.csv")}
    ev = evaluate(feats[["run_id", "source_id", "source_file", "business_date", *FEATURES]], labels,
                  {"robust_z_threshold": 3.5, "min_history": 7, "iforest_contamination": 0.08})
    assert ev["methods"]["robust_z"]["tp"] == 2 and ev["methods"]["robust_z"]["fn"] == 0
