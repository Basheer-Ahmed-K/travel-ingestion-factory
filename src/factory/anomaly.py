"""Batch-level anomaly scoring.

Every delivered file (batch) becomes one feature vector computed by the pipeline itself. Each feature is compared
with the same source's history using a robust z-score (median / MAD), so every score can be explained as
"feature X was N robust standard deviations from its usual value". An IsolationForest provides a multivariate
cross-check. Both are evaluated against the anomalies planted (and labelled) by the data generator.
"""
from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd

from . import sqlgen
from .sqlgen import lit

FEATURES = ["rows_total", "quarantine_rate", "duplicate_rate", "late_rate", "avg_amount", "drift_rate"]
# superseded_rate is kept in the evidence but not scored: in multi-day loads it reflects batch composition, not quality.
# Minimum dispersion so a perfectly stable history (MAD = 0) does not turn tiny changes into huge z-scores.
ABS_FLOOR = {"quarantine_rate": 0.01, "duplicate_rate": 0.01, "late_rate": 0.01, "superseded_rate": 0.02,
             "drift_rate": 0.01}
REL_FLOOR = 0.05
NUMERIC = ["rows_total", "inserted", "updated", "unchanged", "superseded", "duplicate_in_batch", "duplicate_replay",
           "quarantined", "late_rows", "warn_rows", "avg_amount", "sum_amount", "drift_values"]


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def build_features(metrics: pd.DataFrame) -> pd.DataFrame:
    df = metrics.copy()
    for c in NUMERIC:
        df[c] = pd.to_numeric(df.get(c), errors="coerce")
    total = df["rows_total"].clip(lower=1)
    out = df[["run_id", "source_id", "source_file", "business_date"]].copy()
    out["rows_total"] = df["rows_total"].astype(float)
    out["quarantine_rate"] = df["quarantined"].fillna(0) / total
    out["duplicate_rate"] = (df["duplicate_in_batch"].fillna(0) + df["duplicate_replay"].fillna(0)) / total
    out["late_rate"] = df["late_rows"].fillna(0) / total
    out["superseded_rate"] = df["superseded"].fillna(0) / total
    out["avg_amount"] = df["avg_amount"].astype(float)
    out["drift_rate"] = df["drift_values"].fillna(0) / total
    out["file"] = out["source_file"].astype(str).str.rsplit("/", n=1).str[-1]
    return out


def robust_z(history: pd.DataFrame, row: pd.Series) -> dict[str, dict[str, float]]:
    """Per-feature robust z-score of ``row`` against ``history``."""
    result: dict[str, dict[str, float]] = {}
    for f in FEATURES:
        h = history[f].dropna().astype(float)
        x = row[f]
        if len(h) == 0 or x is None or (isinstance(x, float) and math.isnan(x)):
            continue
        med = float(h.median())
        mad = float((h - med).abs().median())
        floor = ABS_FLOOR.get(f) or (REL_FLOOR * abs(med)) or 1e-9
        scale = 1.4826 * max(mad, floor)
        result[f] = {"value": round(float(x), 6), "median": round(med, 6), "mad": round(mad, 6),
                     "z": round((float(x) - med) / scale, 3)}
    return result


def summarise(z: dict[str, dict[str, float]], threshold: float, cap: float) -> dict[str, Any]:
    if not z:
        return {"max_abs_z": None, "anomaly_score": None, "is_anomaly": False, "top_features": []}
    ranked = sorted(z.items(), key=lambda kv: abs(kv[1]["z"]), reverse=True)
    max_abs = abs(ranked[0][1]["z"])
    return {
        "max_abs_z": round(max_abs, 3),
        "anomaly_score": round(100.0 * min(1.0, max_abs / cap), 1),
        "is_anomaly": max_abs >= threshold,
        "top_features": [{"feature": f, **v} for f, v in ranked[:3]],
    }


def _iforest(history: pd.DataFrame, targets: pd.DataFrame, contamination: float) -> tuple[np.ndarray, np.ndarray]:
    from sklearn.ensemble import IsolationForest

    feats = [f for f in FEATURES if history[f].notna().all() and targets[f].notna().all()]
    med = history[feats].median()
    mad = (history[feats] - med).abs().median()
    scale = 1.4826 * np.maximum(mad.values, [ABS_FLOOR.get(f) or max(REL_FLOOR * abs(med[f]), 1e-9) for f in feats])
    xh = ((history[feats] - med) / scale).values
    xt = ((targets[feats] - med) / scale).values
    model = IsolationForest(n_estimators=200, contamination=contamination, random_state=42).fit(xh)
    return -model.score_samples(xt), model.predict(xt) == -1


def score_frame(features: pd.DataFrame, target_mask: pd.Series, anomaly_cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """Score target rows against the rest of their source's history (leave-one-out for the target itself)."""
    threshold = float(anomaly_cfg.get("robust_z_threshold", 3.5))
    cap = float(anomaly_cfg.get("score_cap_z", 10))
    min_hist = int(anomaly_cfg.get("min_history", 7))
    contamination = float(anomaly_cfg.get("iforest_contamination", 0.08))
    out: list[dict[str, Any]] = []
    for sid, grp in features.groupby("source_id"):
        targets = grp[target_mask.loc[grp.index]]
        if targets.empty:
            continue
        others = grp[~target_mask.loc[grp.index]]
        if_hist = others if len(others) >= min_hist else grp
        try:
            if_scores, if_flags = _iforest(if_hist, targets, contamination) if len(if_hist) >= min_hist else (None, None)
        except Exception:  # noqa: BLE001 - the explainable z-score remains the primary signal
            if_scores, if_flags = None, None
        for i, (idx, row) in enumerate(targets.iterrows()):
            history = grp.drop(index=idx)
            z = robust_z(history, row) if len(history) >= min_hist else {}
            s = summarise(z, threshold, cap)
            out.append({
                "run_id": row["run_id"], "source_id": sid, "source_file": row["source_file"],
                "business_date": row["business_date"], "anomaly_score": s["anomaly_score"], "max_abs_z": s["max_abs_z"],
                "iforest_score": round(float(if_scores[i]), 4) if if_scores is not None else None,
                "iforest_flag": bool(if_flags[i]) if if_flags is not None else None,
                "is_anomaly": bool(s["is_anomaly"]), "top_features": json.dumps(s["top_features"]),
                "features": json.dumps({f: (None if pd.isna(row[f]) else round(float(row[f]), 6)) for f in FEATURES}),
                "history_n": int(len(history)), "method": "robust_z(median/MAD)+isolation_forest",
            })
    return out


def load_metrics(cfg, ex) -> pd.DataFrame:
    """Batch metrics for delivered files; approved replay batches (replay://) are operator actions, not deliveries."""
    return pd.DataFrame(ex.execute(f"SELECT * FROM {cfg.t('ops', 'batch_metrics')} "
                                   "WHERE source_file NOT LIKE 'replay://%'"))


def score_run(cfg, ex, run_id: str) -> dict[str, Any]:
    metrics = load_metrics(cfg, ex)
    if metrics.empty or run_id not in set(metrics["run_id"]):
        return {"rows_in": 0, "rows_out": 0, "scored": 0, "anomalies": 0}
    feats = build_features(metrics)
    rows = score_frame(feats, feats["run_id"] == run_id, cfg.anomaly)
    now = utcnow()
    for r in rows:
        r["scored_at"] = now
    cols = ["run_id", "source_id", "source_file", "business_date", "anomaly_score", "max_abs_z", "iforest_score",
            "iforest_flag", "is_anomaly", "top_features", "features", "history_n", "method", "scored_at"]
    for i in range(0, len(rows), 300):
        ex.execute(sqlgen.insert_values(cfg.t("ops", "anomaly_scores"), cols, rows[i:i + 300]))
    flagged = [r for r in rows if r["is_anomaly"]]
    return {"rows_in": len(rows), "rows_out": len(flagged), "scored": len(rows), "anomalies": len(flagged),
            "flagged_files": [str(r["source_file"]).rsplit("/", 1)[-1] for r in flagged]}


def _prf(tp: int, fp: int, fn: int) -> tuple[float, float, float]:
    p = tp / (tp + fp) if tp + fp else 0.0
    r = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * p * r / (p + r) if p + r else 0.0
    return round(p, 3), round(r, 3), round(f1, 3)


def evaluate(features: pd.DataFrame, labelled_files: set[tuple[str, str]], anomaly_cfg: dict[str, Any]) -> dict[str, Any]:
    """Leave-one-out evaluation on history batches against planted labels (source_id, file name)."""
    scored = pd.DataFrame(score_frame(features, pd.Series(True, index=features.index), anomaly_cfg))
    scored["file"] = scored["source_file"].astype(str).str.rsplit("/", n=1).str[-1]
    scored["label"] = [(s, f) in labelled_files for s, f in zip(scored["source_id"], scored["file"])]
    results = {}
    for method, col in (("robust_z", "is_anomaly"), ("isolation_forest", "iforest_flag")):
        pred = scored[col].fillna(False).astype(bool)
        tp = int((pred & scored["label"]).sum())
        fp = int((pred & ~scored["label"]).sum())
        fn = int((~pred & scored["label"]).sum())
        tn = int((~pred & ~scored["label"]).sum())
        p, r, f1 = _prf(tp, fp, fn)
        results[method] = {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": p, "recall": r, "f1": f1}
    detail = scored[scored["label"] | scored["is_anomaly"] | scored["iforest_flag"].fillna(False)][
        ["source_id", "file", "label", "max_abs_z", "anomaly_score", "is_anomaly", "iforest_score", "iforest_flag",
         "top_features"]].sort_values(["label", "max_abs_z"], ascending=False)
    return {"n_batches": int(len(scored)), "n_positive": int(scored["label"].sum()), "methods": results,
            "detail": detail.to_dict(orient="records")}


def write_evaluation(cfg, ex, ev: dict[str, Any]) -> None:
    now = utcnow()
    threshold = float(cfg.anomaly.get("robust_z_threshold", 3.5))
    rows = [{"evaluated_at": now, "method": m, "threshold": threshold if m == "robust_z" else None,
             "n_batches": ev["n_batches"], "n_positive": ev["n_positive"], **v,
             "details": json.dumps(ev["detail"], default=str)} for m, v in ev["methods"].items()]
    ex.execute(sqlgen.insert_values(cfg.t("ops", "model_evaluation"),
                                    ["evaluated_at", "method", "threshold", "n_batches", "n_positive", "tp", "fp", "fn",
                                     "tn", "precision", "recall", "f1", "details"], rows))


__all__ = ["build_features", "robust_z", "score_frame", "score_run", "evaluate", "write_evaluation", "lit"]
