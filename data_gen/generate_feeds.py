"""Generate travel feed files from Databricks' approved synthetic Wanderbricks dataset (samples.wanderbricks).

The source window 2025-06-25..2025-07-29 is re-dated (+507 days) so business dates run 2026-11-14..2026-12-18.

Stages written to data/generated/<stage>/<source_id>/ (delivered to the landing volume one stage at a time):
  history    33 business days with 5 planted, labelled anomalies (ground truth for model evaluation)
  day1       2026-12-17, a clean day (happy path)
  day2       2026-12-18, the bad day: invalid values, a duplicate batch resend, schema drift (feed v2) and
             late / out-of-order events; the property_ref and payments files are withheld
  day2_late  the withheld files arriving late (dependency + freshness recovery)

Usage: python data_gen/generate_feeds.py --profile hackathon
"""
from __future__ import annotations

import argparse
import json
import random
import shutil
import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from factory.executor import WarehouseExecutor  # noqa: E402

SRC_START = date(2025, 6, 25)
SRC_END = date(2025, 7, 29)
DAY1 = date(2026, 12, 17)
DAY2 = date(2026, 12, 18)
OFFSET = pd.Timedelta(days=(DAY2 - SRC_END).days)
OUT = ROOT / "data" / "generated"
TS = "%Y-%m-%dT%H:%M:%S"

PLANTED = [
    ("bookings", date(2026, 11, 20), "volume_drop", "Partial CRM extract: only ~25% of the day's bookings"),
    ("booking_updates", date(2026, 11, 27), "null_status_burst", "30% of partner events arrive without a status"),
    ("payments", date(2026, 12, 3), "amount_unit_error", "Gateway sent amounts in cents (x100) - passes every row rule"),
    ("bookings", date(2026, 12, 9), "duplicate_burst", "25% of rows duplicated inside the extract"),
    ("booking_updates", date(2026, 12, 12), "late_event_burst", "35% of events are 4 days late"),
]


def _s(v) -> str:
    return "" if v is None or (isinstance(v, float) and pd.isna(v)) or v is pd.NaT else str(v)


def pull(profile: str, warehouse_id: str) -> dict[str, pd.DataFrame]:
    ex = WarehouseExecutor(warehouse_id=warehouse_id, catalog="samples", profile=profile)
    lo, hi = SRC_START.isoformat(), (SRC_END + timedelta(days=1)).isoformat()
    win = f"b.created_at >= '{lo}' AND b.created_at < '{hi}'"
    q = {
        "bookings": f"""SELECT b.booking_id, b.user_id, b.property_id, b.check_in, b.check_out, b.guests_count,
                   b.total_amount, b.status, b.created_at, b.updated_at
                   FROM samples.wanderbricks.bookings b WHERE {win}""",
        "booking_updates": f"""SELECT u.booking_update_id, u.booking_id, u.status, u.total_amount, u.check_in, u.check_out,
                   u.guests_count, u.property_id, u.user_id, u.created_at, u.updated_at
                   FROM samples.wanderbricks.booking_updates u
                   JOIN samples.wanderbricks.bookings b ON b.booking_id = u.booking_id
                   WHERE {win} AND u.updated_at >= '{lo}' AND u.updated_at < '{hi}'""",
        "payments": f"""SELECT p.payment_id, p.booking_id, p.amount, p.payment_method, p.status, p.payment_date
                   FROM samples.wanderbricks.payments p
                   JOIN samples.wanderbricks.bookings b ON b.booking_id = p.booking_id
                   WHERE {win} AND p.payment_date >= '{lo}' AND p.payment_date < '{hi}'""",
        "properties": f"""SELECT p.property_id, p.destination_id, d.destination, d.country, p.property_type, p.base_price
                   FROM samples.wanderbricks.properties p
                   JOIN samples.wanderbricks.destinations d ON d.destination_id = p.destination_id
                   WHERE p.property_id IN (SELECT DISTINCT b.property_id FROM samples.wanderbricks.bookings b WHERE {win})""",
    }
    frames = {}
    for name, sql in q.items():
        frames[name] = pd.DataFrame(ex.execute(sql))
        print(f"pulled {name}: {len(frames[name])} rows")
    return frames


def redate(frames: dict[str, pd.DataFrame]) -> None:
    def ts(df, cols):
        for c in cols:
            df[c] = pd.to_datetime(df[c], utc=True).dt.tz_localize(None) + OFFSET

    def dt(df, cols):
        for c in cols:
            df[c] = pd.to_datetime(df[c]) + OFFSET

    ts(frames["bookings"], ["created_at", "updated_at"])
    dt(frames["bookings"], ["check_in", "check_out"])
    ts(frames["booking_updates"], ["created_at", "updated_at"])
    dt(frames["booking_updates"], ["check_in", "check_out"])
    ts(frames["payments"], ["payment_date"])


def booking_rows(df: pd.DataFrame) -> list[dict[str, str]]:
    return [
        {
            "booking_id": _s(r.booking_id), "user_id": _s(r.user_id), "property_id": _s(r.property_id),
            "check_in": r.check_in.strftime("%Y-%m-%d"), "check_out": r.check_out.strftime("%Y-%m-%d"),
            "guests_count": _s(r.guests_count), "total_amount": f"{float(r.total_amount):.2f}", "status": _s(r.status),
            "created_at": r.created_at.strftime(TS), "updated_at": r.updated_at.strftime(TS),
        }
        for r in df.itertuples(index=False)
    ]


def update_events(df: pd.DataFrame) -> list[dict]:
    return [
        {
            "booking_update_id": int(r.booking_update_id), "booking_id": int(r.booking_id), "status": r.status,
            "total_amount": round(float(r.total_amount), 2), "check_in": r.check_in.strftime("%Y-%m-%d"),
            "check_out": r.check_out.strftime("%Y-%m-%d"), "guests_count": int(r.guests_count),
            "property_id": int(r.property_id), "user_id": int(r.user_id),
            "created_at": r.created_at.strftime(TS), "updated_at": r.updated_at.strftime(TS),
        }
        for r in df.itertuples(index=False)
    ]


def write_csv(path: Path, rows: list[dict], columns: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows, columns=columns).to_csv(path, index=False)


def write_ndjson(path: Path, events: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")


def write_parquet(path: Path, df: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    out = df.copy()
    out["payment_date"] = pd.to_datetime(out["payment_date"]).dt.tz_localize("UTC")
    out["payment_id"] = out["payment_id"].astype("int64")
    out["booking_id"] = out["booking_id"].astype("int64")
    out["amount"] = out["amount"].astype("float64").round(4)
    out.to_parquet(path, index=False)


BOOKING_COLS = ["booking_id", "user_id", "property_id", "check_in", "check_out", "guests_count", "total_amount",
                "status", "created_at", "updated_at"]
REF_COLS = ["property_id", "destination_id", "destination", "country", "property_type", "base_price"]


def stage_of(d: date) -> str:
    return "day1" if d == DAY1 else "day2" if d == DAY2 else "history"


def generate(frames: dict[str, pd.DataFrame], seed: int) -> dict:
    rng = random.Random(seed)
    if OUT.exists():  # delete files only: folders may be held open by OneDrive/IDE sync on Windows
        for f in sorted(OUT.rglob("*"), reverse=True):
            if f.is_file():
                f.unlink()
    bk, up, pm, props = frames["bookings"], frames["booking_updates"], frames["payments"], frames["properties"]
    bk["bdate"] = bk["created_at"].dt.date
    up["bdate"] = up["updated_at"].dt.date
    pm["bdate"] = pm["payment_date"].dt.date
    props = props.set_index("property_id")
    labels: dict = {"planted_history_anomalies": [], "day2_faults": [], "invalid_records": [],
                    "seed": seed, "source": "samples.wanderbricks", "redate_offset_days": OFFSET.days}
    planted = {(s, d): (kind, desc) for s, d, kind, desc in PLANTED}

    n_days = (SRC_END - SRC_START).days + 1
    for d in (SRC_START + timedelta(days=i + OFFSET.days) for i in range(n_days)):
        stage = stage_of(d)
        tag = d.isoformat()

        # bookings (CSV, CRM/ERP export)
        day_bk = bk[bk.bdate == d].sort_values("created_at")
        rows = booking_rows(day_bk)
        kind = planted.get(("bookings", d))
        if kind and kind[0] == "volume_drop":
            rows = rows[: max(1, len(rows) // 4)]
        if kind and kind[0] == "duplicate_burst":
            rows = rows + rng.sample(rows, k=len(rows) // 4)
        if d == DAY2:
            invalid_kinds = ["negative_amount", "bad_status", "dates_reversed", "bad_date", "null_key", "bad_guests"]
            picks = rng.sample(range(len(rows)), k=24)
            for i, idx in enumerate(picks):
                r, k = rows[idx], invalid_kinds[i % len(invalid_kinds)]
                labels["invalid_records"].append({"booking_id": r["booking_id"], "kind": k})
                if k == "negative_amount":
                    r["total_amount"] = "-" + r["total_amount"]
                elif k == "bad_status":
                    r["status"] = "CONFIRMD"
                elif k == "dates_reversed":
                    r["check_in"], r["check_out"] = r["check_out"], r["check_in"]
                elif k == "bad_date":
                    r["check_in"] = "2026-13-45"
                elif k == "null_key":
                    r["booking_id"] = ""
                elif k == "bad_guests":
                    r["guests_count"] = "two"
            labels["day2_faults"].append({"source_id": "bookings", "file": f"bookings_{tag}.csv",
                                          "fault": "invalid_values", "records": len(picks)})
        bk_file = OUT / stage / "bookings" / f"bookings_{tag}.csv"
        write_csv(bk_file, rows, BOOKING_COLS)
        if kind:
            labels["planted_history_anomalies"].append({"source_id": "bookings", "business_date": tag,
                                                        "file": bk_file.name, "anomaly_type": kind[0], "description": kind[1]})

        # booking_updates (NDJSON partner event feed)
        day_up = up[up.bdate == d].sort_values("updated_at")
        events = update_events(day_up)
        kind = planted.get(("booking_updates", d))
        if kind and kind[0] == "null_status_burst":
            for e in rng.sample(events, k=int(len(events) * 0.30)):
                e["status"] = None
        if kind and kind[0] == "late_event_burst":
            for e in rng.sample(events, k=int(len(events) * 0.35)):
                e["updated_at"] = (pd.Timestamp(e["updated_at"]) - pd.Timedelta(days=4)).strftime(TS)
        if d == DAY2:
            channels = ["direct", "expedia", "booking_com", "partner_api"]
            reasons = ["guest_request", "payment_failed", "duplicate_booking", "property_unavailable"]
            next_id = int(up.booking_update_id.max()) + 1
            history_up = up[up.bdate < DAY2]
            # out-of-order: stale 'pending' events older than the state already in Silver
            stale_ids = rng.sample(sorted(history_up.booking_id.unique().tolist()), k=12)
            first_seen = history_up.groupby("booking_id").updated_at.min()
            for bid in stale_ids:
                base = bk[bk.booking_id == bid].iloc[0]
                ev = update_events(bk[bk.booking_id == bid].assign(booking_update_id=next_id))[0]
                ev.update(status="pending", updated_at=(first_seen[bid] - pd.Timedelta(hours=3)).strftime(TS),
                          total_amount=round(float(base.total_amount), 2))
                events.append(ev)
                next_id += 1
            # late but genuinely new: cancellations for bookings made on 12-14, sent 3 days late
            cutoff = pd.Timestamp("2026-12-15T09:30:00")
            latest = up.groupby("booking_id").updated_at.max()
            cands = bk[(bk.bdate == date(2026, 12, 14))]
            cands = [b for b in cands.booking_id.tolist() if latest.get(b, pd.Timestamp("2000-01-01")) < cutoff]
            for i, bid in enumerate(rng.sample(cands, k=min(8, len(cands)))):
                ev = update_events(bk[bk.booking_id == bid].assign(booking_update_id=next_id))[0]
                ev.update(status="cancelled", updated_at=(cutoff + pd.Timedelta(minutes=7 * i)).strftime(TS))
                events.append(ev)
                next_id += 1
            for e in events:
                e["channel"] = rng.choice(channels)
                e["cancellation_reason"] = rng.choice(reasons) if e["status"] == "cancelled" else None
            labels["day2_faults"] += [
                {"source_id": "booking_updates", "file": f"booking_updates_{tag}.json", "fault": "schema_drift",
                 "new_columns": ["channel", "cancellation_reason"]},
                {"source_id": "booking_updates", "file": f"booking_updates_{tag}.json", "fault": "late_out_of_order",
                 "stale_events": len(stale_ids), "late_new_events": min(8, len(cands))},
            ]
        up_file = OUT / stage / "booking_updates" / f"booking_updates_{tag}.json"
        write_ndjson(up_file, events)
        if kind:
            labels["planted_history_anomalies"].append({"source_id": "booking_updates", "business_date": tag,
                                                        "file": up_file.name, "anomaly_type": kind[0], "description": kind[1]})

        # payments (Parquet gateway settlement)
        day_pm = pm[pm.bdate == d][["payment_id", "booking_id", "amount", "payment_method", "status", "payment_date"]]
        kind = planted.get(("payments", d))
        if kind and kind[0] == "amount_unit_error":
            day_pm = day_pm.assign(amount=day_pm.amount.astype(float) * 100)
        pm_stage = "day2_late" if d == DAY2 else stage
        pm_file = OUT / pm_stage / "payments" / f"payments_{tag}.parquet"
        write_parquet(pm_file, day_pm)
        if kind:
            labels["planted_history_anomalies"].append({"source_id": "payments", "business_date": tag,
                                                        "file": pm_file.name, "anomaly_type": kind[0], "description": kind[1]})

        # property reference extract (CSV, MDM) for properties booked that day
        pids = sorted(set(day_bk.property_id.tolist()))
        ref_rows = [{"property_id": str(p), "destination_id": _s(props.at[p, "destination_id"]),
                     "destination": _s(props.at[p, "destination"]), "country": _s(props.at[p, "country"]),
                     "property_type": _s(props.at[p, "property_type"]), "base_price": f"{float(props.at[p, 'base_price']):.2f}"}
                    for p in pids if p in props.index]
        ref_stage = "day2_late" if d == DAY2 else stage
        write_csv(OUT / ref_stage / "property_ref" / f"property_ref_{tag}.csv", ref_rows, REF_COLS)

    # duplicate batch: the CRM re-sends yesterday's extract under a new name on the bad day
    shutil.copy(OUT / "day1" / "bookings" / f"bookings_{DAY1.isoformat()}.csv",
                OUT / "day2" / "bookings" / f"bookings_{DAY1.isoformat()}_resend.csv")
    # late v2 micro-batch from the partner feed (lands with the recovery stage, after the schema change is approved)
    rng2 = random.Random(seed + 1)
    next_id = int(up.booking_update_id.max()) + 1000
    late_part = []
    for i, bid in enumerate(rng2.sample(sorted(bk[bk.bdate == DAY2].booking_id.tolist()), k=20)):
        ev = update_events(bk[bk.booking_id == bid].assign(booking_update_id=next_id + i))[0]
        status = rng2.choice(["confirmed", "confirmed", "cancelled"])
        ev.update(status=status, updated_at=(pd.Timestamp(f"{DAY2}T23:00:00") + pd.Timedelta(minutes=2 * i)).strftime(TS),
                  channel=rng2.choice(["direct", "expedia", "booking_com", "partner_api"]),
                  cancellation_reason=rng2.choice(["guest_request", "payment_failed"]) if status == "cancelled" else None)
        late_part.append(ev)
    write_ndjson(OUT / "day2_late" / "booking_updates" / f"booking_updates_{DAY2.isoformat()}_part2.json", late_part)
    labels["day2_faults"] += [
        {"source_id": "bookings", "file": f"bookings_{DAY1.isoformat()}_resend.csv", "fault": "duplicate_batch"},
        {"source_id": "property_ref", "file": f"property_ref_{DAY2.isoformat()}.csv", "fault": "missing_dependency",
         "note": "withheld until stage day2_late"},
        {"source_id": "payments", "file": f"payments_{DAY2.isoformat()}.parquet", "fault": "delayed_file",
         "note": "withheld until stage day2_late"},
        {"source_id": "booking_updates", "fault": "transient_503", "note": "runtime flag --inject-transient"},
        {"source_id": "booking_updates", "file": f"booking_updates_{DAY2.isoformat()}_part2.json",
         "fault": "late_v2_micro_batch", "note": "stage day2_late; carries channel/cancellation_reason"},
    ]
    (OUT / "labels.json").write_text(json.dumps(labels, indent=2), encoding="utf-8")
    return labels


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--profile", default="hackathon")
    ap.add_argument("--warehouse-id", default="0da58d1493a4ab98")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    frames = pull(args.profile, args.warehouse_id)
    redate(frames)
    labels = generate(frames, args.seed)
    for stage in ("history", "day1", "day2", "day2_late"):
        files = sorted((OUT / stage).rglob("*.*"))
        print(f"{stage:10s} {len(files):3d} files")
    print(f"planted anomalies: {len(labels['planted_history_anomalies'])}, day2 faults: {len(labels['day2_faults'])}, "
          f"invalid records: {len(labels['invalid_records'])}")


if __name__ == "__main__":
    main()
