"""Record tracer: follow one booking from its landing file through Bronze, Silver/quarantine and into Gold."""
from __future__ import annotations

from typing import Any


def trace_booking(cfg, ex, booking_id: str | int) -> dict[str, list[dict[str, Any]]]:
    k = {"k": str(booking_id)}
    t = cfg.t
    return {
        "1_ledger_dispositions": ex.execute(
            f"SELECT source_id, regexp_extract(source_file, '[^/]+$', 0) AS file, business_date, disposition, dq_errors, "
            f"dq_warnings, is_late, batch_id, run_id, processed_at FROM {t('ops', 'record_ledger')} "
            "WHERE source_id IN ('bookings', 'booking_updates') AND record_key = :k ORDER BY processed_at, source_id", k),
        "2_bronze_raw_bookings": ex.execute(
            f"SELECT * FROM {t('bronze', 'bookings')} WHERE booking_id = :k ORDER BY _ingest_ts", k),
        "3_quarantine": ex.execute(
            f"SELECT source_id, regexp_extract(source_file, '[^/]+$', 0) AS file, dq_errors, status, resolution, "
            f"raw_payload FROM {t('silver', 'quarantine')} WHERE source_id IN ('bookings', 'booking_updates') "
            "AND record_key = :k", k),
        "4_silver_booking": ex.execute(
            f"SELECT * FROM {t('silver', 'bookings')} WHERE booking_id = CAST(:k AS BIGINT)", k),
        "5_silver_latest_status": ex.execute(
            f"SELECT booking_id, status, updated_at, _is_late, regexp_extract(_source_file, '[^/]+$', 0) AS file "
            f"FROM {t('silver', 'booking_updates')} WHERE booking_id = CAST(:k AS BIGINT)", k),
        "6_payments": ex.execute(
            f"SELECT payment_id, amount, status, payment_method, payment_date, "
            f"regexp_extract(_source_file, '[^/]+$', 0) AS file FROM {t('silver', 'payments')} "
            "WHERE booking_id = CAST(:k AS BIGINT) ORDER BY payment_date", k),
        "7_gold_destination_day": ex.execute(
            f"""SELECT g.* FROM {t('gold', 'destination_daily_revenue')} g
JOIN {t('silver', 'bookings')} b ON g.booking_date = to_date(b.created_at)
LEFT JOIN {t('silver', 'property_ref')} r ON r.property_id = b.property_id
WHERE b.booking_id = CAST(:k AS BIGINT) AND g.destination = coalesce(r.destination, 'UNKNOWN')
  AND g.country = coalesce(r.country, 'UNKNOWN')""", k),
        "8_gold_payment_reconciliation": ex.execute(
            f"SELECT * FROM {t('gold', 'payment_reconciliation')} WHERE booking_id = CAST(:k AS BIGINT)", k),
    }
