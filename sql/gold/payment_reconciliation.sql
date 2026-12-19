-- Gold: finance reconciliation of booking value vs settled payments, one row per booking.
-- Small table, rebuilt in full each run (deterministic, idempotent).
CREATE OR REPLACE TABLE {catalog}.gold.payment_reconciliation
COMMENT 'Booking value vs settled payments per booking (MATCHED / UNDERPAID / OVERPAID / NO_PAYMENT / CANCELLED)'
AS
SELECT
  b.booking_id,
  to_date(b.created_at)                                          AS booking_date,
  coalesce(u.status, b.status)                                   AS booking_status,
  CAST(b.total_amount AS DECIMAL(18,2))                          AS booking_value,
  CAST(coalesce(p.paid, 0) AS DECIMAL(18,2))                     AS paid_amount,
  CAST(coalesce(p.refunded, 0) AS DECIMAL(18,2))                 AS refunded_amount,
  CAST(coalesce(p.paid, 0) - b.total_amount AS DECIMAL(18,2))    AS gap,
  CASE
    WHEN coalesce(u.status, b.status) = 'cancelled' THEN 'CANCELLED'
    WHEN p.booking_id IS NULL OR coalesce(p.paid, 0) = 0 THEN 'NO_PAYMENT'
    WHEN abs(coalesce(p.paid, 0) - b.total_amount) < 0.01 THEN 'MATCHED'
    WHEN coalesce(p.paid, 0) < b.total_amount THEN 'UNDERPAID'
    ELSE 'OVERPAID'
  END                                                            AS recon_status,
  b._source_file                                                 AS booking_source_file,
  '{run_id}'                                                     AS run_id,
  current_timestamp()                                            AS published_at
FROM {catalog}.silver.bookings b
LEFT JOIN {catalog}.silver.booking_updates u ON u.booking_id = b.booking_id
LEFT JOIN (
  SELECT booking_id,
         sum(CASE WHEN status = 'completed' THEN amount ELSE 0 END)     AS paid,
         sum(CASE WHEN status = 'refunded' THEN abs(amount) ELSE 0 END) AS refunded
  FROM {catalog}.silver.payments GROUP BY booking_id
) p ON p.booking_id = b.booking_id
