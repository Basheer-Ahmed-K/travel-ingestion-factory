-- Gold: daily bookings, booking value, cancellations and cash collected per destination.
-- Rebuilt only for the business dates touched by the current run (REPLACE WHERE), so it is idempotent and
-- late-arriving records restate exactly the dates they belong to. Dates whose reference extract has not landed
-- are held back by the engine (dependency gate) and released automatically on a later run.
INSERT INTO {catalog}.gold.destination_daily_revenue
REPLACE WHERE booking_date IN ({date_list})
SELECT
  to_date(b.created_at)                                                                  AS booking_date,
  coalesce(r.destination, 'UNKNOWN')                                                     AS destination,
  coalesce(r.country, 'UNKNOWN')                                                         AS country,
  count(*)                                                                               AS bookings,
  CAST(sum(b.total_amount) AS DECIMAL(18,2))                                             AS gross_booking_value,
  sum(CASE WHEN coalesce(u.status, b.status) = 'cancelled' THEN 1 ELSE 0 END)            AS cancelled_bookings,
  CAST(sum(CASE WHEN coalesce(u.status, b.status) <> 'cancelled' THEN b.total_amount ELSE 0 END) AS DECIMAL(18,2))
                                                                                         AS net_booking_value,
  CAST(sum(coalesce(p.paid_amount, 0)) AS DECIMAL(18,2))                                 AS paid_amount,
  CAST(sum(coalesce(p.refunded_amount, 0)) AS DECIMAL(18,2))                             AS refunded_amount,
  sum(CASE WHEN r.property_id IS NULL THEN 1 ELSE 0 END)                                 AS unmapped_bookings,
  '{run_id}'                                                                             AS run_id,
  current_timestamp()                                                                    AS published_at
FROM {catalog}.silver.bookings b
LEFT JOIN {catalog}.silver.booking_updates u ON u.booking_id = b.booking_id
LEFT JOIN {catalog}.silver.property_ref r ON r.property_id = b.property_id
LEFT JOIN (
  SELECT booking_id,
         sum(CASE WHEN status = 'completed' THEN amount ELSE 0 END)     AS paid_amount,
         sum(CASE WHEN status = 'refunded' THEN abs(amount) ELSE 0 END) AS refunded_amount
  FROM {catalog}.silver.payments GROUP BY booking_id
) p ON p.booking_id = b.booking_id
WHERE to_date(b.created_at) IN ({date_list})
GROUP BY 1, 2, 3
