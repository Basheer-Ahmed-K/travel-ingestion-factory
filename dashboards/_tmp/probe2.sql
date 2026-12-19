SELECT step_id, layer, source_id, isnull(source_id) src_null, count(*) n FROM basheer_k.ops.step_runs GROUP BY ALL ORDER BY 1
;;
SELECT source_id, rule_id, status, count(*) n, min(total_count) mn_tot, max(details) sample_details FROM basheer_k.ops.dq_results WHERE dimension = 'reconciliation' GROUP BY ALL ORDER BY 1, 2
;;
SELECT source_id, rule_id, status, business_date, source_file, details, checked_at FROM basheer_k.ops.dq_results WHERE dimension = 'freshness'
;;
SELECT source_id, business_date, anomaly_score, max_abs_z, iforest_score, iforest_flag, is_anomaly, history_n, top_features FROM basheer_k.ops.anomaly_scores WHERE is_anomaly OR max_abs_z >= 3.5 ORDER BY anomaly_score DESC
;;
SELECT recon_status, booking_status, count(*) n, round(sum(booking_value),2) bv, round(sum(paid_amount),2) paid, round(sum(gap),2) gap, count(DISTINCT run_id) runs FROM basheer_k.gold.payment_reconciliation GROUP BY ALL ORDER BY 1, 2
;;
SELECT count(*) n, count(DISTINCT booking_id) ids, min(booking_date) d0, max(booking_date) d1, max(published_at) pub FROM basheer_k.gold.payment_reconciliation
;;
SELECT * FROM basheer_k.ops.gold_publish_state ORDER BY business_date DESC LIMIT 3
;;
SELECT run_id, count(*) n, count(DISTINCT booking_date) dates, max(published_at) pub FROM basheer_k.gold.destination_daily_revenue GROUP BY 1
;;
SELECT features FROM basheer_k.ops.anomaly_scores LIMIT 1
;;
SELECT business_date, round(sum(gross_booking_value),0) gbv, round(sum(net_booking_value),0) nbv, sum(bookings) b FROM basheer_k.gold.destination_daily_revenue GROUP BY 1 ORDER BY 1
