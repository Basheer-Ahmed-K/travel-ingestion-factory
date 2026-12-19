SELECT 'pipeline_runs' t, count(*) n FROM basheer_k.ops.pipeline_runs
UNION ALL SELECT 'step_runs', count(*) FROM basheer_k.ops.step_runs
UNION ALL SELECT 'batch_metrics', count(*) FROM basheer_k.ops.batch_metrics
UNION ALL SELECT 'dq_results', count(*) FROM basheer_k.ops.dq_results
UNION ALL SELECT 'anomaly_scores', count(*) FROM basheer_k.ops.anomaly_scores
UNION ALL SELECT 'incidents', count(*) FROM basheer_k.ops.incidents
UNION ALL SELECT 'action_audit', count(*) FROM basheer_k.ops.action_audit
UNION ALL SELECT 'record_ledger', count(*) FROM basheer_k.ops.record_ledger
UNION ALL SELECT 'gold_publish_state', count(*) FROM basheer_k.ops.gold_publish_state
UNION ALL SELECT 'quarantine', count(*) FROM basheer_k.silver.quarantine
UNION ALL SELECT 'destination_daily_revenue', count(*) FROM basheer_k.gold.destination_daily_revenue
;;
SHOW TABLES IN basheer_k.gold
;;
SELECT step_id, layer, status, coalesce(error_class,'-') ec, attempt, count(*) n, round(avg(duration_s),1) avg_s FROM basheer_k.ops.step_runs GROUP BY ALL ORDER BY 1,2,3
;;
SELECT source_id, count(*) files, min(business_date) d0, max(business_date) d1, sum(rows_total) total, sum(inserted) ins, sum(updated) upd, sum(unchanged) unch, sum(superseded) sup, sum(duplicate_in_batch) dib, sum(duplicate_replay) dr, sum(quarantined) q, sum(late_rows) late, sum(warn_rows) warn, round(sum(quarantined_amount),2) qamt, round(sum(duplicate_amount),2) damt, sum(CASE WHEN conservation_ok THEN 0 ELSE 1 END) cons_bad, sum(drift_values) drift FROM basheer_k.ops.batch_metrics GROUP BY 1 ORDER BY 1
;;
SELECT dimension, status, count(*) n, count(DISTINCT rule_id) rules, round(avg(fail_rate),5) avg_fr, round(max(fail_rate),4) max_fr, sum(failed_count) failed FROM basheer_k.ops.dq_results GROUP BY 1,2 ORDER BY 1,2
;;
SELECT source_id, rule_id, dimension, status, on_fail, business_date, source_file, failed_count, total_count, fail_rate, tolerance, details FROM basheer_k.ops.dq_results WHERE dimension IN ('freshness','reconciliation') ORDER BY dimension, source_id, business_date DESC LIMIT 30
;;
SELECT source_id, rule_id, dimension, status, count(*) n, sum(failed_count) failed, round(max(fail_rate),4) max_fr FROM basheer_k.ops.dq_results WHERE status IN ('FAIL','WARN','WITHIN_TOLERANCE') GROUP BY ALL ORDER BY failed DESC LIMIT 40
;;
SELECT source_id, count(*) n, min(business_date) d0, max(business_date) d1, round(min(anomaly_score),1) mn, round(max(anomaly_score),1) mx, round(avg(anomaly_score),1) av, sum(CASE WHEN is_anomaly THEN 1 ELSE 0 END) flagged, max(history_n) hist, max(method) method FROM basheer_k.ops.anomaly_scores GROUP BY 1 ORDER BY 1
;;
SELECT source_id, e AS rule_id, count(*) n FROM basheer_k.silver.quarantine LATERAL VIEW explode(dq_errors) x AS e GROUP BY 1,2 ORDER BY 3 DESC
;;
SELECT count(*) n, count(DISTINCT destination) dests, count(DISTINCT country) countries, min(booking_date) d0, max(booking_date) d1, sum(gross_booking_value) gbv, sum(net_booking_value) nbv, sum(bookings) b, sum(unmapped_bookings) unm FROM basheer_k.gold.destination_daily_revenue
;;
SELECT model_id, status, count(*) n, min(business_date) d0, max(business_date) d1 FROM basheer_k.ops.gold_publish_state GROUP BY 1,2
;;
SELECT source_id, disposition, count(*) n, sum(CASE WHEN is_late THEN 1 ELSE 0 END) late FROM basheer_k.ops.record_ledger GROUP BY 1,2 ORDER BY 1,2
