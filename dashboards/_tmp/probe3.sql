SELECT 'pipeline_runs' t, count(*) n FROM basheer_k.ops.pipeline_runs
UNION ALL SELECT 'step_runs', count(*) FROM basheer_k.ops.step_runs
UNION ALL SELECT 'batch_metrics', count(*) FROM basheer_k.ops.batch_metrics
UNION ALL SELECT 'dq_results', count(*) FROM basheer_k.ops.dq_results
UNION ALL SELECT 'anomaly_scores', count(*) FROM basheer_k.ops.anomaly_scores
UNION ALL SELECT 'incidents', count(*) FROM basheer_k.ops.incidents
UNION ALL SELECT 'gold_publish_state', count(*) FROM basheer_k.ops.gold_publish_state
UNION ALL SELECT 'quarantine', count(*) FROM basheer_k.silver.quarantine
UNION ALL SELECT 'destination_daily_revenue', count(*) FROM basheer_k.gold.destination_daily_revenue
UNION ALL SELECT 'payment_reconciliation', count(*) FROM basheer_k.gold.payment_reconciliation
;;
SELECT run_id, run_mode, status, started_at, ended_at FROM basheer_k.ops.pipeline_runs ORDER BY started_at DESC
