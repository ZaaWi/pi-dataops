-- Included by 001_dataops_role.sql inside its transaction.
-- All views use owner permissions and expose an explicit column allowlist.
CREATE OR REPLACE VIEW pi_mix.v_ops_cudy_wan_hourly
WITH (security_barrier = true, security_invoker = false) AS
SELECT to_timestamp(hour_ts) AT TIME ZONE 'UTC' AS bucket_at,
       rx_bytes, tx_bytes, total_bytes, sample_count, reset_count,
       firmware_total_delta_bytes
FROM pi_mix.cudy_wan_usage_hourly
WHERE sample_count > 0;

CREATE OR REPLACE VIEW pi_mix.v_ops_cudy_radio_metrics
WITH (security_barrier = true, security_invoker = false) AS
SELECT ts AS bucket_at, substring(metric FROM 6) AS metric, last AS value
FROM pi_mix.pi_sensor_data
WHERE sensor = 'cudy' AND interval = '15m' AND count > 0
  AND metric IN (
    'cudy_rsrp', 'cudy_rsrq', 'cudy_sinr', 'cudy_rssi',
    'cudy_band', 'cudy_ca_count', 'cudy_scc_count', 'cudy_ul_bandwidth', 'cudy_dl_bandwidth',
    'cudy_wn001_rx_bytes', 'cudy_wn001_tx_bytes', 'cudy_wn001_rx_pkts', 'cudy_wn001_tx_pkts',
    'cudy_1_rx_bytes', 'cudy_1_tx_bytes', 'cudy_1_rx_pkts', 'cudy_1_tx_pkts',
    'cudy_wlan24_rx_bytes', 'cudy_wlan24_tx_bytes', 'cudy_wlan24_rx_pkts', 'cudy_wlan24_tx_pkts',
    'cudy_wlan5_rx_bytes', 'cudy_wlan5_tx_bytes', 'cudy_wlan5_rx_pkts', 'cudy_wlan5_tx_pkts',
    'cudy_lan_rx_bytes', 'cudy_lan_tx_bytes', 'cudy_lan_rx_pkts', 'cudy_lan_tx_pkts',
    'cudy_cellular_rx_bytes', 'cudy_cellular_tx_bytes', 'cudy_cellular_rx_pkts', 'cudy_cellular_tx_pkts'
  );

CREATE OR REPLACE VIEW home_keep.v_ops_cassetto_sync_runs
WITH (security_barrier = true, security_invoker = false) AS
SELECT started_at,
       CASE WHEN status IN ('running', 'ok', 'error', 'paused') THEN status ELSE 'unknown' END AS status,
       extract(epoch FROM finished_at - started_at) AS duration_seconds,
       CASE WHEN status = 'ok' THEN items_synced END AS items_synced,
       CASE WHEN status = 'ok' THEN bytes_synced END AS bytes_synced
FROM home_keep.cassetto_sync_runs;

CREATE OR REPLACE VIEW appdb.v_ops_backup_runs
WITH (security_barrier = true, security_invoker = false) AS
SELECT started_at,
       CASE WHEN status IN ('running', 'succeeded', 'partial', 'deferred_window', 'paused_delta', 'failed', 'cancelled')
            THEN status ELSE 'unknown' END AS status,
       extract(epoch FROM finished_at - started_at) AS duration_seconds,
       CASE WHEN status IN ('succeeded', 'partial') AND mode <> 'verify_only' THEN raw_bytes END AS raw_bytes,
       CASE WHEN status IN ('succeeded', 'partial') AND mode <> 'verify_only' THEN added_bytes END AS added_bytes,
       CASE WHEN verify_level <> 'none' AND finished_at IS NOT NULL THEN verified END AS verified
FROM appdb.backup_runs;

CREATE OR REPLACE VIEW appdb.v_ops_audit_activity
WITH (security_barrier = true, security_invoker = false) AS
SELECT date_trunc('hour', ts, 'UTC') AS bucket_at, count(*) AS change_count
FROM appdb.audit_log
GROUP BY 1;

CREATE OR REPLACE VIEW ai_control.v_ops_task_runs
WITH (security_barrier = true, security_invoker = false) AS
SELECT id AS run_id, created_at,
       CASE WHEN status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted')
            THEN status ELSE 'unknown' END AS status,
       extract(epoch FROM finished_at - started_at) AS duration_seconds
FROM ai_control.ai_task_runs;

CREATE OR REPLACE VIEW litellm.v_ops_daily_spend
WITH (security_barrier = true, security_invoker = false) AS
WITH daily AS (
  SELECT date::date AS spend_day, 'tag'::text AS spend_family, spend, api_requests,
         updated_at AT TIME ZONE 'UTC' AS updated_at
  FROM litellm."LiteLLM_DailyTagSpend"
  UNION ALL
  SELECT date::date, 'team', spend, api_requests, updated_at AT TIME ZONE 'UTC'
  FROM litellm."LiteLLM_DailyTeamSpend"
  UNION ALL
  SELECT date::date, 'user', spend, api_requests, updated_at AT TIME ZONE 'UTC'
  FROM litellm."LiteLLM_DailyUserSpend"
  UNION ALL
  SELECT date::date, 'gateway', spend, api_requests, updated_at AT TIME ZONE 'UTC'
  FROM litellm."LiteLLM_DailyGatewaySpend"
)
SELECT spend_day::timestamp AT TIME ZONE 'UTC' AS spend_day_at,
       spend_family, sum(spend) AS spend, sum(api_requests) AS request_count,
       max(updated_at) AS last_updated_at
FROM daily
GROUP BY spend_day, spend_family;
