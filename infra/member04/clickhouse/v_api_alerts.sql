CREATE VIEW cdr_dev.v_api_alerts
(
    `alert_id` String,
    `cell_id` String,
    `region_id` Nullable(String),
    `start_window` DateTime('UTC'),
    `end_window` DateTime('UTC'),
    `attempts` UInt64,
    `completed` UInt64,
    `dropped` UInt64,
    `failed` UInt64,
    `drop_rate` Nullable(Float64),
    `fail_rate` Nullable(Float64),
    `alert_type` String,
    `first_triggered_at` DateTime('UTC'),
    `last_window_start` DateTime('UTC'),
    `is_final` Bool,
    `batch_id` Nullable(Int64),
    `updated_at` Nullable(DateTime64(3, 'UTC'))
)
DEFINER = cdr_api_definer SQL SECURITY DEFINER
AS SELECT *
FROM cdr_dev.v_alerts
WHERE is_final = true;
