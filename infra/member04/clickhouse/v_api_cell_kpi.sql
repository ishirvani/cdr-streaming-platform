CREATE VIEW cdr_dev.v_api_cell_kpi
(
    `cell_id` String,
    `region_id` Nullable(String),
    `start_window` DateTime('UTC'),
    `end_window` DateTime('UTC'),
    `attempts` UInt64,
    `completed` UInt64,
    `dropped` UInt64,
    `failed` UInt64,
    `drop_numerator` UInt64,
    `drop_denominator` UInt64,
    `fail_numerator` UInt64,
    `fail_denominator` UInt64,
    `drop_rate` Nullable(Float64),
    `fail_rate` Nullable(Float64),
    `is_final` Bool,
    `snapshot_version` UInt64,
    `batch_id` Nullable(Int64),
    `updated_at` Nullable(DateTime64(3, 'UTC'))
)
DEFINER = cdr_api_definer SQL SECURITY DEFINER
AS SELECT *
FROM cdr_dev.v_cell_kpi_latest
WHERE is_final = true;
