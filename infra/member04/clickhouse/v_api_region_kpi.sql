CREATE VIEW cdr_dev.v_api_region_kpi
(
    `region_id` Nullable(String),
    `start_window` DateTime('UTC'),
    `end_window` DateTime('UTC'),
    `cell_count` UInt64,
    `attempts` UInt64,
    `completed` UInt64,
    `dropped` UInt64,
    `failed` UInt64,
    `drop_numerator` UInt64,
    `drop_denominator` UInt64,
    `fail_numerator` UInt64,
    `fail_denominator` UInt64,
    `drop_rate` Nullable(Float64),
    `fail_rate` Nullable(Float64)
)
DEFINER = cdr_api_definer SQL SECURITY DEFINER
AS SELECT *
FROM cdr_dev.v_region_kpi;
