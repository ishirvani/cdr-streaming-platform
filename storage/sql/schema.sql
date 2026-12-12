
CREATE DATABASE IF NOT EXISTS __DB__;

CREATE TABLE IF NOT EXISTS __DB__.cell_kpi
(
    cell_id String,
    region_id Nullable(String),

    start_window DateTime('UTC'),
    end_window DateTime('UTC'),

    attempts UInt64,
    completed UInt64,
    dropped UInt64,
    failed UInt64,

    drop_numerator UInt64 MATERIALIZED dropped,
    drop_denominator UInt64 MATERIALIZED
        (completed + dropped),

    fail_numerator UInt64 MATERIALIZED failed,
    fail_denominator UInt64 MATERIALIZED attempts,

    is_final Bool,
    snapshot_version UInt64,

    batch_id Nullable(Int64),
    updated_at Nullable(DateTime64(3, 'UTC')),

    CONSTRAINT valid_cell CHECK notEmpty(cell_id),

    CONSTRAINT valid_counts CHECK
        attempts = completed + dropped + failed,

    CONSTRAINT valid_window CHECK
        end_window = start_window + INTERVAL 1 MINUTE,

    CONSTRAINT minute_boundary CHECK
        start_window = toStartOfMinute(start_window),

    CONSTRAINT valid_version CHECK
        snapshot_version > 0
)
ENGINE = ReplacingMergeTree(snapshot_version)
PARTITION BY toYYYYMM(start_window)
ORDER BY (cell_id, start_window);


CREATE VIEW IF NOT EXISTS __DB__.v_cell_kpi_latest AS
SELECT
    cell_id,
    region_id,
    start_window,
    end_window,
    attempts,
    completed,
    dropped,
    failed,
    drop_numerator,
    drop_denominator,
    fail_numerator,
    fail_denominator,
    100.0 * drop_numerator /
        nullIf(drop_denominator, 0) AS drop_rate,
    100.0 * fail_numerator /
        nullIf(fail_denominator, 0) AS fail_rate,
    is_final,
    snapshot_version,
    batch_id,
    updated_at
FROM __DB__.cell_kpi FINAL;


CREATE VIEW IF NOT EXISTS __DB__.v_region_kpi AS
SELECT
    *,
    100.0 * drop_numerator /
        nullIf(drop_denominator, 0) AS drop_rate,
    100.0 * fail_numerator /
        nullIf(fail_denominator, 0) AS fail_rate
FROM
(
    SELECT
        region_id,
        start_window,
        end_window,
        count() AS cell_count,
        sum(attempts) AS attempts,
        sum(completed) AS completed,
        sum(dropped) AS dropped,
        sum(failed) AS failed,
        sum(drop_numerator) AS drop_numerator,
        sum(drop_denominator) AS drop_denominator,
        sum(fail_numerator) AS fail_numerator,
        sum(fail_denominator) AS fail_denominator
    FROM __DB__.v_cell_kpi_latest
    WHERE is_final = true
    GROUP BY
        region_id,
        start_window,
        end_window
);


CREATE VIEW IF NOT EXISTS __DB__.v_alerts AS
SELECT
    lower(hex(SHA256(concat(
        cell_id,
        '|',
        formatDateTime(
            start_window,
            '%Y-%m-%d %H:%i:%s',
            'UTC'
        ),
        '|HIGH_DROP_RATE_2_CONSECUTIVE_MIN'
    )))) AS alert_id,

    cell_id,
    region_id,
    start_window,
    end_window,
    attempts,
    completed,
    dropped,
    failed,
    drop_rate,
    fail_rate,

    'HIGH_DROP_RATE_2_CONSECUTIVE_MIN' AS alert_type,

    previous_window AS first_triggered_at,
    start_window AS last_window_start,
    is_final,
    batch_id,
    updated_at
FROM
(
    SELECT
        *,
        lagInFrame(start_window, 1)
            OVER w AS previous_window,
        row_number() OVER w AS row_num
    FROM __DB__.v_cell_kpi_latest
    WHERE is_final = true
      AND drop_rate > 20
      AND completed >= 15
    WINDOW w AS
    (
        PARTITION BY cell_id
        ORDER BY start_window
        ROWS BETWEEN UNBOUNDED PRECEDING
            AND CURRENT ROW
    )
)
WHERE row_num > 1
  AND dateDiff(
      'second',
      previous_window,
      start_window
  ) = 60;
