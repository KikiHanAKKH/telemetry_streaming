-- One-time setup: the serving tables for driving events. Postgres runs this file automatically,
-- but ONLY the first time it starts with an empty volume. To change the tables later, run the change
-- by hand (or delete the postgres-data volume, which deletes every row).

-- One row per window in which a car slowed down at more than 3.5 m/s² (about 0.36 g).
-- Written by src/spark_jobs/detect_events.py, which upserts on the primary key: a batch that reruns
-- after a crash writes the same rows again and overwrites them, so nothing is duplicated.
CREATE TABLE IF NOT EXISTS hard_brake_windows (
    vehicle_id       TEXT             NOT NULL,
    window_start     TIMESTAMPTZ      NOT NULL,
    window_end       TIMESTAMPTZ      NOT NULL,
    speed_start_mps  DOUBLE PRECISION NOT NULL,  -- speed at the window's earliest row
    speed_end_mps    DOUBLE PRECISION NOT NULL,  -- speed at its latest row
    drop_mps         DOUBLE PRECISION NOT NULL,  -- speed_start_mps - speed_end_mps
    span_s           DOUBLE PRECISION NOT NULL,  -- seconds between the first and last row (about 1.0)
    decel_mps2       DOUBLE PRECISION NOT NULL,  -- drop_mps / span_s: how fast the car slowed, m/s²
    pedal_seen       BOOLEAN,                    -- pedal pressed at least once; null = no pedal data
    row_count        INTEGER          NOT NULL,  -- rows in the window (11 when none are missing)
    detected_at      TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (vehicle_id, window_start)
);

-- One row per braking episode: windows of the same car that follow each other with no gap are one
-- brake ("gaps and islands"). A view, so it is computed when read and is never out of date.
-- The 100 ms gap is the window slide in detect_events.py: change both together.
CREATE OR REPLACE VIEW hard_brake_episodes AS
WITH with_previous AS (
    SELECT *,
           LAG(window_start) OVER (PARTITION BY vehicle_id ORDER BY window_start) AS previous_start
    FROM hard_brake_windows
),
marked AS (
    -- 1 = this window starts a new episode (the first window, or a gap since the last one)
    SELECT *,
           CASE WHEN previous_start IS NULL
                  OR window_start - previous_start > INTERVAL '100 milliseconds'
                THEN 1 ELSE 0 END AS starts_episode
    FROM with_previous
),
numbered AS (
    -- running total of starts = the episode number within each car: 1,1,1,2,2,...
    SELECT *,
           SUM(starts_episode) OVER (PARTITION BY vehicle_id ORDER BY window_start) AS episode_no
    FROM marked
)
SELECT vehicle_id || '-' || to_char(MIN(window_start) AT TIME ZONE 'UTC', 'YYYYMMDD"T"HH24MISS.MS') AS episode_id,
       vehicle_id,
       MIN(window_start)            AS start_time,
       MAX(window_end)              AS end_time,
       MAX(drop_mps)                AS peak_drop_mps,
       MAX(decel_mps2)              AS peak_decel_mps2,
       ROUND((MAX(decel_mps2) / 9.81)::numeric, 2) AS peak_g,   -- 1 g = 9.81 m/s²
       COUNT(*)                     AS windows,
       -- true = pedal pressed at some point; false = never; null = no pedal data at all.
       -- Dashboards count only true; the unknown (null) count should stay at 0.
       BOOL_OR(pedal_seen)          AS pedal_confirmed
FROM numbered
GROUP BY vehicle_id, episode_no;
