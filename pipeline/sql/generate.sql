-- Generate all site statistics for ONE year from the warehouse.
-- Placeholders (pipeline/run.py): {wh} warehouse root, {year}, {out} output dir (unzipped),
-- {stops} stops.csv, {stops_extra} stops_recovered.csv
--
-- Port of data/data_generation.ipynb (v1, Spark) with the v2 changes documented in
-- docs/METHODOLOGY-V2-REBUILD.md. Every v2 deviation from v1 is tagged "-- v2:".

SET TimeZone = 'Europe/Rome';

-- ---------------------------------------------------------------- stations lookup
CREATE TEMP TABLE stops AS
SELECT name AS stop_name, station_id AS stop_id, name_short AS stop_name_short,
       lat::DOUBLE AS stop_lat, lon::DOUBLE AS stop_lon, id_region::INTEGER AS stop_id_region
FROM read_csv('{stops}', header = true, all_varchar = true)
WHERE lat IS NOT NULL AND lon IS NOT NULL
UNION ALL BY NAME
-- v2: stations missing from stops.csv (coordinates recovered), see pipeline/build_recovered_stops.py
SELECT stop_name, stop_id, stop_name_short, stop_lat::DOUBLE AS stop_lat, stop_lon::DOUBLE AS stop_lon,
       stop_id_region::INTEGER AS stop_id_region
FROM read_csv('{stops_extra}', header = true, all_varchar = true);

-- ---------------------------------------------------------------- base observations
CREATE TEMP TABLE trains AS
SELECT DISTINCT ON (date, train_uid) *
FROM read_parquet('{wh}/trains/year={year}/*.parquet');

-- v2: thresholds scale with the months covered (a partial year would otherwise lose most trains):
--     months = round(days / 365 * 12); station minimum = months (12 for a full year),
--     train minimum = 4 x months (48 for a full year).
SET VARIABLE months = (SELECT greatest(1, round(count(DISTINCT date) / 365.0 * 12))::INTEGER FROM trains);

CREATE TEMP TABLE obs AS
SELECT
    t.date,
    s.stop_sequence,
    -- class: Frecce carry their category in `sub` (FR/FA/FB), `c` is empty or EC (Milano-Paris)
    CASE WHEN t.train_sub IS NOT NULL THEN t.train_sub ELSE t.train_class_raw END AS train_class,
    t.train_number,
    t.train_departure_stop_name,
    t.train_arrival_stop_name,
    t.train_departure_epoch,
    s.stop_name,
    s.stop_arrival_epoch,
    s.stop_departure_epoch,
    -- v1 keeps the arrival delay only: the "N" -> departure-delay fallback is dead code in v1
    -- (the column was cast to double first), so origin stops carry no delay. Kept as-is.
    TRY_CAST(s.stop_arrival_delay AS DOUBLE) AS delay
FROM trains t
JOIN read_parquet('{wh}/train_stops/year={year}/*.parquet') s
  ON s.date = t.date AND s.train_ord = t.train_ord;

DELETE FROM obs WHERE train_class NOT IN ('IC', 'ICN', 'REG', '', 'EC', 'FA', 'FB', 'FR');

-- delays outside [-100, 300] are treated as anomalies (null delays are kept as observations)
CREATE TEMP TABLE obs_clip AS
SELECT * FROM obs WHERE delay IS NULL OR delay BETWEEN -100 AND 300;

-- ================================================================ 1. stations
CREATE TEMP TABLE st AS
SELECT o.*, x.stop_lat, x.stop_lon, x.stop_id_region,
       strftime(o.date, '%a') AS day_of_week,
       o.train_class || o.train_number AS train_id_short
FROM obs_clip o JOIN stops x USING (stop_name);

-- 1a. all trains
COPY (
    SELECT stop_name,
           avg(delay) AS avg_arrival_delay,
           median(delay) AS median_arrival_delay,
           count(DISTINCT train_id_short) AS count_trains,
           count(*) AS count_stops,
           count(delay) AS valid_arrival_delays,
           sum((delay >= 3)::INT)::DOUBLE AS count_3m_delay,
           sum((delay >= 5)::INT)::DOUBLE AS count_5m_delay,
           sum((delay >= 10)::INT)::DOUBLE AS count_10m_delay,
           first(stop_lat) AS stop_lat, first(stop_lon) AS stop_lon
    FROM st GROUP BY stop_name
    HAVING count(*) >= getvariable('months')
    ORDER BY stop_name
) TO '{out}/data_stop/data_stop.csv' (HEADER);

-- 1b. per day of week (one file per day, written by run.py from this table)
CREATE TEMP TABLE out_stop_dow AS
SELECT stop_name, day_of_week,
       avg(delay) AS avg_arrival_delay,
       median(delay) AS median_arrival_delay,
       count(DISTINCT train_id_short) AS count_trains,
       count(*) AS count_stops,
       count(delay) AS valid_arrival_delays,
       sum((delay >= 3)::INT)::DOUBLE AS count_3m_delay,
       sum((delay >= 5)::INT)::DOUBLE AS count_5m_delay,
       sum((delay >= 10)::INT)::DOUBLE AS count_10m_delay,
       first(stop_lat) AS stop_lat, first(stop_lon) AS stop_lon
FROM st GROUP BY stop_name, day_of_week
HAVING count(*) >= getvariable('months');

-- 1c. per train class (v1 header duplicates count_stops; kept for frontend compatibility)
CREATE TEMP TABLE out_stop_class AS
SELECT stop_name, train_class,
       avg(delay) AS avg_arrival_delay,
       median(delay) AS median_arrival_delay,
       count(DISTINCT train_id_short) AS count_trains,
       count(*) AS count_stops,
       count(*) AS count_stops_1,
       count(delay) AS valid_arrival_delays,
       count(DISTINCT date) AS count_dates,
       sum((delay >= 3)::INT)::DOUBLE AS count_3m_delay,
       sum((delay >= 5)::INT)::DOUBLE AS count_5m_delay,
       sum((delay >= 10)::INT)::DOUBLE AS count_10m_delay,
       first(stop_lat) AS stop_lat, first(stop_lon) AS stop_lon
FROM st GROUP BY stop_name, train_class
HAVING count(DISTINCT date) >= getvariable('months');

-- 1d. per day of week x class
CREATE TEMP TABLE out_stop_mix AS
SELECT stop_name, train_class, day_of_week,
       avg(delay) AS avg_arrival_delay,
       median(delay) AS median_arrival_delay,
       count(DISTINCT train_id_short) AS count_trains,
       count(*) AS count_stops,
       count(delay) AS valid_arrival_delays,
       sum((delay >= 3)::INT)::DOUBLE AS count_3m_delay,
       sum((delay >= 5)::INT)::DOUBLE AS count_5m_delay,
       sum((delay >= 10)::INT)::DOUBLE AS count_10m_delay,
       first(stop_lat) AS stop_lat, first(stop_lon) AS stop_lon,
       count(*) AS count_stops_1,
       count(DISTINCT date) AS count_dates
FROM st GROUP BY stop_name, train_class, day_of_week
HAVING count(DISTINCT date) >= getvariable('months');

-- ================================================================ 1e. regions
CREATE TEMP TABLE reg AS
SELECT *,
    CASE stop_id_region
        WHEN 1 THEN 'Lombardia' WHEN 2 THEN 'Liguria' WHEN 3 THEN 'Piemonte'
        WHEN 4 THEN 'Valle d''Aosta' WHEN 5 THEN 'Lazio' WHEN 6 THEN 'Umbria'
        WHEN 7 THEN 'Molise' WHEN 8 THEN 'Emilia-Romagna' WHEN 9 THEN 'Trentino-Alto Adige'
        WHEN 10 THEN 'Friuli-Venezia Giulia' WHEN 11 THEN 'Marche' WHEN 12 THEN 'Veneto'
        WHEN 13 THEN 'Toscana' WHEN 14 THEN 'Sicilia' WHEN 15 THEN 'Basilicata'
        WHEN 16 THEN 'Puglia' WHEN 17 THEN 'Calabria' WHEN 18 THEN 'Campania'
        WHEN 19 THEN 'Abruzzo' WHEN 20 THEN 'Sardegna'
        WHEN 21 THEN 'Trentino-Alto Adige' WHEN 22 THEN 'Trentino-Alto Adige'  -- Trento / Bolzano ids
        ELSE '' END AS stop_name_region
FROM st WHERE delay IS NOT NULL;

COPY (
    SELECT stop_name_region,
           avg(delay) AS avg_arrival_delay,
           median(delay) AS median_arrival_delay,
           count(DISTINCT train_id_short) AS count_trains,
           count(*) AS count_stops,
           count(DISTINCT stop_name) AS count_stations,
           count(stop_arrival_epoch) AS valid_arrival_delays,
           count(DISTINCT date) AS count_dates,
           min(stop_id_region)::DOUBLE AS stop_id_region
    FROM reg GROUP BY stop_name_region
    HAVING count(DISTINCT date) >= getvariable('months')
    ORDER BY stop_id_region
) TO '{out}/data_stop_region/data_stop_region.csv' (HEADER);

CREATE TEMP TABLE out_region_class AS
SELECT stop_name_region, train_class,
       avg(delay) AS avg_arrival_delay,
       median(delay) AS median_arrival_delay,
       count(DISTINCT train_id_short) AS count_trains,
       count(DISTINCT stop_name) AS count_stations,
       count(*) AS count_stops,
       count(stop_arrival_epoch) AS valid_arrival_delays,
       count(DISTINCT date) AS count_dates,
       min(stop_id_region)::DOUBLE AS stop_id_region
FROM reg GROUP BY stop_name_region, train_class
HAVING count(DISTINCT date) >= getvariable('months')
ORDER BY stop_id_region;

-- ================================================================ 2. trains
-- v2: the train branch gets the same [-100, 300] clip as the station branch (v1 had none:
--     a 4.8M-minute "delay" reached the index).
CREATE TEMP TABLE tr1 AS
SELECT o.train_class, o.train_number, o.train_departure_stop_name, o.train_arrival_stop_name,
       o.date, o.stop_name, x.stop_lat, x.stop_lon, o.delay,
       -- stop time: arrival time, or departure time at the origin (arrival epoch 0)
       strftime(to_timestamp(CASE WHEN coalesce(o.stop_arrival_epoch, 0) = 0
                                  THEN o.stop_departure_epoch ELSE o.stop_arrival_epoch END),
                '%H:%M') AS stop_time,
       coalesce(o.stop_arrival_epoch, 0) > 0
         AND to_timestamp(o.stop_arrival_epoch)::DATE > to_timestamp(o.train_departure_epoch)::DATE
         AS next_day,
       (o.delay >= 3)::INT AS d3, (o.delay >= 5)::INT AS d5, (o.delay >= 10)::INT AS d10
       -- v2: strict ">" everywhere (v1 used ">=" here and ">" in the station branch;
       --     the site tooltip says "higher than 5 minutes")
FROM obs_clip o JOIN stops x USING (stop_name)
WHERE o.delay IS NOT NULL;

CREATE TEMP TABLE tr_stat1 AS
SELECT train_class, train_number, train_departure_stop_name, train_arrival_stop_name, stop_name,
       avg(delay) AS avg_arrival_delay,
       median(delay) AS median_arrival_delay,
       count(DISTINCT date) AS count_dates_stop,
       min(date) AS first_date, max(date) AS last_date,
       sum(d3)::DOUBLE AS count_3m_delay, sum(d5)::DOUBLE AS count_5m_delay, sum(d10)::DOUBLE AS count_10m_delay,
       first(stop_lat) AS stop_lat, first(stop_lon) AS stop_lon,
       mode(stop_time ORDER BY stop_time) AS stop_time,  -- ties -> earliest time (matches the July build)
       bool_and(next_day) AS next_day
FROM tr1
GROUP BY ALL;

-- keep each train's most frequent schedule: the modal count_dates_stop
-- (ties -> the larger count_dates_stop, as Spark's max(struct(count, count_dates_stop)))
CREATE TEMP TABLE tr_mode AS
SELECT train_class, train_number, train_departure_stop_name, train_arrival_stop_name,
       arg_max(count_dates_stop, (n, count_dates_stop)) AS count_dates_stop
FROM (SELECT train_class, train_number, train_departure_stop_name, train_arrival_stop_name,
             count_dates_stop, count(*) AS n
      FROM tr_stat1 GROUP BY ALL)
GROUP BY ALL;

CREATE TEMP TABLE tr_counts AS
SELECT train_class, train_number, train_departure_stop_name, train_arrival_stop_name,
       count(DISTINCT date) AS count_dates_train,
       train_class || train_number || train_departure_stop_name || train_arrival_stop_name AS train_id
FROM tr1 GROUP BY train_class, train_number, train_departure_stop_name, train_arrival_stop_name
HAVING count(DISTINCT date) >= 4 * getvariable('months');

CREATE TEMP TABLE tr_stat3 AS
SELECT s.*, c.count_dates_train, c.train_id,
       row_number() OVER (PARTITION BY c.train_id
                          ORDER BY (CASE WHEN s.next_day THEN '1' ELSE '0' END) || s.stop_time) AS stop_number
FROM tr_stat1 s
JOIN tr_mode m USING (train_class, train_number, train_departure_stop_name, train_arrival_stop_name, count_dates_stop)
JOIN tr_counts c USING (train_class, train_number, train_departure_stop_name, train_arrival_stop_name)
WHERE s.count_dates_stop >= c.count_dates_train * 0.2
  AND s.train_class <> '';

-- per-train files (split into <train_id>.csv by run.py; train_id column dropped there)
COPY (
    SELECT train_id, train_class, train_number, train_arrival_stop_name, train_departure_stop_name,
           stop_name, avg_arrival_delay, median_arrival_delay, count_dates_stop, first_date, last_date,
           count_3m_delay, count_5m_delay, count_10m_delay, stop_lat, stop_lon, stop_time,
           count_dates_train, stop_number
    FROM tr_stat3 ORDER BY train_id, stop_number
) TO '{out}/_trains_all.csv' (HEADER);

-- train index
-- v2: avg delay weighted by count_dates_stop (v1: unweighted mean of per-stop means);
--     departure/arrival time = first/last stop by stop_number (v1: min/max of HH:MM strings,
--     wrong for overnight trains)
COPY (
    SELECT train_id, train_class, train_number, train_departure_stop_name, train_arrival_stop_name,
           sum(avg_arrival_delay * count_dates_stop) / sum(count_dates_stop) AS avg_arrival_delay,
           avg(median_arrival_delay) AS median_arrival_delay,
           -- perc late: v1 formula kept by v2 (mean per-stop count / days the train ran)
           avg(count_3m_delay) / first(count_dates_train) AS perc_3m_delay,
           avg(count_5m_delay) / first(count_dates_train) AS perc_5m_delay,
           avg(count_10m_delay) / first(count_dates_train) AS perc_10m_delay,
           first(count_dates_train) AS count_dates_train,
           count(DISTINCT stop_name) AS count_stops_train,
           min(first_date) AS first_date,
           max(last_date) AS last_date,
           arg_min(stop_time, stop_number) AS departure_time,
           arg_max(stop_time, stop_number) AS arrival_time
    FROM tr_stat3
    GROUP BY train_id, train_class, train_number, train_departure_stop_name, train_arrival_stop_name
    ORDER BY train_id
) TO '{out}/data_train_index/data_train_index.csv' (HEADER);

-- timetable for the synthetic GTFS (pfaedle shapes step, optional)
COPY (
    SELECT t.train_id, t.train_class, t.train_number, t.stop_number, t.stop_name, t.stop_time,
           x.stop_id, t.stop_lat, t.stop_lon
    FROM tr_stat3 t JOIN stops x USING (stop_name, stop_lat, stop_lon)
    ORDER BY train_id, stop_number
) TO '{out}/_timetable.csv' (HEADER);

-- ================================================================ 3. cancellations (train-days)
-- pr = 'Soppresso' -> cancelled; dl present -> rescheduled (decoded + ground-truthed 2026-07).
-- ICN excluded: its feed shows no cancellation signal at all (feed gap, never publish as 0%).
CREATE TEMP TABLE cx AS
SELECT date, strftime(date, '%Y-%m') AS month,
       CASE WHEN train_sub IS NOT NULL THEN train_sub ELSE train_class_raw END AS train_class,
       train_number, train_departure_stop_name AS departure, train_arrival_stop_name AS arrival,
       coalesce(train_pr = 'Soppresso', false)::INT AS cancelled,
       (nullif(train_dl, '') IS NOT NULL OR train_oo IS NOT NULL OR train_od IS NOT NULL)::INT AS rescheduled
FROM trains;
DELETE FROM cx WHERE train_class IN ('ICN', '');

COPY (
    SELECT month, count(*) AS n_trains, sum(cancelled) AS n_cancelled, sum(rescheduled) AS n_rescheduled,
           sum(cancelled) / count(*) AS perc_cancelled, sum(rescheduled) / count(*) AS perc_rescheduled
    FROM cx GROUP BY month ORDER BY month
) TO '{out}/cancellations_monthly.csv' (HEADER);

COPY (
    SELECT train_class, count(*) AS n_trains, sum(cancelled) AS n_cancelled, sum(rescheduled) AS n_rescheduled,
           sum(cancelled) / count(*) AS perc_cancelled, sum(rescheduled) / count(*) AS perc_rescheduled
    FROM cx GROUP BY train_class ORDER BY train_class
) TO '{out}/cancellations_by_class.csv' (HEADER);

COPY (
    SELECT train_class, train_number, departure, arrival,
           count(DISTINCT date) AS n_days_planned, sum(cancelled) AS n_cancelled,
           sum(cancelled) / count(DISTINCT date) AS perc_cancelled
    FROM cx GROUP BY train_class, train_number, departure, arrival
    HAVING count(DISTINCT date) >= 30
    ORDER BY perc_cancelled DESC, n_cancelled DESC, train_number
    LIMIT 25
) TO '{out}/cancellations_top_routes.csv' (HEADER);

-- ================================================================ manifest facts
COPY (
    SELECT count(DISTINCT date) AS days_covered, min(date) AS first_day, max(date) AS last_day
    FROM trains
) TO '{out}/_facts.csv' (HEADER);

-- multi-file outputs, split by run.py
COPY out_stop_dow     TO '{out}/_stop_dow.csv'     (HEADER);
COPY out_stop_class   TO '{out}/_stop_class.csv'   (HEADER);
COPY out_stop_mix     TO '{out}/_stop_mix.csv'     (HEADER);
COPY out_region_class TO '{out}/_region_class.csv' (HEADER);
