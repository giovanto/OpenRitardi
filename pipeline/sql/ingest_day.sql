-- Ingest ONE TrainStats daily JSON into the warehouse (two parquet files).
-- Template placeholders (filled by pipeline/run.py): {src} {out_trains} {out_stops}
--
-- Raw layout: {giorno: 'dd/mm/yyyy', riassunto: {...}, treni: [ {_id, n, c, sub, p, a,
--   op, oa (epoch seconds), rp, ra (delay strings: '3', '-1', 'N', 'n.d.'), pr, dl, ...,
--   fr: [ {n, oa, op, ra, rp}, ... ]} ]}
-- Everything is kept as raw strings except the epochs; interpretation happens in generate.sql.

CREATE TEMP TABLE raw AS
SELECT giorno, treni
FROM read_json('{src}', columns = {{giorno: 'VARCHAR', treni: 'JSON'}},
               maximum_object_size = 1000000000);

CREATE TEMP TABLE tr AS
WITH t AS (
    SELECT strptime(giorno, '%d/%m/%Y')::DATE AS date,
           unnest(from_json(treni, '["JSON"]')) AS t
    FROM raw
)
SELECT
    date,
    row_number() OVER ()                 AS train_ord,
    t->>'_id'                            AS train_uid,
    t->>'n'                              AS train_number,
    coalesce(t->>'c', '')                AS train_class_raw,
    t->>'sub'                            AS train_sub,
    t->>'p'                              AS train_departure_stop_name,
    t->>'a'                              AS train_arrival_stop_name,
    TRY_CAST(t->>'op' AS BIGINT)         AS train_departure_epoch,
    TRY_CAST(t->>'oa' AS BIGINT)         AS train_arrival_epoch,
    t->>'rp'                             AS train_departure_delay,
    t->>'ra'                             AS train_arrival_delay,
    t->>'pr'                             AS train_pr,
    t->>'dl'                             AS train_dl,
    t->>'cn'                             AS train_cn,
    t->>'oo'                             AS train_oo,
    t->>'od'                             AS train_od,
    from_json(t->'fr', '["JSON"]')       AS stops
FROM t;

COPY (
    SELECT * EXCLUDE (stops), coalesce(len(stops), 0) AS n_stops
    FROM tr
) TO '{out_trains}' (FORMAT parquet, COMPRESSION zstd);

COPY (
    SELECT
        tr.date, tr.train_ord, tr.train_uid,
        u.i                                          AS stop_sequence,
        tr.stops[u.i]->>'n'                          AS stop_name,
        TRY_CAST(tr.stops[u.i]->>'oa' AS BIGINT)     AS stop_arrival_epoch,
        TRY_CAST(tr.stops[u.i]->>'op' AS BIGINT)     AS stop_departure_epoch,
        tr.stops[u.i]->>'ra'                         AS stop_arrival_delay,
        tr.stops[u.i]->>'rp'                         AS stop_departure_delay
    FROM tr, LATERAL (SELECT unnest(generate_series(1, len(tr.stops))) AS i) u
    WHERE tr.stops IS NOT NULL AND len(tr.stops) > 0
) TO '{out_stops}' (FORMAT parquet, COMPRESSION zstd);
