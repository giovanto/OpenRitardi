# OpenRitardi pipeline: v2 rebuild (2026-12-14)

## Why this exists

The July 2026 revival (DuckDB port, v2 statistics, 611 recovered stations, cancellations) was
deployed, but only its **outputs** were pushed (`data/dataset_generated_duckdb/<year>/`, `years.json`).
The pipeline code, the methodology blueprint, the changelog and the recovered-stations table lived in
a local clone that did not survive the move to a new laptop. This rebuild recreates the pipeline from:

1. the v1 Spark code still in the repo (`data/data_wrangling.py`, `data/data_generation.ipynb`);
2. the published v2 outputs, used both as a source (recovered station coordinates) and as the
   reference to verify against;
3. the July build log in the BoT vault (list of v2 changes, decoded cancellation fields).

## Layout

```
pipeline/run.py                     driver (stdlib + duckdb CLI): ingest | generate | manifest | verify
pipeline/sql/ingest_day.sql         one raw daily JSON -> trains + train_stops parquet
pipeline/sql/generate.sql           one year of warehouse -> every site CSV
pipeline/verify.py                  compare a generated year with published outputs
pipeline/build_recovered_stops.py   rebuild data/stops_recovered.csv from published data_stop.csv
data/warehouse/                     (gitignored) trains/ + train_stops/ year=YYYY/YYYY-MM-DD.parquet
```

Refresh runbook:

```bash
python3 pipeline/run.py ingest --raw /path/to/trainstats/json   # idempotent, ~0.2 s per day
python3 pipeline/run.py generate --year 2026
python3 pipeline/run.py manifest
./prepare_data.sh   # unchanged; CI does this on push to master
```

Route shapes (`trains_shapes.zip`, pfaedle) are **not** part of `generate`. The existing per-year
file stays in place; trains new to the year have no shape until a pfaedle run.
`generate` writes `_timetable.csv` (with `--keep-work`) as input for that step.

## Rules (v1 kept unless marked v2)

| Step | Rule | Source |
|---|---|---|
| class | `sub` (FR/FA/FB) overrides `c`; keep IC, ICN, REG, '', EC, FA, FB, FR | v1 |
| delay | arrival delay `ra` cast to number; `N` / `n.d.` -> null. The v1 "N -> departure delay" fallback was dead code (cast happened first), so origin stops carry no delay. Kept | v1 (behaviour, not intent) |
| clip | delays outside [-100, 300] min dropped, **in both branches** | **v2** (v1: stations only) |
| thresholds | late = **strictly more than** 3 / 5 / 10 min everywhere | **v2** (v1: `>` stations, `>=` trains); matches the site tooltip "higher than 5 minutes" |
| station filters | data_stop: >= 12 stops; per class, mix: >= 12 distinct dates | v1 |
| stations | stops.csv rows with coordinates + `data/stops_recovered.csv` | **v2** |
| train identity | class + number + origin + destination | v1 |
| modal schedule | keep stops whose `count_dates_stop` equals the train's most frequent value | v1 |
| train filters | >= 48 distinct dates; stop present on >= 20 % of the train's dates | v1 |
| stop order | stop time, stops after midnight sorted last | v1 |
| index averages | weighted by `count_dates_stop` (avg delay, perc late) | **v2** (v1: mean of per-stop means) |
| index times | departure / arrival = first / last stop by `stop_number` | **v2** (v1: min/max of HH:MM, wrong overnight) |
| timezone | all clock times Europe/Rome | v2 (v1 depended on the machine tz) |
| medians | exact (`quantile_disc`) | v1 used Spark `percentile_approx` |
| cancellations | per train-day: `pr = 'Soppresso'` cancelled, `dl` present rescheduled; ICN and '' excluded (ICN feed shows no signal: feed gap, never publish 0 %) | v2 (July) |
| top routes | >= 30 planned days, top 25 by share cancelled | inferred from the 2024 published file |

## Inferred, to be confirmed by a full-year verify

These were reconstructed from the published files, not from the July code:

- **Index weighting.** On the published 2024 index, avg delay and perc late equal the
  `count_dates_stop`-weighted means (exact on sampled trains). Where every stop shares one
  `count_dates_stop` (the modal filter usually makes it so) weighted and unweighted coincide.
- **Recovered stations.** 596 rebuilt from the published 2024-2026 `data_stop.csv` (July had 611;
  the missing 15 never passed the 12-stop threshold in any year, so they were never published).
  Their **region** is the region of the nearest stops.csv station: an assumption.
- **Station `count_trains`** still uses v1's short id (class + number). The July "two train-id
  definitions" note may have unified it; the full-year verify will show.
- **Top-routes tie order** in the published file is not deterministic; ours: share cancelled desc,
  then cancelled count desc, then train number.

## Verify

`python3 pipeline/run.py verify --year 2024 --ref <unzipped published 2024 outputs>` compares every
output by key. A full-year 2024 run needs the 359 raw files already in this repo
(`data/raw_data/`, 5.6 GB, excluded from the default sparse checkout).
