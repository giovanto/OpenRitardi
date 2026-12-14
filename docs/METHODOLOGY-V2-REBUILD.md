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
python3 pipeline/run.py refresh --year 2026            # download (~1.8 GB) + ingest + generate + manifest
python3 pipeline/run.py refresh --year 2026 --archive ~/Downloads/trainstats.zip   # archive already downloaded
python3 pipeline/run.py refresh --year 2026 --no-fetch  # raw files already in data/raw_trainstats
./prepare_data.sh   # unchanged; CI does this on push to master
```

The steps one by one: `fetch` (archive -> `data/raw_trainstats/YYYY/dati_YYYY_MM_DD.zip`, gitignored,
only new days are written), `ingest --raw DIR` (reads the daily zips directly, no unzip on disk;
idempotent), `generate --year`, `manifest`, `verify --year --ref`.

Route shapes (`trains_shapes.zip`, pfaedle) are **not** part of `generate`. The existing per-year
file stays in place; trains new to the year have no shape until a pfaedle run.
`generate` writes `_timetable.csv` (with `--keep-work`) as input for that step.

## Rules (v1 kept unless marked v2)

| Step | Rule | Source |
|---|---|---|
| class | `sub` (FR/FA/FB) overrides `c`; keep IC, ICN, REG, '', EC, FA, FB, FR | v1 |
| delay | arrival delay `ra` cast to number; `N` / `n.d.` -> null. The v1 "N -> departure delay" fallback was dead code (cast happened first), so origin stops carry no delay. Kept | v1 (behaviour, not intent) |
| clip | delays outside [-100, 300] min dropped, **in both branches** | **v2** (v1: stations only) |
| thresholds | late = delay **>=** 3 / 5 / 10 min, in both branches | **v2** (v1: `>` stations, `>=` trains). ⚠️ The site tooltip says "higher than 5 minutes": wording is slightly off |
| station filters | data_stop: >= M stops; per class, mix, region: >= M distinct dates, with M = months covered (12 for a full year) | **v2** (v1: fixed 12) |
| stations | stops.csv rows with coordinates + `data/stops_recovered.csv` | **v2** |
| train identity | class + number + origin + destination | v1 |
| modal schedule | keep stops whose `count_dates_stop` equals the train's most frequent value | v1 |
| train filters | >= 4 x M distinct dates (48 for a full year); stop present on >= 20 % of the train's dates | **v2** (v1: fixed 48) |
| stop order | stop time, stops after midnight sorted last | v1 |
| index avg delay | weighted by `count_dates_stop` | **v2** (v1: mean of per-stop means) |
| index perc late | mean per-stop late count / days the train ran | v1, kept by v2 |
| index median | mean of per-stop medians | v1 |
| index times | departure / arrival = first / last stop by `stop_number` | **v2** (v1: min/max of HH:MM, wrong overnight) |
| timezone | all clock times Europe/Rome | v2 (v1 depended on the machine tz) |
| medians | interpolated median (DuckDB `median`, e.g. 7 and 34 -> 20.5) | v2 (v1: Spark `percentile_approx`) |
| stop time | most frequent HH:MM; ties -> earliest | v2 |
| cancellations | per train-day: `pr = 'Soppresso'` cancelled; rescheduled = `dl` note **or** changed origin/destination (`oo`/`od`); ICN and '' excluded (ICN feed shows no signal: feed gap, never publish 0 %) | v2 (July) |
| top routes | >= 30 planned days, top 25 by share cancelled | inferred from the 2024 published file |

## Verified against the published builds (2026-12-14)

Also checked: 2026 January-April (120 days) against the published partial 2026: stations (2,105), train index (11,998), 91,288 per-train stop rows and all cancellation files identical; regions as below.

### 2024 (full year, 359 days)

| Output | Result |
|---|---|
| data_stop.csv (2,083 stations) | every column identical |
| data_train_index.csv (11,359 trains) | every column identical |
| per-train files (77,717 stop rows) | identical except 2 `stop_number` ties (same stop time) |
| cancellations monthly / by class | identical |
| cancellations top 25 routes | 24 of 25 identical, the 25th is a tie at the cut-off |
| data_stop_region.csv | 12 of 20 regions identical; 7 differ by 1-2 stations; the July "no region" row (3 stations) is missing |

Remaining gaps, both small:

- **Regions of recovered stations.** July's lookup is lost. We assign the region of the nearest
  stops.csv station; this misplaces about 8 border stations (Lombardia/Piemonte, Emilia/Trentino,
  Friuli, Sicilia, Sardegna). A point-in-polygon on ISTAT region boundaries would likely close it.
- **Trentino-Alto Adige `stop_id_region`** prints 9 here, 21 in July (Spark `first()` over ids 9/21/22,
  arbitrary). Display only.
- **Recovered stations.** 596 rebuilt from the published 2024-2026 `data_stop.csv` (July had 611;
  the missing 15 never passed the 12-stop threshold in any year, so they were never published).
- **Station `count_trains`** uses v1's short id (class + number): confirmed identical to July.
- **Top-routes tie order** is not deterministic in July's file; ours: share cancelled desc, then
  cancelled count desc, then train number.

## Verify

`python3 pipeline/run.py verify --year 2024 --ref <unzipped published 2024 outputs>` compares every
output by key. A full-year 2024 run needs the 359 raw files already in this repo
(`data/raw_data/`, 5.6 GB). Generate + verify of 2024 takes about 10 s after a 75 s ingest.
