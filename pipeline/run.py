#!/usr/bin/env python3
"""OpenRitardi DuckDB pipeline driver (stdlib only; needs the `duckdb` CLI on PATH).

    python3 pipeline/run.py ingest   --raw DIR [--warehouse DIR] [--force]
    python3 pipeline/run.py generate --year 2026 [--warehouse DIR] [--out DIR]
    python3 pipeline/run.py manifest [--out DIR]
    python3 pipeline/run.py verify   --year 2024 --ref DIR [--out DIR]

ingest   each TrainStats daily JSON (dati_YYYY_MM_DD.json or dati_DD_MM_YYYY.json) -> two parquet files per day under
         <warehouse>/{trains,train_stops}/year=YYYY/YYYY-MM-DD.parquet (idempotent, skips done days)
generate all site statistics for one year -> data/dataset_generated_duckdb/<year>/ (same zips the
         frontend reads; prepare_data.sh unchanged). Route shapes are NOT regenerated here.
manifest rebuild data/dataset_generated_duckdb/years.json from the per-year _facts
verify   compare a generated year against a reference (unzipped published outputs)
"""
import argparse
import csv
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SQL = Path(__file__).resolve().parent / "sql"
DEFAULT_WH = ROOT / "data" / "warehouse"
DEFAULT_OUT = ROOT / "data" / "dataset_generated_duckdb"
STOPS = ROOT / "data" / "stops.csv"
STOPS_EXTRA = ROOT / "data" / "stops_recovered.csv"
RAW_RE = re.compile(r"dati_(\d{2}_\d{2}_\d{4}|\d{4}_\d{2}_\d{2})\.json$")


def raw_day(name: str) -> str:
    """dati_YYYY_MM_DD.json or dati_DD_MM_YYYY.json -> YYYY-MM-DD"""
    a, b, c = RAW_RE.search(name).group(1).split("_")
    return f"{a}-{b}-{c}" if len(a) == 4 else f"{c}-{b}-{a}"
DUP_COLS = {"count_stops_1": "count_stops"}  # v1 headers repeat count_stops


def duckdb(sql: str) -> None:
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as f:
        f.write(sql)
        path = f.name
    try:
        r = subprocess.run(["duckdb", "-no-agent", "-bail", "-c", f".read {path}"],
                           capture_output=True, text=True)
        if r.returncode != 0 or "Error" in r.stderr:
            sys.exit(f"duckdb failed:\n{r.stderr or r.stdout}")
    finally:
        os.unlink(path)


def render(name: str, **kw) -> str:
    sql = (SQL / name).read_text()
    for k, v in kw.items():
        sql = sql.replace("{" + k + "}", str(v).replace("'", "''"))
    return sql.replace("{{", "{").replace("}}", "}")


# ------------------------------------------------------------------ ingest
def cmd_ingest(a):
    raw = Path(a.raw)
    files = sorted((p for p in raw.rglob("dati_*.json") if RAW_RE.search(p.name)),
                   key=lambda p: raw_day(p.name))
    if not files:
        sys.exit(f"no dati_*.json daily files under {raw}")
    wh = Path(a.warehouse)
    done = skipped = 0
    for p in files:
        day = raw_day(p.name)
        y = day[:4]
        out_t = wh / "trains" / f"year={y}" / f"{day}.parquet"
        out_s = wh / "train_stops" / f"year={y}" / f"{day}.parquet"
        if out_t.exists() and out_s.exists() and not a.force:
            skipped += 1
            continue
        out_t.parent.mkdir(parents=True, exist_ok=True)
        out_s.parent.mkdir(parents=True, exist_ok=True)
        duckdb(render("ingest_day.sql", src=p, out_trains=out_t, out_stops=out_s))
        done += 1
        print(f"ingested {day}", flush=True)
    print(f"ingest: {done} new, {skipped} already in warehouse")


# ------------------------------------------------------------------ generate
def write_header_fix(src: Path, dst: Path, rows=None, header=None):
    """Copy CSV rows to dst renaming duplicate-column aliases back to their v1 names."""
    if rows is None:
        with open(src, newline="") as f:
            r = csv.reader(f)
            header = next(r)
            rows = list(r)
    dst.parent.mkdir(parents=True, exist_ok=True)
    with open(dst, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow([DUP_COLS.get(h, h) for h in header])
        w.writerows(rows)


def split_csv(src: Path, key_cols, dst_dir: Path, name_fn, drop_key=False):
    dst_dir.mkdir(parents=True, exist_ok=True)
    with open(src, newline="") as f:
        r = csv.reader(f)
        header = next(r)
        idx = [header.index(k) for k in key_cols]
        groups = {}
        for row in r:
            groups.setdefault(tuple(row[i] for i in idx), []).append(row)
    if drop_key:
        keep = [i for i in range(len(header)) if i not in idx]
        header = [header[i] for i in keep]
        groups = {k: [[row[i] for i in keep] for row in v] for k, v in groups.items()}
    for k, rows in groups.items():
        write_header_fix(None, dst_dir / name_fn(*k), rows=rows, header=header)
    src.unlink()
    return len(groups)


def zip_dir(src_dir: Path, zip_path: Path):
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as z:
        for p in sorted(src_dir.iterdir()):
            z.write(p, p.name)


def cmd_generate(a):
    year = str(a.year)
    wh = Path(a.warehouse)
    if not list((wh / "trains" / f"year={year}").glob("*.parquet")):
        sys.exit(f"no warehouse data for {year} under {wh}")
    if not STOPS_EXTRA.exists():
        sys.exit(f"missing {STOPS_EXTRA} (run pipeline/build_recovered_stops.py)")
    work = Path(a.out) / f"_work_{year}"
    shutil.rmtree(work, ignore_errors=True)
    for d in ("data_stop", "data_stop_region", "data_train_index"):
        (work / d).mkdir(parents=True)
    duckdb(render("generate.sql", wh=wh, year=year, out=work, stops=STOPS, stops_extra=STOPS_EXTRA))

    split_csv(work / "_stop_dow.csv", ["day_of_week"], work / "data_stop", lambda d: f"data_stop_{d}.csv")
    split_csv(work / "_stop_class.csv", ["train_class"], work / "data_stop", lambda c: f"data_stop_class_{c}.csv")
    split_csv(work / "_stop_mix.csv", ["day_of_week", "train_class"], work / "data_stop",
              lambda d, c: f"data_stop_mix_{d}_{c}.csv")
    split_csv(work / "_region_class.csv", ["train_class"], work / "data_stop_region",
              lambda c: f"data_stop_region_class_{c}.csv")
    n_trains = split_csv(work / "_trains_all.csv", ["train_id"], work / "data_train_stat",
                         lambda t: f"{t}.csv", drop_key=True)

    out = Path(a.out) / year
    out.mkdir(parents=True, exist_ok=True)
    zip_dir(work / "data_stop", out / "data_stop.zip")
    zip_dir(work / "data_stop_region", out / "data_stop_region.zip")
    zip_dir(work / "data_train_index", out / "data_train_index.zip")
    zip_dir(work / "data_train_stat", out / "data_train_stat" / "data_train_stat.zip")
    for f in ("cancellations_monthly.csv", "cancellations_by_class.csv", "cancellations_top_routes.csv"):
        shutil.copy(work / f, out / f)

    with open(work / "_facts.csv") as f:
        facts = next(csv.DictReader(f))
    with open(work / "data_stop" / "data_stop.csv") as f:
        n_stations = sum(1 for _ in csv.reader(f)) - 1
    days_in_year = 366 if int(year) % 4 == 0 else 365
    facts.update(year=int(year), n_trains=n_trains, n_stations=n_stations,
                 complete=int(facts["days_covered"]) >= days_in_year)
    (out / "_facts.json").write_text(json.dumps(facts, indent=2))
    if not a.keep_work:
        shutil.rmtree(work)
    print(f"generate {year}: {facts['days_covered']} days ({facts['first_day']} .. {facts['last_day']}), "
          f"{n_trains} trains, {n_stations} stations -> {out}")
    print("NOTE: trains_shapes.zip not regenerated (pfaedle step). Existing file kept if present.")


def cmd_manifest(a):
    out = Path(a.out)
    years = []
    for d in sorted(p for p in out.iterdir() if p.is_dir() and p.name.isdigit()):
        f = d / "_facts.json"
        if not f.exists():
            print(f"manifest: {d.name} has no _facts.json, keeping existing entry if any")
            continue
        facts = json.loads(f.read_text())
        years.append({"year": facts["year"], "days_covered": int(facts["days_covered"]),
                      "complete": facts["complete"], "n_trains": facts["n_trains"],
                      "n_stations": facts["n_stations"], "methodology": "v2", "cancellations": True,
                      "generated_at": dt.date.today().isoformat()})
    old = out / "years.json"
    if old.exists():
        have = {y["year"] for y in years}
        years += [y for y in json.loads(old.read_text()) if y["year"] not in have]
    years.sort(key=lambda y: y["year"])
    old.write_text(json.dumps(years, indent=2) + "\n")
    print(json.dumps(years, indent=2))


# ------------------------------------------------------------------ verify
def cmd_verify(a):
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from verify import verify_year
    verify_year(Path(a.out) / str(a.year), Path(a.ref))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("ingest"); p.add_argument("--raw", required=True)
    p.add_argument("--warehouse", default=DEFAULT_WH); p.add_argument("--force", action="store_true")
    p.set_defaults(fn=cmd_ingest)
    p = sub.add_parser("generate"); p.add_argument("--year", required=True, type=int)
    p.add_argument("--warehouse", default=DEFAULT_WH); p.add_argument("--out", default=DEFAULT_OUT)
    p.add_argument("--keep-work", action="store_true"); p.set_defaults(fn=cmd_generate)
    p = sub.add_parser("manifest"); p.add_argument("--out", default=DEFAULT_OUT); p.set_defaults(fn=cmd_manifest)
    p = sub.add_parser("verify"); p.add_argument("--year", required=True, type=int)
    p.add_argument("--ref", required=True); p.add_argument("--out", default=DEFAULT_OUT)
    p.set_defaults(fn=cmd_verify)
    a = ap.parse_args()
    a.fn(a)


if __name__ == "__main__":
    main()
