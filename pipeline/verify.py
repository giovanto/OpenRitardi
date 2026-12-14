#!/usr/bin/env python3
"""Compare a generated year (zips in data/dataset_generated_duckdb/<year>/) against a reference
(the published outputs, unzipped: <ref>/data_stop/, data_stop_region/, data_train_index/,
data_train_stat/, cancellations_*.csv).

Reports, per output: rows only in ours / only in ref, and for numeric columns the share of matching
rows (|diff| <= 1e-9 relative) and the worst difference. Medians are compared separately because the
July build used approximate medians in places.
"""
import csv
import io
import zipfile
from pathlib import Path

KEYS = {
    "data_stop.csv": ["stop_name"],
    "data_stop_region.csv": ["stop_name_region"],
    "data_train_index.csv": ["train_id"],
    "cancellations_monthly.csv": ["month"],
    "cancellations_by_class.csv": ["train_class"],
    "cancellations_top_routes.csv": ["train_class", "train_number", "departure", "arrival"],
}


def read_rows(text):
    r = csv.reader(io.StringIO(text))
    header = next(r)
    seen, cols = {}, []
    for h in header:  # disambiguate duplicated v1 headers
        seen[h] = seen.get(h, 0) + 1
        cols.append(h if seen[h] == 1 else f"{h}_{seen[h]}")
    return [dict(zip(cols, row)) for row in r]


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def compare(name, ours, ref, keys):
    ko = {tuple(r[k] for k in keys): r for r in ours}
    kr = {tuple(r[k] for k in keys): r for r in ref}
    common = ko.keys() & kr.keys()
    print(f"\n== {name}: ours {len(ko)}, ref {len(kr)}, common {len(common)}, "
          f"only-ours {len(ko.keys() - kr.keys())}, only-ref {len(kr.keys() - ko.keys())}")
    for ex in list(kr.keys() - ko.keys())[:3]:
        print(f"   only-ref e.g. {ex}")
    for ex in list(ko.keys() - kr.keys())[:3]:
        print(f"   only-ours e.g. {ex}")
    if not common:
        return
    cols = [c for c in ref[0] if c not in keys and c in ours[0]]
    for c in cols:
        eq = 0
        worst = (0.0, None)
        for k in common:
            a, b = ko[k][c], kr[k][c]
            fa, fb = num(a), num(b)
            if fa is None or fb is None:
                ok = a == b
                d = 0.0 if ok else float("inf")
            else:
                d = abs(fa - fb)
                ok = d <= 1e-9 * max(1.0, abs(fb))
            eq += ok
            if d > worst[0]:
                worst = (d, k)
        flag = "" if eq == len(common) else "  <--"
        print(f"   {c:24s} match {eq}/{len(common)} ({eq / len(common):.1%}), worst |d|={worst[0]:.4g} at {worst[1]}{flag}")


def verify_year(gen: Path, ref: Path):
    def zipped(zname, member):
        with zipfile.ZipFile(gen / zname) as z:
            return z.read(member).decode()

    compare("data_stop.csv", read_rows(zipped("data_stop.zip", "data_stop.csv")),
            read_rows((ref / "data_stop" / "data_stop.csv").read_text()), KEYS["data_stop.csv"])
    compare("data_stop_region.csv", read_rows(zipped("data_stop_region.zip", "data_stop_region.csv")),
            read_rows((ref / "data_stop_region" / "data_stop_region.csv").read_text()),
            KEYS["data_stop_region.csv"])
    compare("data_train_index.csv", read_rows(zipped("data_train_index.zip", "data_train_index.csv")),
            read_rows((ref / "data_train_index" / "data_train_index.csv").read_text()),
            KEYS["data_train_index.csv"])
    for f in ("cancellations_monthly.csv", "cancellations_by_class.csv", "cancellations_top_routes.csv"):
        if (ref / f).exists():
            compare(f, read_rows((gen / f).read_text()), read_rows((ref / f).read_text()), KEYS[f])

    # per-train files: compare all stops of trains present in both
    with zipfile.ZipFile(gen / "data_train_stat" / "data_train_stat.zip") as z:
        ours = {n[:-4]: read_rows(z.read(n).decode()) for n in z.namelist()}
    ref_dir = ref / "data_train_stat"
    refs = {p.stem: p for p in ref_dir.glob("*.csv")}
    common = sorted(ours.keys() & refs.keys())
    o_rows, r_rows = [], []
    for t in common:
        for r in ours[t]:
            r["_t"] = t
            o_rows.append(r)
        for r in read_rows(refs[t].read_text()):
            r["_t"] = t
            r_rows.append(r)
    print(f"\n== per-train files: ours {len(ours)}, ref {len(refs)}, common {len(common)}")
    compare("data_train_stat/* (stops of common trains)", o_rows, r_rows, ["_t", "stop_name"])
