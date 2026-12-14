#!/usr/bin/env python3
"""Rebuild data/stops_recovered.csv: stations that appear in TrainStats but not in data/stops.csv.

The July 2026 v2 release recovered ~611 such stations (Milano Cadorna, Bovisa, Bolzano, ...), but the
lookup table it used was never committed. Their coordinates survive in the published outputs
(data_stop.csv of every year), so this script collects them from there.

Region: not in the published station file, so each recovered station takes the region of the
geographically nearest station in stops.csv (assumption, flagged in docs/METHODOLOGY-V2-REBUILD.md).

    python3 pipeline/build_recovered_stops.py PATH/data_stop.csv [PATH/data_stop.csv ...]
"""
import csv
import math
import zlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STOPS = ROOT / "data" / "stops.csv"
OUT = ROOT / "data" / "stops_recovered.csv"


def main(paths):
    with open(STOPS, newline="") as f:
        base = list(csv.DictReader(f))
    known = {r["name"] for r in base}
    located = [r for r in base if r["lat"] and r["lon"] and r["id_region"]]

    found = {}
    for p in paths:
        with open(p, newline="") as f:
            for r in csv.DictReader(f):
                n = r["stop_name"]
                if n in known or n in found:
                    continue
                found[n] = (float(r["stop_lat"]), float(r["stop_lon"]), Path(p).parent.name)

    def nearest_region(lat, lon):
        best = min(located, key=lambda r: (float(r["lat"]) - lat) ** 2
                   + ((float(r["lon"]) - lon) * math.cos(math.radians(lat))) ** 2)
        return best["id_region"]

    with open(OUT, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["stop_name", "stop_id", "stop_name_short", "stop_lat", "stop_lon", "stop_id_region", "source"])
        for n in sorted(found):
            lat, lon, src = found[n]
            w.writerow([n, f"R{zlib.crc32(n.encode()) % 10**6:06d}", n.title(), lat, lon, nearest_region(lat, lon),
                        f"published data_stop.csv ({src})"])
    print(f"{len(found)} recovered stations -> {OUT}")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1:])
