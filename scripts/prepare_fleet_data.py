"""Turn raw car logs from commaCarSegments into small, easy-to-read files.

Picks one random 1-minute drive from every RAV4 owner in the dataset, downloads
it into memory, pulls out the signals we need, and saves one .npz per car. Raw
logs are never written to disk. Re-running skips cars that are already done.

Each data/fleet/car_XXX.npz holds, at the car's original sampling rate:
    speed_t,  speed      speed in m/s
    lead_t,   lead_dist  metres to the nearest object ahead in lane (NaN = none)
              lead_rel   its speed relative to us, m/s (negative = getting closer)
    cruise_t, cruise     1 while cruise control is active
    brake_t,  brake      1 while the brake pedal is pressed
All *_t arrays are seconds since the start of that car's recording.

Setup:  python3.12 -m venv .venv && .venv/bin/pip install numpy pycapnp zstandard certifi
Run:    .venv/bin/python scripts/prepare_fleet_data.py

Source: https://huggingface.co/datasets/commaai/commaCarSegments (MIT license)
"""
import argparse
import csv
import io
import json
import random
import ssl
import time
import urllib.error
import urllib.request
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import capnp
import certifi
import numpy as np
import zstandard

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "fleet"
SCHEMA = ROOT / "data" / "log_schema"
PLATFORM = "TOYOTA_RAV4_TSS2"
DATASET = "https://huggingface.co/datasets/commaai/commaCarSegments/resolve/main/"
CEREAL = "https://raw.githubusercontent.com/commaai/openpilot/v0.9.9/cereal/"
OPENDBC = "https://raw.githubusercontent.com/commaai/opendbc/8ce7a970bc461da138aa5e54239afcfd02d5b4ca/"
SCHEMA_FILES = {
    "log.capnp": CEREAL + "log.capnp",
    "custom.capnp": CEREAL + "custom.capnp",
    "legacy.capnp": CEREAL + "legacy.capnp",
    "include/c++.capnp": CEREAL + "include/c++.capnp",
    "car.capnp": OPENDBC + "opendbc/car/car.capnp",
}

# CAN message ids, from opendbc's Toyota definitions
SPEED, BRAKE, CRUISE = 180, 550, 466
RADAR_FIRST, RADAR_LAST = 384, 399
CAR_BUS, RADAR_BUS = 0, 1
LANE_HALF_WIDTH_M = 1.2  # an object this close to straight ahead counts as in our lane

_log = None


def get(url, attempts=5):
    ctx = ssl.create_default_context(cafile=certifi.where())
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(url, timeout=60, context=ctx) as r:
                return r.read()
        except OSError as e:
            if attempt == attempts - 1 or getattr(e, "code", None) == 404:
                raise
            time.sleep(2 ** attempt)


def bits(data, start, length, signed=False):
    """Read a big-endian CAN signal; `start` is its top bit in DBC numbering."""
    first = (start // 8) * 8 + 7 - start % 8
    v = int.from_bytes(data, "big") >> (len(data) * 8 - first - length) & ((1 << length) - 1)
    return v - (1 << length) if signed and v >> (length - 1) else v


def decode(raw):
    speed, lead, cruise, brake, tracks = [], [], [], [], {}
    for event in _log.Event.read_multiple_bytes(raw):
        if event.which() != "can":
            continue
        t = event.logMonoTime / 1e9
        for m in event.can:
            a, d = m.address, m.dat
            if len(d) != 8:
                continue
            if m.src == CAR_BUS:
                if a == SPEED:
                    speed.append((t, bits(d, 47, 16) * 0.01 / 3.6))
                elif a == CRUISE:
                    cruise.append((t, bits(d, 5, 1)))
                elif a == BRAKE:
                    brake.append((t, bits(d, 37, 1)))
            elif m.src == RADAR_BUS and RADAR_FIRST <= a <= RADAR_LAST:
                if bits(d, 48, 1):  # valid track
                    tracks[a] = (bits(d, 15, 15) * 0.01, bits(d, 31, 11, True) * 0.04, bits(d, 47, 12, True) * 0.025)
                if a == RADAR_LAST:  # end of one radar sweep
                    ahead = [x for x in tracks.values() if abs(x[1]) < LANE_HALF_WIDTH_M]
                    dist, _, rel = min(ahead, default=(np.nan, 0, np.nan))
                    lead.append((t, dist, rel))
                    tracks = {}
    return speed, lead, cruise, brake


def process(job):
    vehicle_id, segment = job
    dest = OUT / f"{vehicle_id}.npz"
    if dest.exists():
        return vehicle_id, segment, "ok"
    global _log
    try:
        if _log is None:
            capnp.remove_import_hook()
            _log = capnp.load(str(SCHEMA / "log.capnp"), imports=[str(SCHEMA), str(SCHEMA / "include"), str(Path(capnp.__file__).parent.parent)])
        blob = get(f"{DATASET}segments/{segment}/rlog.zst")
        raw = zstandard.ZstdDecompressor().stream_reader(io.BytesIO(blob), read_across_frames=True).read()
        signals = dict(zip(("speed", "lead", "cruise", "brake"), decode(raw)))
        for name, rows in signals.items():
            if len(rows) < 600:  # a full minute has at least ~1,200
                return vehicle_id, segment, f"too few {name} readings ({len(rows)})"
        s, l, c, b = (np.array(signals[n], dtype=float) for n in ("speed", "lead", "cruise", "brake"))
        t0 = min(x[0, 0] for x in (s, l, c, b))
        tmp = OUT / f"{vehicle_id}.tmp.npz"
        np.savez_compressed(
            tmp, speed_t=s[:, 0] - t0, speed=s[:, 1],
            lead_t=l[:, 0] - t0, lead_dist=l[:, 1], lead_rel=l[:, 2],
            cruise_t=c[:, 0] - t0, cruise=c[:, 1].astype(np.int8),
            brake_t=b[:, 0] - t0, brake=b[:, 1].astype(np.int8))
        tmp.replace(dest)
        return vehicle_id, segment, "ok"
    except Exception as e:
        return vehicle_id, segment, f"{type(e).__name__}: {e}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, help="only the first N cars")
    ap.add_argument("--workers", type=int, default=6)
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    for name, url in SCHEMA_FILES.items():
        path = SCHEMA / name
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(get(url))
    by_owner = {}
    for entry in json.loads(get(DATASET + "database.json"))[PLATFORM]:
        segment = entry.removesuffix("/s")
        by_owner.setdefault(segment.split("/")[0], []).append(segment)
    rng = random.Random(42)
    jobs = [(f"car_{i:03d}", rng.choice(sorted(by_owner[o]))) for i, o in enumerate(sorted(by_owner), 1)][:args.limit]
    with ProcessPoolExecutor(args.workers) as pool:
        results = list(pool.map(process, jobs))
    with open(OUT / "manifest.csv", "w", newline="") as f:
        csv.writer(f).writerows([("vehicle_id", "source_segment", "status"), *results])
    bad = [r for r in results if r[2] != "ok"]
    print(f"{len(results) - len(bad)} of {len(results)} cars ready in {OUT}")
    for r in bad:
        print("  skipped", *r)


if __name__ == "__main__":
    main()
