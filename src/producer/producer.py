"""Replay recorded drives into Kafka as if N cars were driving right now.

Every car sends one message every 100 ms: its average speed over that 0.1 s, and whether the brake
pedal was pressed at any point in it.
Run from the project root:  .venv/bin/python src/producer/producer.py --cars 3
Replay chosen cars instead:  .venv/bin/python src/producer/producer.py --vehicles car_188,car_216
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
from confluent_kafka import Producer
from jsonschema import Draft202012Validator

TOPIC = "vehicle-telemetry"
TICK_S = 0.1  # each car sends one message every 100 ms

# Files are found relative to this file (src/producer/ → project root), so it runs from any folder.
ROOT = Path(__file__).resolve().parents[2]
SCHEMA_FILE = ROOT / "schemas" / "telemetry_event.json"
FLEET_DIR = ROOT / "data" / "fleet"

# Where Kafka is comes from the environment, so the same code runs against local Docker or AWS MSK.
# The default is the local 3-broker cluster. Listing all 3 means startup works even if one is down.
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9094,localhost:9096")

parser = argparse.ArgumentParser()
which = parser.add_mutually_exclusive_group()
which.add_argument("--cars", type=int, default=1, help="replay car_001 ... car_N")
which.add_argument("--vehicles", help="replay exactly these cars, comma-separated, e.g. car_188,car_216")
args = parser.parse_args()

vehicle_ids = args.vehicles.split(",") if args.vehicles else [f"car_{n:03d}" for n in range(1, args.cars + 1)]
missing = [v for v in vehicle_ids if not (FLEET_DIR / f"{v}.npz").exists()]
if missing:
    sys.exit(f"no recording for: {', '.join(missing)} (expected in {FLEET_DIR})")

with open(SCHEMA_FILE) as f:
    validator = Draft202012Validator(json.load(f))

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "acks": "all",                 # wait until Kafka has safely stored each message
    "enable.idempotence": True,    # Kafka drops its own duplicate resends
})

sent, failed = 0, 0


def on_delivery(err, msg):
    """Kafka calls this once per message: stored, or failed."""
    global sent, failed
    if err:
        failed += 1
        print("FAILED:", msg.key().decode(), err)
    else:
        sent += 1  # no print per message: at 1,000 messages/s that would flood the terminal


# Load every car once, before sending starts, so file reading never slows down the sending.
cars = {}
for vehicle_id in vehicle_ids:
    data = np.load(FLEET_DIR / f"{vehicle_id}.npz")
    t = data["speed_t"]
    cars[vehicle_id] = {
        "t": t,
        "speed": data["speed"],
        "ticks": int((t[-1] - t[0]) / TICK_S),  # how many 0.1 s slices this recording has
        "pos": 0,  # index of the next sample not yet read, like a reader's offset
        # The brake pedal is its own CAN message with its own clock (~38 samples/s), so it gets its own reader.
        "brake_t": data["brake_t"],
        "brake": data["brake"],
        "brake_pos": 0,
    }
total_ticks = max(car["ticks"] for car in cars.values())

start_time = datetime.now(timezone.utc)
run_id = start_time.strftime("%Y%m%dT%H%M%S%f")  # new for every run
start_clock = time.monotonic()  # a clock that never jumps, for pacing
print(f"run {run_id}: {len(cars)} cars, {total_ticks * TICK_S:.0f} s, {len(cars) / TICK_S:.0f} messages/s")

try:
    for i in range(total_ticks):  # one pass = 0.1 s of driving for every car
        event_time = (start_time + timedelta(seconds=i * TICK_S)).isoformat(timespec="milliseconds")

        for vehicle_id, car in cars.items():
            if i >= car["ticks"]:
                continue  # this car's recording has ended
            # Read this car's samples in arrival order until one belongs to the next slice.
            t = car["t"]
            slice_end = t[0] + (i + 1) * TICK_S
            lo = car["pos"]
            while car["pos"] < len(t) and t[car["pos"]] < slice_end:
                car["pos"] += 1
            hi = car["pos"]
            # Same slice boundaries for the brake samples.
            bt = car["brake_t"]
            b_lo = car["brake_pos"]
            while car["brake_pos"] < len(bt) and bt[car["brake_pos"]] < slice_end:
                car["brake_pos"] += 1
            b_hi = car["brake_pos"]
            event = {
                "schema_version": 1,
                "event_id": f"{run_id}-{vehicle_id}-{i}",
                "run_id": run_id,
                "vehicle_id": vehicle_id,
                "event_time": event_time,
                "speed_mps": round(float(car["speed"][lo:hi].mean()), 3),
            }
            # Pressed at ANY point in the slice: a short tap still counts. No brake samples in this
            # slice -> leave the field out ("unknown"), rather than guess false.
            if b_hi > b_lo:
                event["brake_pressed"] = bool(car["brake"][b_lo:b_hi].max())
            validator.validate(event)  # stops with an error if the event breaks the schema
            producer.produce(TOPIC, key=vehicle_id, value=json.dumps(event), on_delivery=on_delivery)

        producer.poll(0)  # let Kafka report back on earlier messages
        if (i + 1) % 50 == 0:
            # queued = messages handed to the client but not yet confirmed by Kafka
            print(f"  {(i + 1) * TICK_S:4.0f} s  stored={sent}  failed={failed}  queued={len(producer)}")

        # Sleep only for what is left of this 0.1 s, measured from the start, so delays never add up.
        next_tick = start_clock + (i + 1) * TICK_S
        time.sleep(max(0.0, next_tick - time.monotonic()))
except KeyboardInterrupt:
    print("stopping early (Ctrl+C)")
finally:
    unconfirmed = producer.flush(10)  # wait for the last replies before exiting
    print(f"done: {sent} stored, {failed} failed, {unconfirmed} unconfirmed")
    if failed or unconfirmed:
        sys.exit(1)  # a non-zero exit code tells whatever started us that data was lost
