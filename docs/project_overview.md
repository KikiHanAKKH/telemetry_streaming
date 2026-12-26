# Project overview: vehicle telemetry streaming pipeline

Replays real car sensor recordings as if a fleet were driving right now, streams them through Kafka,
and processes them with Spark to detect driving events (hard braking) and fleet metrics.

## Pipeline map

```
data/fleet/*.npz ──► producer.py ──► Kafka (3 brokers, topic vehicle-telemetry, 12 partitions)
   (recordings)      (acts as cars)            │
                                               ▼
                                   Spark Structured Streaming
                                   ├─ ingest.py        raw + parsed layers (Iceberg on S3)   [step 3b: built, prints only]
                                   │                   bad rows → Kafka topic vehicle-telemetry-dlq
                                   └─ detect_events.py hard braking                          [planned]
                                               │
                                               ▼
                                   Postgres (event history, metrics) + Redis (latest state per car) [planned]
                                               │
                                               ▼
                                   Prometheus + Grafana                                      [planned]
```

Status: producer ✅ · Kafka (3 brokers) ✅ · Spark reading from Kafka ✅ (step 3a) · `ingest.py` parsing, checks, DLQ split and drift detection ✅ (step 3b, section 4; outputs printed, not yet written) · everything after that is planned.

---

## 1. The data, in three layers

### Layer 1: the original source

The recordings come from comma.ai's public **commaCarSegments** dataset (Toyota RAV4 drives). Each
recording is a log of the car's **CAN bus**, the internal network a car's computers use to talk to
each other. A log holds millions of tiny 8-byte messages. Each message has:

- an **address**: which component sent it (speed sensor, brake pedal, radar, ...)
- **data bytes**: values packed into bits

`scripts/prepare_fleet_data.py` reads these logs and keeps 4 signals. It decodes each one by
reading specific bits and scaling them. For example, speed is 16 bits starting at bit 47,
× 0.01 gives km/h, ÷ 3.6 gives m/s.

### Layer 2: `data/fleet/` on disk (gitignored, rebuilt with the prepare script)

- `manifest.csv` maps each fake car to the recording it came from:
  `car_001,00261c4594824c45/00000360--48726b7b3b/10,ok`.
  Each 1-minute recording becomes one car, giving **298 cars**.
- `car_001.npz` … `car_298.npz` each hold **4 independent signals**. Every signal has its **own
  timestamp array**, because each sensor reports at its own rate:

| Signal | Arrays | Rate (car_001) | Values |
|---|---|---|---|
| Speed | `speed_t`, `speed` | ~39 / s | m/s |
| Brake pedal | `brake_t`, `brake` | ~39 / s | 0 or 1 (pressed or not; not how hard) |
| Cruise control | `cruise_t`, `cruise` | ~31 / s | 0 or 1 |
| Car ahead (radar) | `lead_t`, `lead_dist`, `lead_rel` | ~20 / s | metres to the car ahead; its speed relative to us (negative = closing). **NaN = no car ahead** |

All `_t` arrays are seconds since the start of that recording (0.0 → ~60.0).

Real-world issues this data shows:

- **Different rates, irregular timing.** The sensors don't share a clock, so someone must decide how
  to put them on one timeline. The producer resamples to a fixed 10 Hz.
- **NaN means different things.** In `lead_dist`, NaN is valid ("nobody ahead"). In speed, a NaN is
  a gap in the data. The schema rejects NaN speed.

### Layer 3: what the producer sends to Kafka

So far, **only speed** is used. Instead of the ~39 raw readings per second, the producer cuts time
into **0.1 s slices** and sends **one averaged speed per slice**: 10 events per second per car,
~600 events per car per minute.

Example: car_001's first slice has 4 readings
(t = 0.000, 0.020, 0.050, 0.080 s; speeds 22.125, 22.133, 22.114, 22.067), which average to 22.11:

```json
{
  "schema_version": 1,
  "event_id": "20261222T101500123456-car_001-0",
  "run_id": "20261222T101500123456",
  "vehicle_id": "car_001",
  "event_time": "2026-12-22T10:15:00.123+00:00",
  "speed_mps": 22.11
}
```

Trade-offs of averaging:

- **Gained:** about 4× fewer messages (less network and storage), sensor noise smoothed out (fewer
  false hard-braking alerts), and a steady rate that is easy downstream.
- **Lost:** fine detail. The sharpest instant of a hard brake gets blurred into its slice.

Not used yet: `brake`, `cruise`, `lead`. They would make event detection more trustworthy.
Speed can drop **without** hard braking (lifting off the gas, going uphill, cruise control
slowing down, a sensor glitch, or a collision where the pedal is never touched). The rule
"speed falls fast **and** `brake == 1`" is stronger, and `lead` explains *why* (a car ahead
closing in means a near-miss).

---

## 2. Repository map

| Path | Kind | What it does |
|---|---|---|
| `data/` | data (gitignored) | Per-car `.npz` recordings + `manifest.csv`. Not on GitHub; rebuild with the prepare script. |
| `schemas/telemetry_event.json` | shared contract | The rules every event must follow: required fields, types, ranges (`speed_mps` 0–100, `vehicle_id` like `car_123`). The producer checks each event against it. `schema_version` lets readers tell old formats from new ones if the format ever changes. Top-level because producer and Spark both depend on it. |
| `scripts/prepare_fleet_data.py` | one-time setup | Decodes the raw CAN logs into `data/fleet/`. Not part of the live pipeline. |
| `infrastructure/docker-compose.yml` | infrastructure | Describes the whole local cluster: 3 Kafka brokers + Spark, their ports, disk volumes, memory limits, startup order (Spark waits for healthy brokers), and the environment variables. Spark finds Kafka through `KAFKA_BOOTSTRAP_SERVERS` and the shared Docker network. |
| `infrastructure/kafka/create_topic.sh` | infrastructure | Creates `vehicle-telemetry`: 12 partitions, 3 copies, `min.insync.replicas=2`, kept 1 day. The topic's settings are design decisions, so they live in a file instead of being typed by hand. |
| `infrastructure/spark/Dockerfile` | infrastructure | Builds the Spark image: official `apache/spark:4.1.4-python3` + the Kafka connector library, downloaded at build time so the container starts fast. |
| `infrastructure/spark/conf/spark-defaults.conf` | infrastructure | Spark settings: which library to load (the Kafka connector), where to cache it, UTC time. |
| `src/producer/producer.py` | pipeline code | Acts as the cars: replays recordings into Kafka in real time. See section 3. |
| `src/spark_jobs/ingest.py` | pipeline code (step 3b) | Kafka → raw rows + parsed rows + DLQ rows. See section 4. |
| `delete/` | parked files (gitignored) | Files kept locally but no longer in git. Holds `send_bad_messages.py`, the step 3b test tool. (`read_kafka.py`, the step 3a dev tool, was deleted; it is in git history.) |
| `docs/project_overview.md` | documentation | This file. |
| `.gitignore` | repo config | What git never uploads: `.venv/`, `data/`, `.env`, checkpoints, caches. |
| `.gitattributes` | repo config | Consistent line endings across operating systems. |

Infrastructure and pipeline code are kept apart on purpose. Moving to AWS changes
`infrastructure/` (compose → Terraform + managed services) while `src/` barely changes, because
addresses come from environment variables, not from the code.

---

## 3. What `producer.py` does, step by step

### Step 1: Setup
- Fixed settings: topic `vehicle-telemetry`, `TICK_S = 0.1`.
- Paths are built from the file's own location (`Path(__file__).resolve().parents[2]` = project
  root), so it runs from any folder.
- Kafka address: `KAFKA_BOOTSTRAP_SERVERS` from the environment, defaulting to the 3 local
  brokers. Listing all 3 means startup works even if one is down.
- Loads the schema once into a validator.
- Creates the Kafka client:
  - `acks=all`: a message counts as stored only after enough copies exist (with
    `min.insync.replicas=2`, at least 2 brokers have it).
  - `enable.idempotence=True`: if the client resends after a lost reply, Kafka recognises and
    drops the duplicate.

### Step 2: Delivery bookkeeping
`produce()` does **not** send immediately. It puts the message in the client's local queue and
returns. The client sends in the background, and Kafka's reply triggers `on_delivery` once per
message, which counts `sent` or `failed`. Only failures are printed. Printing every message at
thousands per second would flood the terminal and slow the producer.

### Step 3: Load the cars
For `car_001 … car_N`: load `speed_t` and `speed`, compute the number of 0.1 s slices (~600), and
set a cursor `pos = 0`. All files are read **before** sending starts, so disk reads never disturb
the 10-per-second rhythm.

### Step 4: Start the run
- `start_time`: the wall clock (UTC), used for `event_time`.
- `run_id`: a timestamp, unique per run, so event IDs never collide across runs.
- `start_clock`: `time.monotonic()`, a clock that never jumps (it isn't affected by clock
  corrections), used only for pacing.

### Step 5: The main loop (one pass = 0.1 s of driving for every car)
1. `event_time = start_time + i × 0.1 s`, shared by every car in this tick.
2. **Cursor.** For each car, walk forward through its readings until one belongs to the next
   slice. Readings `lo:hi` are this slice's ~4 samples. It never looks back and never searches,
   just like reading a stream.
3. **Average:** `speed_mps = mean(speed[lo:hi])`, rounded to 3 decimals. If a slice has no
   readings (`lo == hi`), this is NaN. Known and shelved until the Grafana step (car_112).
4. **Build the event.** Six fields. `event_id = <run_id>-<vehicle_id>-<tick>` is unique, so
   downstream code can safely drop duplicates.
5. **Validate.** A bad event stops the producer *before* it reaches Kafka.
6. **Send** with `key=vehicle_id`. Kafka places it on partition `hash(key) % 12`, so all of one
   car's events land on one partition, **in order**.
7. `poll(0)` lets the client run pending `on_delivery` callbacks. Every 50 ticks (5 s) it prints
   `stored / failed / queued`.
8. **Pacing.** Sleep until `start_clock + (i+1) × 0.1`, measured from the start rather than
   "0.1 s from now", so small delays never pile up into drift.

### Step 6: Shutdown
On normal finish or Ctrl+C, `flush(10)` waits up to 10 s for the remaining replies and returns how
many are still unconfirmed. It prints `stored / failed / unconfirmed`, and exits with code 1 if
anything failed or is unconfirmed, so whatever launched it knows data may be missing.

### What it survives
Tested: with Kafka stopped for ~30 s mid-run, `stored` froze and `queued` grew. After restart, the
queue drained: 599/599 stored, 0 failed. Messages wait in the local queue for up to
`message.timeout.ms` (5 min) before counting as failed.

### Known limits (shelved)
- Speed only; brake, cruise and radar not sent yet.
- NaN speed in empty slices.
- One process tops out around 2,800 cars (~36 µs per message, mostly schema validation). Scaling
  plan: shard cars across processes, batching (`linger.ms`), lz4 compression.
- No store-and-forward: if the producer itself crashes, queued messages are lost.

---

## 4. Step 3b plan: `ingest.py`

**Goal:** turn Kafka's raw bytes into typed, trusted rows, and send everything that fails the checks to a
dead-letter queue (DLQ) instead of losing it or crashing the stream.

```
Kafka bytes ─► ingest.py ─┬─► raw rows     exact copy, never altered          → Iceberg on S3 (step 3d)
                          ├─► parsed rows  typed columns, passed every check  → Iceberg on S3 (step 3d),
                          │                                                     read by detect_events.py (3e)
                          └─► DLQ rows     failed a check + the reason         → Kafka topic vehicle-telemetry-dlq (3d)
```

In step 3b all three outputs are **only printed** per micro-batch, to prove the split works. Real writes
come in step 3d, after step 3c adds a checkpoint, so a restart does not write the same rows twice.

### Files

| File | Kind | Change |
|---|---|---|
| `src/spark_jobs/ingest.py` | pipeline code | New. Parsing and checking live in one reusable function; reading from Kafka is kept separate (see "One function, two ways to run it") |
| `infrastructure/kafka/create_topic.sh` | infrastructure | Add `vehicle-telemetry-dlq`: 3 partitions, 3 copies, 7-day retention |
| `infrastructure/docker-compose.yml` | infrastructure | Run `ingest.py` instead of `read_kafka.py`; mount `schemas/` into the Spark container |
| `delete/send_bad_messages.py` | dev tool, local only (not in git) | Sends one message of each bad kind, plus a drift mode, to prove each lands where it should. The producer validates, so it never sends bad data on its own |

### What `ingest.py` does, in order

1. **Read** `vehicle-telemetry` from Kafka.
2. **Raw view:** `value` cast to text, plus Kafka's `topic`, `partition`, `offset`, `timestamp`. No parsing,
   so nothing can fail here. This is the copy to reprocess from if parsing ever has a bug.
3. **Parse** with `from_json(value, schema)`. The Spark schema (a `StructType`) is **built from
   `schemas/telemetry_event.json`**, so the schema is written down in exactly one place.
4. **Check** each row. Checks run in order; the first one failed becomes `error_reason`:

| Order | Check | Catches | `error_reason` |
|---|---|---|---|
| 1 | Is it JSON? | `from_json` returned null (it never raises an error on bad JSON) | `invalid_json` |
| 2 | Required fields present? | e.g. `vehicle_id` or `speed_mps` missing, or renamed | `missing_field` |
| 3 | Known version? | `schema_version` is not 1 | `unsupported_schema_version` |
| 4 | Valid time? | `event_time` does not convert to a timestamp | `bad_event_time` |
| 5 | Speed a real number? | wrong type (e.g. `"fast"`) or NaN: usually a producer bug | `bad_speed` |
| 6 | Speed possible? | outside the schema's hard limit, 0–100 m/s (e.g. the 182 m/s "all bits on" sensor glitch): usually a sensor problem | `speed_out_of_range` |
| 7 | Catch-all | a rule came out null instead of true or false (in Spark SQL `null != 1` is null, and `when()` treats null like false), so the row matched nothing | `unknown` |

   **Limits come from the schema file, in two tiers.** Hard limit (`minimum`/`maximum`, 0–100 m/s) =
   physically impossible → DLQ. Soft limit (`x-soft-maximum`, 55 m/s, about a RAV4's top speed) = possible
   but suspicious → the row is kept and tagged in a `quality_flags` column (`["speed_suspicious"]`) and
   counted. JSON Schema validators ignore `x-` keywords, so the producer enforces only the hard limit.

   `unknown` "should never happen". If it ever appears, the checks have a gap, so it gets an alert.
5. **Split** into parsed rows (no reason) and DLQ rows (reason, original raw text, partition, offset,
   time of failure).
6. **Add lineage columns** to parsed rows: `kafka_partition`, `kafka_offset`, `kafka_timestamp`,
   `ingest_time`. `kafka_timestamp − event_time` measures end-to-end delay, a Grafana metric later.
7. **Detect schema drift** (below).
8. **One `foreachBatch`** handles all outputs, with `persist()` so each batch is read from Kafka once
   instead of once per output.

### Two Spark details

- **NaN.** Spark's JSON reader accepts `NaN` and turns it into a real NaN number. Spark then treats NaN
  as **larger than every number**, so `speed_mps <= 100` is false and the row goes to the DLQ. Python's
  jsonschema let it through, because there every comparison with NaN is false. This is why the data is
  validated at both ends.
- **Strict SQL mode (ANSI) is on by default in Spark 4.** Turning the text `"banana"` into a timestamp
  used to quietly give null; in Spark 4 it raises an error and stops the job. In a stream, one bad
  message would then crash the job on every restart (a poison pill). So `ingest.py` uses the `try_`
  functions (`try_to_timestamp`, `try_cast`): "try to convert; if you can't, give null". The null fails
  a check and the row goes to the DLQ, while the stream keeps running.

### The DLQ topic

`vehicle-telemetry-dlq` is a normal Kafka topic, stored on the same broker disks
(`kafka-1-data` … `kafka-3-data`) with 3 copies. It differs from the main topic in two settings:

- **Retention 7 days instead of 1:** a human has to notice, investigate and fix a problem before Kafka
  deletes the evidence. A Friday-night failure must survive until Monday.
- **3 partitions instead of 12:** bad data should be rare, so it needs little parallelism.

After a code fix, a small job can replay the DLQ into the pipeline. The DLQ's growth rate gets an alert,
because the 7-day window is the deadline for fixing whatever broke.

### Schema handling: how production does it

The schema is the contract between teams. It is written down in **one** place and everything else is
derived from it:

1. **One home:** at large companies a **Schema Registry** (Confluent Schema Registry, AWS Glue Schema
   Registry) stores every version of every topic's schema. Smaller teams keep it in git, as this project
   does in `schemas/`.
2. **Producer uses it on write.** With Avro or Protobuf each message starts with a small schema ID.
3. **Consumer uses it on read:** it looks up that exact schema by ID. No one copies field lists by hand.
4. **Changes are reviewed:** the registry refuses a new version that would break existing readers.
5. **Code is generated from the schema**, so it can never disagree with it.

This project does the small version of 1, 3 and 5: the producer validates against the JSON Schema file
and Spark builds its `StructType` from the same file.

**Why not Avro or Protobuf here:** JSON repeats every field name and stores numbers as text, so binary
formats are often 2–5× smaller. Their safety comes from the schema being enforced on write and changes
being checked by the registry, not from being binary. JSON stays for this project because it is
readable while learning.

### Schema drift policy

Schema drift = the shape or meaning of the data changes over time (new firmware, another team's change,
a bug).

| Change | Example | What `ingest.py` does |
|---|---|---|
| Add a field | `"brake": 1` appears | Accept, ignore it in parsed rows (raw keeps it), **alert "schema changed"**, keep running |
| Remove an optional field | (all fields are required today) | Accept as null, **alert**, keep running |
| Remove a required field | `vehicle_id` gone | DLQ, `missing_field` |
| Rename | `speed_mps` → `speed` | DLQ (`speed_mps` is missing; `speed` is ignored) |
| Change nesting | `speed_mps` moves into `"signals": {…}` | DLQ, same as a rename |
| Widen a type | `22` → `22.11` | Fine: JSON doesn't separate int from float; read as a double |
| Narrow or change a type | `22.11` → `"22.11"` | Can't convert → null → DLQ, `bad_speed` |
| Change the meaning | same field, now mph | **Passes every check.** Known risk; caught by the fleet average speed alert (Grafana step) |

Vocabulary:

- **Backward compatible:** new readers can read old data (e.g. a new optional field with a default).
- **Forward compatible:** old readers can read new data (e.g. a new field old readers ignore, as ours do).
- **Full:** both. A Schema Registry can enforce the chosen mode.

**Incident playbook for a rename (or nesting change):**

1. Messages pile up in the DLQ with `missing_field`; the DLQ growth alert fires.
2. Inspect the DLQ: the field was renamed.
3. Change `ingest.py` to accept both names and map them to **one internal name**:
   `speed_mps = coalesce(speed_mps, speed)`. The parsed table keeps a stable `speed_mps`, so
   `detect_events`, Postgres and Grafana never notice. The ingest layer acts as a translator.
4. Replay the DLQ topic through the fixed `ingest.py`. Must happen within the DLQ's 7-day retention.

**The planned way (no incident):** the producer team writes both fields, consumers switch to the new
one, then the old field is removed. A true breaking change bumps `schema_version` or uses a new topic.

**Iceberg (step 3d) and drift:** Iceberg supports adding, dropping and renaming columns and widening
types (int → long, float → double) as metadata-only changes, without rewriting old files. Renames are
safe because Iceberg tracks columns by an internal ID, not by name.

### Schema drift alert

An alert has two parts: **detecting** the change and **telling someone**.

- **Detecting (step 3b):** list each message's actual keys (`json_object_keys`) and compare them with the
  schema's fields. Keys not in the schema = added field; optional schema fields missing = removed field.
  Reported **once per field per batch**, not once per message (10,000 cars would otherwise produce
  100,000 alerts a second, and people learn to ignore them). Each report has:
  - the **field name**: what changed
  - **how many messages** had it in the batch: one test message or the whole fleet
  - **one example partition and offset**: to find and inspect that exact raw message
- **Telling someone:**
  - Step 3b: printed in the Spark log, e.g.
    `SCHEMA CHANGE: new field "brake" in 412 messages (batch 37, e.g. partition 3 offset 9120)`.
    This proves detection works, but nobody reads logs all day, so it is not a real alert yet.
  - Step 5: a Prometheus counter such as `schema_unknown_field_total{field="brake"}`, collected every
    15 s, with a Grafana alert rule ("went up in the last 5 minutes → notify on Slack or email").

### One function, two ways to run it

The parse-and-check logic is one function: DataFrame in, parsed rows + DLQ rows out.

- **Streaming:** the function runs on each micro-batch from Kafka.
- **Backfill:** the same function runs on `spark.read` of the raw Iceberg table, for the days needed.
  Spark uses the same DataFrame API for batch and streaming, so this is the same code with a different
  input, not a one-off script.

| Situation | Reprocess with |
|---|---|
| Messages **failed** a check, and the code is now fixed | Replay the DLQ topic |
| Messages **passed** but need reprocessing (a new field was added to the schema, logic changed) | Backfill from the raw table |

Valid messages never go to the DLQ, even for reprocessing. The DLQ means "broken, a human must look";
filling it with harmless rows buries real failures and makes its alert useless.

### Replayed data is late data

Example: a rename at 10:00 sends everything to the DLQ until a fix and replay at 14:00.

- **Stored tables:** the replay fills the parsed table for 10:00–14:00. History is complete.
- **Live alerts are lost** for that window. The live `detect_events` job's watermark is already near
  14:00, so replayed events with `event_time` 10:00–13:58 count as too late and are dropped. A 4-hour-old
  "car braked hard" alert would be useless anyway.
- **Counts are fixed by a batch rerun:** the same hard-braking logic runs as a batch job over the parsed
  table for 10:00–14:00. Batch has no watermark, so it counts everything.

This is the common design: a live path that is fast but drops late data, plus a batch path that is slow
but complete.

### How 3b was tested

All tests passed on 2026-12-26 (3 brokers, Spark 4.1.4, `local[4]`).

| Test | Result |
|---|---|
| Producer, 3 cars, 60 s | 1,797 raw = 1,797 parsed + 0 DLQ, across batches 1–13. `event_time` parsed as a timestamp |
| 10 bad messages (`--mode bad`) | All in the DLQ with the expected reason: `invalid_json` ×3, `missing_field`, `unsupported_schema_version`, `bad_event_time`, `bad_speed` ×2, `speed_out_of_range`. Speed 60 → parsed with `[speed_suspicious]`. The stream never crashed |
| Bad messages mixed into a live run | Batch 17: 160 raw = 151 parsed + 9 DLQ. Good rows in the same batch were unaffected |
| Drift (`--mode drift`) | Added `brake` → parsed + `SCHEMA CHANGE: new field "brake"`. Rename `speed_mps` → `speed` → DLQ `missing_field` + `SCHEMA CHANGE: new field "speed"`. mph (49.21) → parsed as valid: the known risk |

Finding: `json.dumps` writes a bare `NaN`, which is not valid JSON, so the strict JSON check
(`json_object_keys`) marks it `invalid_json` before the speed rule runs. NaN sent as text (`"NaN"`) is valid
JSON and is caught by `isnan` as `bad_speed`.

Measured delays: `event_time` → `kafka_timestamp` about 2–5 ms (the producer's own loop; Kafka's
timestamp is set by the producer client when `produce()` is called). `kafka_timestamp` → `ingest_time`
about 5–6 s (waiting for the next 5-second micro-batch).

---

## 5. How to run

From the project root:

```sh
cd infrastructure && docker compose up -d kafka-1 kafka-2 kafka-3 && cd ..   # start Kafka
sh infrastructure/kafka/create_topic.sh                                      # once
.venv/bin/python src/producer/producer.py --cars 3                           # send 3 cars for ~60 s
cd infrastructure && docker compose up -d spark && docker logs -f spark      # watch Spark read it
```

Test `ingest.py` with bad and changed messages: `.venv/bin/python delete/send_bad_messages.py` (local only).

Spark UI: http://localhost:4040
