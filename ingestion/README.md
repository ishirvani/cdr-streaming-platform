# Ingestion — member 1

ING-02, ING-04, ING-05. Manifest/SHA-256 verification, gzip producer, replay, raw archive and delivery counters.
# Stage 1: Data Infrastructure and Kafka Ingestion. A step-by-step guide
Stage 1 covers this part of the pipeline:

```
 data files ──► Python Producer ──► Kafka   ──►  (Stage 2: Spark Structured Streaming)
 (gz/csv)       rate-limited,       topics      reads with isolation.level=read_committed
                keyed by cell_id    + archive
```

Requirements from the project PDF, section 1 (Ingestion), and where each one is met:

| Requirement (PDF) | Where it is met |
|---|---|
| Producer reads from file at a **configurable rate** | `producer.py --rate` (TokenBucket class) |
| Messages **partitioned by `cell_id`** in Kafka | Message key = `cell_id`, murmur2 partitioner |
| Document **Topic, Consumer Group, Offset, Restart behaviour** | Steps 7, 9 and 10 of this guide |
| **Keep all raw data for Replay** | 7-day topic retention + `archive/raw/` read-only copy |
| Count of 1M records and SHA-256 match the Manifest (acceptance test) | Step 3 + `verify_topics.py` |
| Fixture must not enter the main KPIs | Separate `telecom.fixture.*` topics |
| dev and standard must never be merged | Separate topics per dataset |
| Docker + Compose with health check, volume, pinned version | `docker-compose.yml` |
| Bash scripts with exit status control | `scripts/*.sh` (`set -Eeuo pipefail`, numbered exit codes) |
| Database/broker port must not be public | Port bound to `127.0.0.1` only |

---

## Final project layout

```
/home/admin/cdr-streaming-platform/ingestion/
├── docker-compose.yml        # Kafka broker (Step 4)
├── requirements.txt          # Python dependency, pinned (Step 5)
├── .gitignore                # keeps big files and secrets out of git (Step 2)
├── data/                     # dataset from the zip (Step 1)
│   ├── dev/        (10,000 CDR, 20 cells)
│   ├── standard/   (1,000,000 CDR, 200 cells)
│   ├── verify_integrity.py, generate.py, DATA_README.txt
├── ingestion/
│   ├── config.py             # topic names, paths, settings (Step 6)
│   ├── producer.py           # the producer (Step 8)
│   └── verify_topics.py      # checks what's really in Kafka (Step 9)
├── scripts/
│   ├── create_topics.sh      # creates topics (Step 7)
│   ├── archive_raw.sh        # raw archive for replay (Step 3)
│   └── run_ingestion.sh      # runs everything in one command (Step 11)
├── archive/raw/{dev,standard}/   # read-only raw copy + SHA256SUMS
└── logs/
    ├── producer_runs.jsonl   # one JSON report per producer run
    └── verify_<dataset>.json # verification report
```

---

## Operational safety — shared server

Run commands from the ingestion directory. Coordinate any publishing or broker changes with the project owner. Do not delete Kafka volumes, topics or producer checkpoints, reset application consumer groups, or use `--from-scratch` on the shared broker. Crash tests require a separate disposable broker/VM with independent storage, ports, container names and checkpoints; a different Compose project name alone is not sufficient with the fixed container name and port in this repository. No server reset is required to review this guide.

## Step 0: Check the machine

**Goal:** know which tools and how much CPU/RAM you have before choosing settings.

```bash
python3 --version          # need 3.10+ (we have 3.12.3)
docker compose version     # need Compose v2 (we have 2.40.3+ds1-0ubuntu1~24.04.1)
nproc                      # CPU cores (we have 4)
free -h                    # RAM (15 GiB total)
df -h /home/admin/cdr-streaming-platform/ingestion/      # disk space
docker ps                  # what's already running (cdr-api-dev on 8081,cdr-api on 8080)
```

**Why it matters:** the documented lab configuration uses a 768 MiB Kafka heap (Step 4) and a single broker. Total process memory includes off-heap memory; measure it rather than treating heap size as total usage. The PDF says the node count doesn't affect the grade; correctness does.

---

## Step 1: Extract the dataset

Look at the data:

```bash
cat data/dev/MANIFEST.json                  # expected row counts + SHA-256 of every file
cat data/dev/quality_fixture.jsonl          # the 5 test records
head -5 data/dev/cell_inventory.csv         # CSV header + rows
zcat data/dev/cdr.jsonl.gz | head -3        # zcat = cat for .gz files, no unpacking to disk
zcat data/dev/telemetry_optional.csv.gz | head -3
```

What we learned:

* CDR = JSON Lines: one JSON object per line, with `event_id, subscriber_id, cell_id, start_ts, end_ts, outcome, schema_version`.
* `cell_id` looks like `CELL0001` (a string, not a number as in the PDF example).
* The fixture has 5 lines: 1 good, 1 exact duplicate (`C000000001` twice), and 3 bad ones
  (`BAD1` unknown cell, `BAD2` start after end, `BAD3` schema_version 99).
  Expected result in Stage 2: **1 valid, 1 duplicate, 3 rejected.**

---

## Step 2: `.gitignore`. Keep big files and secrets out of git

The PDF says: *"Large files and Secrets must not be in Git."*

```gitignore
data/dev/            # 200 KB to 22 MB dataset files
data/standard/
generated_*/         # output of generate.py
*.gz  *.zip  *.parquet
.venv/  __pycache__/  *.pyc  state/  logs/  out/   # local state, rebuildable
.env  *.env  !*.env.example  secrets/  *.pem  *.key   # secrets; `!` = re-include the example file
```

---

## Step 3: Verify integrity and archive the raw data

### 3a. Integrity (acceptance test: "SHA-256 of files matches the Manifest")

```bash
cd /home/admin/cdr-streaming-platform/ingestion/data
python3 -I verify_integrity.py dev
python3 -I verify_integrity.py standard
cd ..
```

### 3b. `scripts/archive_raw.sh`. Verify and archive raw telecom data for replay

The PDF says *"keep all raw data for Replay"*. Kafka keeps the data for 7 days; this
archive keeps a copy that a mistake on the topic can't touch.

```bash
./scripts/archive_raw.sh dev
./scripts/archive_raw.sh standard
```
1. Select the dataset — Takes dev or standard as an argument and keeps their archives separate.
2. Verify the source files — Checks their SHA-256 fingerprints against MANIFEST.json. If verification fails, the script stops before copying.
3. Archive the files — Copies them to archive/raw/<dataset>/ by default. It skips identical files and replaces changed files using a temporary copy.
4. Protect and check the archive — Marks archived files read-only to reduce accidental edits and writes SHA256SUMS so you can check them later.

Purpose: Keep the original input available after Kafka’s 7-day retention window. The script prepares for replay; it does not send records back to Kafka.

---

## Step 4: `docker-compose.yml`. The Kafka broker

```bash
sudo docker pull docker.arvancloud.ir/apache/kafka:3.9.1     # download the image once (took a few minutes here)
sudo docker tag docker.arvancloud.ir/apache/kafka:3.9.1 apache/kafka:3.9.1
sudo docker compose up -d               # start it in the background (-d = detached)
sudo docker inspect -f '{{.State.Health.Status}}' telecom-kafka   # starting -> healthy
sudo docker logs --tail 30 telecom-kafka                          # look for "Kafka Server started"
```

The file, line by line:

```yaml
name: telecom-monitoring
```
Compose project name, used as a prefix for the network (`telecom-monitoring_default`).

```yaml
services:
  kafka:
    image: apache/kafka:3.9.1
```
The official Apache image, **pinned to an exact version**. The PDF requires a "fixed version". Never use `latest`, because it changes under you.

```yaml
    container_name: telecom-kafka
    restart: unless-stopped
```
A fixed name for `docker exec`. The broker restarts on its own after a crash or reboot, unless you stopped it yourself.

```yaml
    ports:
      - "127.0.0.1:9092:9092"
```
**Security:** `host_ip:host_port:container_port`. Binding to `127.0.0.1` means only this
machine can connect. Writing just `"9092:9092"` would open it on every network interface.
The PDF says ports must not be public.

```yaml
      CLUSTER_ID: "TelecomCapstone01Kraft"
      KAFKA_NODE_ID: "1"
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka:29093"
```
**KRaft mode**: Kafka manages its own metadata, so no ZooKeeper container is needed.
This single node is both *broker* (stores data) and *controller* (manages metadata).
`1@kafka:29093` = node 1 votes, reachable at `kafka:29093`.

```yaml
      KAFKA_LISTENERS: "INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:29093"
      KAFKA_ADVERTISED_LISTENERS: "INTERNAL://kafka:19092,EXTERNAL://localhost:9092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT"
      KAFKA_INTER_BROKER_LISTENER_NAME: "INTERNAL"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
```
This is the most confusing part of Kafka networking, so explain it carefully:
* *LISTENERS* = which ports the broker **opens**.
* *ADVERTISED_LISTENERS* = which address the broker **tells clients to use**. A client first
  connects to the bootstrap address, gets this address back, and reconnects to it.
  * A program **on the host** (our Python producer) → `localhost:9092`
  * A container **in the compose network** (e.g. Spark in Stage 2) → `kafka:19092`
* If this is wrong, the client connects once and then fails with "connection refused" to an address it can't reach.

```yaml
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1"
      KAFKA_DEFAULT_REPLICATION_FACTOR: "1"
      KAFKA_MIN_INSYNC_REPLICAS: "1"
```
With one broker, every copy count must be 1. The defaults are 3, and with them
consumer groups and transactions would **never work** on a single node.

```yaml
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: "0"
```
Consumers start right away, with no 3-second wait.

```yaml
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
```
A typo in a topic name gives an **error** instead of silently creating a new topic with
the wrong partition count. The partition count decides which partition each `cell_id` goes to, so it must never be left to chance.

```yaml
      KAFKA_LOG_RETENTION_HOURS: "168"
      KAFKA_LOG_RETENTION_BYTES: "21474836480"
```
Keep data for 7 days or 20 GiB per partition. This is what makes **replay** possible.

```yaml
      KAFKA_HEAP_OPTS: "-Xmx768m -Xms768m"?
```

```yaml
    volumes:
      - kafka-data:/var/lib/kafka/data
```
A **named volume**: topic data survives `docker compose down` and container re-creation.
Volume removal destroys persisted Kafka data and checkpoints. Never remove the shared volume.

```yaml
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1"]
      interval: 15s
      timeout: 10s
      retries: 10
      start_period: 30s
```
Every 15 s, Docker asks the broker for its API versions. A success means it's
really serving requests, not just "the process is up". `start_period` = failures in the
first 30 s don't count. Our scripts wait for `healthy` before doing anything.

---

## Step 5: Python environment

```bash
cd /home/admin/cdr-streaming-platform/ingestion
python3 -m venv .venv                       # private Python environment in .venv/
.venv/bin/pip install -r requirements.txt   # requirements.txt contains: confluent-kafka==2.6.1
.venv/bin/python -c "import confluent_kafka; print(confluent_kafka.version())"
```

**Why `confluent-kafka`:** it wraps *librdkafka* (C), the fastest and most complete
Python Kafka client, and it supports **transactions**, which we need for exactly-once
publishing. The version is pinned for reproducibility.

---

## Step 6: `ingestion/config.py`. One place for all settings

```python
ROOT = Path(__file__).resolve().parent.parent
```
The project root (two levels up from this file).

```python
DATA_DIR = Path(os.environ.get("TELECOM_DATA_DIR", ROOT / "data"))
ARCHIVE_DIR = ...; LOG_DIR = ...
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
```
Every path and address can be overridden with an environment variable, for example in
Docker/Kubernetes, without changing code. This follows the "12-factor app" idea.

```python
SCHEMA_TAG = "v1"
PARTITIONS = int(os.environ.get("KAFKA_PARTITIONS", "6"))
DATASETS = ("dev", "standard")
```
With default Kafka source partitioning, six Kafka partitions normally yield six Spark input partitions per micro-batch. Actual simultaneous tasks depend on available executor cores, spark.task.cpus and scheduling; shuffle partitions are a separate setting. Benchmark rather than assuming a fixed task/core ratio. Do not change Kafka partition counts on existing topics casually: key-to-partition mapping can change.

```python
@dataclass(frozen=True)
class Source:
    name: str; filename: str; manifest_stat: str | None; has_header: bool; compacted: bool

SOURCES = {
    "cdr":       Source("cdr", "cdr.jsonl.gz", "primary_rows", False, False),
    "telemetry": Source("telemetry", "telemetry_optional.csv.gz", "telemetry_rows", True, False),
    "inventory": Source("inventory", "cell_inventory.csv", "cells", True, True),
    "fixture":   Source("fixture", "quality_fixture.jsonl", None, False, False),
}
```
A table of the 4 input files: which file it is, which MANIFEST key holds its expected row
count, whether it has a CSV header, and whether it's reference data.
`frozen=True` = the values can't be changed by accident.

```python
def topic_for(dataset, source): return f"telecom.{source}.{dataset}.{SCHEMA_TAG}"
```
**Topic naming convention:** `telecom.<source>.<dataset>.<schema>`, e.g. `telecom.cdr.dev.v1`.
* The dataset is part of the name, so **dev and standard can never mix** (PDF rule).
* `v1` lets a future `schema_version: 2` go to a new topic next to the old one.

```python
def checkpoint_topic(): return f"telecom.producer-checkpoints.{SCHEMA_TAG}"
```
Where the producer stores how far it has read (Step 8).

---

## Step 7: `scripts/create_topics.sh`. Topics

```bash
./scripts/create_topics.sh
sudo docker exec -i telecom-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
sudo docker exec -i telecom-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic telecom.cdr.standard.v1
```

Important lines:

```bash
K="sudo docker exec -i ${CONTAINER} /opt/kafka/bin"
```
We run Kafka's own CLI tools **inside the container**, so you don't need Java/Kafka on the host.

```bash
${K}/kafka-broker-api-versions.sh --bootstrap-server "${BOOTSTRAP}" >/dev/null 2>&1 \
  || fail "broker not reachable ..." 1
```
Check the broker first, and exit with **code 1** and a clear message if it's down.
`>/dev/null 2>&1` hides both normal output and errors.

```bash
create() {
  local name="$1" parts="$2" policy="$3"; shift 3
  ...
  if ${K}/kafka-topics.sh ... --describe --topic "${name}" >/dev/null 2>&1; then
     ... log "exists ..."; warn if the partition count differs; return 0
  fi
  ${K}/kafka-topics.sh ... --create --topic "${name}" --partitions "${parts}" \
      --replication-factor 1 "${cfg[@]}" >/dev/null || fail "could not create ${name}"
}
```
**Idempotent:** if the topic already exists, it reports it and moves on, so the script can run every time.
`shift 3` drops the first 3 arguments so `"$@"` holds only the extra `--config` values.
`"${cfg[@]}"` = a bash array, safely expanded with each config as its own argument.

The topics it creates:

| Topic | Partitions | cleanup.policy | Why |
|---|---|---|---|
| `telecom.cdr.{dev,standard}.v1` | 6 | delete, 7 days | main stream, replayable |
| `telecom.telemetry.{dev,standard}.v1` | 6 | delete, 7 days | optional stream |
| `telecom.inventory.{dev,standard}.v1` | 1 | **compact** | reference table: Kafka keeps the **latest row per key** (cell_id) forever |
| `telecom.fixture.{dev,standard}.v1` | 1 | delete, 1 day | **isolated** test data, never in the main KPIs |
| `telecom.producer-checkpoints.v1` | 1 | compact | producer progress, latest value per file |

---

## Step 8: `ingestion/producer.py`. The producer (the core)

```bash
.venv/bin/python ingestion/producer.py --dataset dev --source inventory
.venv/bin/python ingestion/producer.py --dataset dev --source cdr
.venv/bin/python ingestion/producer.py --dataset dev --source cdr --rate 500   # 500 msg/s
.venv/bin/python ingestion/producer.py --help
```

| Option | Meaning |
|---|---|
| `--dataset dev\|standard` | which dataset (required) |
| `--source cdr\|telemetry\|inventory\|fixture` | which file (default `cdr`) |
| `--rate N` | **configurable rate**, messages per second (0 = as fast as possible) |
| `--txn-size N` | records per Kafka transaction (default 5000) |
| `--max-records N` | stop after N records (for tests) |
| `--from-scratch` | ignore the checkpoint and republish everything. **This creates duplicates in the topic**; use only for a planned full replay into a fresh topic |

### 8.1 Design decisions (explain these first)

1. **Forward everything, change nothing.** Each line of the file is sent *as-is* as the
   message value. Even bad records are sent, because **validation and quarantine are
   Stage 2's job** (Spark). If the producer dropped them, Stage 2 could never count the "3 rejected" fixture records.
2. **Key = `cell_id`.** Kafka sends all messages with the same key to the same partition.
   So all events of one cell are in one partition, in file order.
3. **Never sort.** The file is *deliberately* out of order (PDF). Event-time windows and
   watermarks in Stage 2 handle the order, so the producer must not "fix" it.
4. **Exactly-once publishing.** A crash and restart must not lose or duplicate any record. This is done with Kafka transactions (8.4).

### 8.2 Imports and helpers

```python
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from ingestion.config import ...
```
The `sys.path` line lets the script be run directly (`python ingestion/producer.py`) and still import `ingestion.config`.

```python
def _on_signal(signum, _frame):
    global _stop; _stop = True
signal.signal(signal.SIGINT, _on_signal); signal.signal(signal.SIGTERM, _on_signal)
```
**Graceful shutdown:** Ctrl+C (SIGINT) or `docker stop`/`kill` (SIGTERM) don't kill the
program halfway. They set a flag, the current transaction finishes and commits, and then the program exits cleanly.

```python
def sha256_of(path): ... for chunk in iter(lambda: f.read(1 << 20), b""): h.update(chunk)
```
Reads the file in 1 MiB pieces (`1 << 20` = 1,048,576), so a large file never has to fit in memory.

```python
def open_lines(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rb") as f:
        for raw in f:
            line = raw.rstrip(b"\r\n")
            if line: yield line
```
* Reads `.gz` **directly as a stream**, without unpacking to disk (the PDF allows this).
* `"rb"` = bytes, so the line is sent exactly as written, with no re-encoding.
* `yield` = a *generator*: one line at a time in memory, even for 1M lines.
* Empty lines are skipped.

```python
def extract_key(line, source, header_cols):
    try:
        if header_cols is None: cell = json.loads(line).get("cell_id")          # JSON Lines
        else: cell = line.decode().split(",")[header_cols.index("cell_id")]    # CSV
    except (ValueError, AttributeError, IndexError, UnicodeDecodeError):
        cell = None
    return str(cell if cell not in (None, "") else "__unkeyed__").encode()
```
Finds `cell_id` for the key. A broken line doesn't crash the producer. It gets the key
`__unkeyed__` and is still sent, so Spark can quarantine it. The `unkeyed` count is reported.

### 8.3 Rate limiting: `TokenBucket`

```python
class TokenBucket:
    def __init__(self, rate):
        self.rate = rate; self.capacity = max(rate, 1.0); self.tokens = self.capacity
        self.last = time.monotonic()
    def take(self):
        if self.rate <= 0: return                       # unlimited
        while True:
            now = time.monotonic()
            self.tokens = min(self.capacity, self.tokens + (now - self.last) * self.rate)
            self.last = now
            if self.tokens >= 1: self.tokens -= 1; return
            time.sleep((1 - self.tokens) / self.rate)
```
Classic **token bucket**: a bucket fills with `rate` tokens per second, up to `capacity`.
Every message takes 1 token. With no token left, it sleeps exactly until the next one.
`time.monotonic()` is used because it never jumps back when the system clock changes.

### 8.4 Exactly-once: transactions + checkpoint (the most important part)

**The problem:** the producer crashes after sending 22,000 of 1,000,000 records. On restart, where should it continue?
* From line 1 → 22,000 **duplicates**.
* From a position saved in a local file → if the crash happens *between* "sent" and
  "saved", you get duplicates or **lost** records.

**The solution:** save the position **in Kafka, in the same transaction as the data**.
Kafka commits both together or neither (atomic).

```python
producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "transactional.id": f"telecom-producer-{args.dataset}-{args.source}",
    "enable.idempotence": True,
    "acks": "all",
    "partitioner": "murmur2_random",
    "compression.type": "lz4",
    "linger.ms": 20,
    "batch.size": 262144,
    "transaction.timeout.ms": 120000,
})
producer.init_transactions(30)
```

| Setting | Why |
|---|---|
| `transactional.id` | A **stable** name per (dataset, source). When a new instance starts with the same id, Kafka **fences** the old instance (it can't write anymore) and **aborts its open transaction**. |
| `enable.idempotence` | Kafka drops duplicates caused by network retries. |
| `acks: all` | A write counts as done only when every in-sync replica has it. |
| `partitioner: murmur2_random` | The **same hash as the Java client/Spark**. librdkafka's default (`consistent_random`, CRC32) would send the same `cell_id` to a *different* partition than a Java producer would. |
| `compression lz4`, `linger.ms 20`, `batch.size 256 KB` | Batch up to 20 ms of messages and compress them. Much higher throughput. |
| `transaction.timeout.ms 120 s` | If a producer dies, the broker aborts its open transaction after this time at most. |

Reading the last checkpoint at start-up (`read_checkpoint`):

```python
c = Consumer({..., "isolation.level": "read_committed", "auto.offset.reset": "earliest"})
```
It reads the whole compacted checkpoint topic and keeps the last `line` for our key.
`read_committed` means checkpoints from **aborted** transactions are invisible, so a
crashed transaction can never move the position forward. The loop also stops after 5 empty
polls, because in transactional topics the last offsets are *transaction markers*, not real messages.

```python
ckpt_key = f"{args.dataset}:{args.source}:{file_sha[:16]}"
```
The checkpoint is tied to the file's **SHA-256**. If the file changes (for example after a regenerate), the old position is not used for the new file.

```python
expected_sha = manifest["sha256"].get(src.filename)
if expected_sha and expected_sha != file_sha:
    raise SystemExit(f"checksum mismatch for {path}: refusing to publish")
```
It refuses to publish a file that doesn't match the MANIFEST.

The main loop, simplified:

```python
producer.begin_transaction()
for line in lines:
    line_no += 1
    if line_no <= start_line: continue                 # already committed earlier → skip
    bucket.take()                                       # rate limit
    producer.produce(topic, key=cell_id, value=line,
                     headers=[dataset, source_file, source_sha256, schema_tag, line_no])
    in_txn += 1
    if in_txn >= args.txn_size:                         # every 5000 records:
        commit(line_no)                                 #   checkpoint + commit_transaction
        producer.begin_transaction()                    #   start the next one
# at the end: commit leftovers, or abort an empty transaction
```

```python
def commit(line_no):
    producer.produce(checkpoint_topic(), key=ckpt_key.encode(),
                     value=json.dumps({"line": line_no, ...}).encode())
    producer.commit_transaction(60)
```
**This is the key idea:** the checkpoint message is written *inside* the transaction that
holds the last 5,000 data records. After `commit_transaction`, both exist. If it crashes before that, **neither** exists.

```python
except BufferError: producer.poll(0.5)
```
The client's local send queue is full (the producer is faster than the network), so it waits a moment and retries. This is **backpressure**.

**Headers** (metadata next to each message): `dataset`, `source_file`, `source_sha256`,
`schema_tag`, `line_no`, plus `csv_columns` for CSV. With these, a record can be traced from
**Raw to KPI** (required in the presentation): any Kafka message points back to its exact file and line.

```python
except Exception:
    if txn_open: producer.abort_transaction(30)
    raise
```
On any error, it aborts cleanly, so no half-transaction is left, and then re-raises the error so the exit code is not 0.

**The run report:** at the end, one JSON line is added to `logs/producer_runs.jsonl` with
rows read, sent, skipped, expected, SHA match, resume point, time and throughput.
This covers the *observability* requirement (input count, run status, duration).
The exit code is **1** if any delivery failed.

---

### Transaction sizing for a rate-limited demo

Member 1's updated guide (commit `edf4f1e49845709f1d5f17f4a12f42e367c17738`) explains that a transaction groups records and its checkpoint. With `read_committed`, consumers see committed data, not open or aborted transactions. At a positive rate R, N/R is an approximate fill time, excluding queueing, retries and commit overhead. With the configured 120 s transaction timeout, N <= R * 60 is a conservative starting heuristic, not a guarantee; a five-second demo target suggests N near R * 5. The default 5,000 is not a hard maximum. At rate 0 (unlimited), measure actual duration. For example, 200 records/s and 1,000 records/transaction target about five seconds plus overhead. Do not infer exact visibility latency or broker abort timing from this estimate.

## Step 9: `ingestion/verify_topics.py`. Prove what's in Kafka

```bash
.venv/bin/python ingestion/verify_topics.py --dataset dev
.venv/bin/python ingestion/verify_topics.py --dataset standard > logs/verify_standard.json
.venv/bin/python ingestion/verify_topics.py --dataset dev --sources fixture
```

It reads every topic **as Spark will** (`read_committed`) and checks:

| Check | Why |
|---|---|
| `committed_records == manifest_rows` | acceptance test: "1M records match the Manifest" |
| `keys_split_across_partitions` is empty | partitioning by `cell_id` really works |
| `duplicate_event_id_records` | no duplicates created by our crash/restart |
| `event_ids_split_across_partitions == 0` | the same event never sits in two partitions |

Memory trick: for 1M `event_id`s it stores an 8-byte **BLAKE2b hash** of each id instead of the full string. This keeps the check small on a 5 GB machine.

Exit code **0** = everything OK, **1** = something failed. Scripts can depend on it.

### Historical results reported by member 1 (not a fresh independent rerun)

| Topic | In Kafka | MANIFEST | Duplicates | Cells split | OK |
|---|---|---|---|---|---|
| telecom.inventory.dev.v1 | 20 | 20 | 0 | 0 | ✅ |
| telecom.cdr.dev.v1 | 10,000 | 10,000 | 0 | 0 | ✅ |
| telecom.telemetry.dev.v1 | 400 | 400 | 0 | 0 | ✅ |
| telecom.inventory.standard.v1 | 200 | 200 | 0 | 0 | ✅ |
| **telecom.cdr.standard.v1** | **1,000,000** | **1,000,000** | **0** | 0 | ✅ |
| telecom.telemetry.standard.v1 | 20,000 | 20,000 | 0 | 0 | ✅ |
| telecom.fixture.dev.v1 | 5 | (5 lines) | 1 (expected: `C000000001` twice) | n/a | ✅ |

The partition sizes (standard CDR: 175k / 190k / 105k / 200k / 155k / 175k) are uneven
because 200 cells hash into 6 partitions. That's normal. What matters is that every cell lives in exactly one partition.

---

## Step 10: Test restart behaviour (crash test)

### 10a. DEV crash and resume — isolated lab only

Preconditions: a disposable broker/VM, healthy Kafka, verified DEV archive, empty DEV CDR topic and no existing checkpoint for this dataset/source/file, no concurrent producer, and the correct bootstrap address. Do not clear the shared broker to satisfy these conditions. Run from the ingestion directory on the isolated VM.

```bash
bash scripts/create_topics.sh
sudo docker exec telecom-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic telecom.cdr.dev.v1
.venv/bin/python ingestion/producer.py --dataset dev --source inventory
.venv/bin/python ingestion/producer.py --dataset dev --source cdr --rate 200 --txn-size 1000 --crash-after 2500; echo "exit=$?"
```

Expected simulated exit: 3. Two transactions commit 2,000 records; the next 500 are in an uncommitted transaction (not necessarily all delivered to the broker). The next producer instance uses the same transactional ID and resolves the old open transaction; the committed checkpoint remains 2,000.

```bash
.venv/bin/python ingestion/producer.py --dataset dev --source cdr --txn-size 1000
.venv/bin/python ingestion/verify_topics.py --dataset dev --sources cdr; echo "exit=$?"
```

Member 1 reported resume_after_line=2000, sent=8000 on restart, 10,000 committed records matching the manifest, zero duplicate event IDs and no keys split across partitions. Check the actual JSON fields and exit status; the verifier alone does not establish every end-to-end property. A normal rerun against the same intact, fully committed input should send zero records. This is not a fresh test performed by the documentation reviewer.

### 10b. Standard — preserve historical evidence

The earlier README recorded the following Standard crash/recovery run. It is member-reported historical evidence, not an independently repeated Standard acceptance test. The crash hook counts records sent in the current invocation, not the absolute source line.

Historical run:

| Run | Resumed after line | Result |
|---|---|---|
| test 1, `--crash-after 20000` | 0 | 20,000 is on a transaction boundary, so it committed cleanly (lines 1–20,000) |
| test 2, `--crash-after 22000` | 20,000 | committed 20,001–40,000, then **crashed with 2,000 records in an open transaction** |
| restart | **40,000** | the 2,000 uncommitted records were **aborted** (invisible). Sent 960,000 more, up to line 1,000,000 |
| verify | | **1,000,000 records, 0 duplicates** ✅ |

The restart ran 960,000 records in 170 s, about **5,644 msg/s** on 2 CPUs. That number is a useful benchmark data point.


The later member report also records Standard CDR producer sent=1,000,000 with delivery_errors=0 and matching SHA-256; this is producer evidence, not proof of the complete Kafka-to-Spark-to-ClickHouse-to-API path. Independent Standard readback/recovery and end-to-end acceptance remain open.

### 10c. Consumer Group, Offset, Restart and Replay

Use a dedicated demo group only, never a Spark/application group. The following is for the isolated DEV lab after the 10,000-record verification. Start with a new demo group; ensure it has no active consumers before offset reset.

```bash
K="sudo docker exec -i telecom-kafka /opt/kafka/bin"; B="--bootstrap-server localhost:9092"
G="noc-ingest-demo-$(date +%s)"

$K/kafka-console-consumer.sh $B --topic telecom.cdr.dev.v1 --group "$G" \
   --from-beginning --max-messages 4000 --isolation-level read_committed --timeout-ms 20000 >/dev/null
$K/kafka-consumer-groups.sh $B --describe --group "$G"

# Resume the same demo group; inspect actual committed offsets and output.
$K/kafka-console-consumer.sh $B --topic telecom.cdr.dev.v1 --group "$G" \
   --isolation-level read_committed --timeout-ms 20000 | wc -l
$K/kafka-consumer-groups.sh $B --describe --group "$G"

# Only when the demo group is inactive: preview, then explicitly reset it.
$K/kafka-consumer-groups.sh $B --group "$G" --topic telecom.cdr.dev.v1 \
   --reset-offsets --to-earliest --dry-run
$K/kafka-consumer-groups.sh $B --group "$G" --topic telecom.cdr.dev.v1 \
   --reset-offsets --to-earliest --execute
$K/kafka-console-consumer.sh $B --topic telecom.cdr.dev.v1 --group "$G" \
   --isolation-level read_committed --timeout-ms 20000 | wc -l
```

Expected logical replay count: 10,000 if the entire verified dataset is retained. A consumer restart resumes from committed offsets; auto-commit timing can cause re-delivery, so do not claim exactly-once consumer processing from this demonstration. Compare actual event IDs, counts, per-partition offsets and exit status (a console timeout may be expected). Member 1's later evidence shows 10,000 output lines versus a console summary of 10,008; this discrepancy requires raw-output/offset reconciliation and is not silently resolved here.

* Offset: position in a partition; committed group offset is the next position to consume.
* LAG: LOG-END-OFFSET minus CURRENT-OFFSET, an offset distance, not necessarily a count of readable records. Transaction markers and aborted records occupy offsets; open transactions may restrict visibility. A snapshot with nonzero lag does not establish sustained lag or loss.
* Replay: reread retained records using a dedicated group or isolated checkpoint; retention is bounded by time and size.
* Spark Structured Streaming uses its own checkpointLocation. Restart with the same checkpoint; intentional replay uses a new isolated checkpoint and startingOffsets=earliest, with a safe sink/replay plan. Set kafka.isolation.level=read_committed. Resetting a console consumer group does not reset Spark.

---

## Step 11: `scripts/run_ingestion.sh`. Everything in one command (the last step, done manually)

Run the following only on an authorized deployment; use the existing healthy broker without restarting it unnecessarily.

### 11a. Do every step by hand (good for learning)

```bash
cd /home/admin/cdr-streaming-platform/ingestion
```
```bash
sudo docker compose up -d kafka
```
```bash
sudo docker inspect -f '{{.State.Health.Status}}' telecom-kafka
```
(Repeat until it prints `healthy`.)
```bash
./scripts/create_topics.sh
```
```bash
./scripts/archive_raw.sh standard
```
```bash
.venv/bin/python ingestion/producer.py --dataset standard --source inventory
```
```bash
.venv/bin/python ingestion/producer.py --dataset standard --source cdr
```
```bash
.venv/bin/python ingestion/producer.py --dataset standard --source telemetry
```
```bash
.venv/bin/python ingestion/producer.py --dataset standard --source fixture
```
```bash
.venv/bin/python ingestion/verify_topics.py --dataset standard > logs/verify_standard.json; echo "exit=$?"
```

**Order matters:** inventory goes first, so in Stage 2 no CDR arrives for a cell the join doesn't know yet.

### 11b. The same thing in one command

```bash
./scripts/run_ingestion.sh dev
```
```bash
./scripts/run_ingestion.sh standard 2000
```
(The second argument is the rate: 2000 msg/s. Leave it out for unlimited.)

The script, line by line:

```bash
set -Eeuo pipefail
trap 'log "FAILED at line ${LINENO} (exit $?)"' ERR
```
Safe bash (see Step 3). `trap ... ERR` prints the exact line that failed.

```bash
[[ -x "${PY}" ]] || { log "missing venv: ..."; exit 1; }
```
Tells you how to fix a missing venv.

```bash
sudo docker compose up -d kafka >/dev/null
for _ in $(seq 1 36); do
  [[ "$(sudo docker inspect -f '{{.State.Health.Status}}' telecom-kafka)" == "healthy" ]] && break
  sleep 5
done
```
Starts the broker and waits up to 3 minutes (36 × 5 s) for `healthy`.

```bash
scripts/create_topics.sh || exit 1
scripts/archive_raw.sh "${DATASET}" || exit 2
for src in inventory cdr telemetry fixture; do
  "${PY}" ingestion/producer.py --dataset "${DATASET}" --source "${src}" --rate "${RATE}" || exit 3
done
"${PY}" ingestion/verify_topics.py --dataset "${DATASET}" > "logs/verify_${DATASET}.json" || exit 4
```
Each stage has its **own exit code**, so you know which stage failed from the number alone:

| Exit | Meaning |
|---|---|
| 0 | all good |
| 1 | bad arguments / broker not healthy / no venv |
| 2 | integrity (SHA-256) check failed |
| 3 | a producer failed |
| 4 | verification failed (counts don't match the manifest) |

Our smoke test on dev: all topics `exists`, all producers resumed at the last line
(0 new records, so no duplicates), and verification `ok: true`.

### 11c. Fresh test environment

Provision a separate disposable broker/VM with independent storage and checkpoints. Never remove the shared Kafka volume or recreate shared topics to start a test. Preserve raw archives and evidence.

---

## Troubleshooting table

| Symptom | Likely cause | Fix |
|---|---|---|
| `broker not reachable at localhost:9092` | container stopped or still starting | `docker compose ps`, `docker logs telecom-kafka`, wait for `healthy` |
| `UNKNOWN_TOPIC_OR_PART` | auto-create is off (on purpose) | `./scripts/create_topics.sh` |
| client connects, then fails to `kafka:19092` | host program using the internal listener | on the host, always use `localhost:9092` |
| `checksum mismatch ... refusing to publish` | file corrupted or replaced | re-extract the zip, `python3 -I data/verify_integrity.py data/dev` |
| producer sends 0 records | already fully published (checkpoint) | expected. Use `--from-scratch` only for a deliberate republish into an empty topic |
| `Fenced` / `ProducerFenced` error | two producers with the same dataset+source at once | run only one at a time; the newer one wins |
| verify shows more records than manifest | someone used `--from-scratch` on a full topic | Stop publishing; investigate and reconcile with the project owner. Do not recreate shared topics. |

---

## Handoff to Stage 2 (for the Spark teammate)

```
bootstrap (host):               localhost:9092
bootstrap (compose network):    kafka:19092
main topic:                     telecom.cdr.<dev|standard>.v1   (6 partitions, key = cell_id)
reference topic:                telecom.inventory.<dataset>.v1   (compacted; or read data/<dataset>/cell_inventory.csv)
fixture topic (isolated test):  telecom.fixture.<dataset>.v1     (expect 1 valid, 1 duplicate, 3 rejected)
value:                          the raw JSON line, unchanged
headers:                        dataset, source_file, source_sha256, schema_tag, line_no
must set:                       kafka.isolation.level = read_committed
replay:                         new checkpointLocation + startingOffsets = earliest
```
