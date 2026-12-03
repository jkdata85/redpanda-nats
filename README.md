# Redpanda Connect → NATS JetStream → Parquet

A local, Docker Compose demonstration of two-way integration using Redpanda Connect. No Redpanda/Kafka broker is required: Connect is the integration engine.

```mermaid
flowchart LR
  CSV[CSV file] --> P[Redpanda Connect publisher]
  PQ[Parquet file] --> P
  P -->|binary demo.Transaction Protobuf| N[NATS JetStream / file storage]
  N -->|durable parquet-local| L[Connect: decode + Parquet encode]
  N -->|durable parquet-s3| S[Connect: decode + Parquet encode]
  L --> F[output/*.parquet]
  S --> M[MinIO S3 bucket]
```

## Run

Prerequisites: Docker with Compose, Bash, and Make (optional). Python and all data libraries run in a container. Image downloads and the MinIO source build need internet access on the first run. Allow several minutes for that initial build. MinIO is built from the official `RELEASE.2025-10-15T17-29-55Z` source because its old public image repositories are unavailable. See `minio/Dockerfile`; MinIO is AGPLv3 licensed.

```bash
cd /Users/james/development/workspaces/redpanda-nats
make lint
make demo
```

This starts NATS and MinIO, creates a file-backed `TRANSACTIONS` stream and `transactions` bucket, generates a Parquet input from the sample CSV, starts both durable consumers, publishes the CSV rows as binary Protobuf, and verifies all decoded rows in both destinations. Services remain running for inspection.

To demonstrate the Parquet source next, on the same stream:

```bash
EXPECTED_COPIES=2 make parquet
```

Each invocation publishes another copy of the five source transactions. `EXPECTED_COPIES` is the total number of successful publisher runs since reset, not the number for the current run. Use `EXPECTED_COPIES=3` for a third run. On a fresh installation, `make parquet` works by itself.

## Inspect

- Filesystem: `output/transaction-<stream-sequence>.parquet`.
- MinIO console: http://localhost:9001 — user `demo-access`, password `demo-secret-password`; open bucket `transactions` and prefix `transactions/`.
- NATS monitoring: http://localhost:8222/jsz?streams=true&consumers=true .

```bash
docker compose logs consume-local consume-s3
docker compose run --rm tools verify 2
```

`verify` compares every field and row multiplicity against the CSV, checks that JetStream retained the expected number of messages using file storage, and waits until both consumers have no outstanding messages. It fails after a bounded wait if data is missing or differs.

## Transaction schema

See `proto/transaction.proto`. Example in ProtoJSON form (the stream actually carries binary Protobuf):

```json
{
  "transactionId": "txn-001",
  "accountId": "acct-001",
  "amountMinor": "1250",
  "currency": "GBP",
  "occurredAtUnixMs": "1795860000000",
  "merchant": "Coffee Shop",
  "status": "SETTLED"
}
```

`amount_minor` is a signed 64-bit integer in the currency's minor units; negative values model refunds. `occurred_at_unix_ms` is UTC epoch milliseconds, stored as INT64 in Parquet. The schema uses strings for status and currency for a small, extensible example. ProtoJSON represents int64 fields as strings; consumer mappings use `.int64()` to convert them back to integers before Parquet encoding. Do not substitute `.number()`: its floating-point conversion rounds integers above 2^53. Test data includes zero, negative, and `9007199254740993` amounts to detect precision loss.

Connect loads `.proto` files directly; no generated application code or schema registry is necessary. Keep the schema available to both ends, preserve existing field numbers, and reserve deleted field numbers when evolving it.

## Pipeline files

| File | Purpose |
| --- | --- |
| `pipelines/publish-csv.yaml` | CSV scanner → typed rows → Protobuf → JetStream |
| `pipelines/publish-parquet.yaml` | Parquet reader → typed rows → Protobuf → JetStream |
| `pipelines/consume-local.yaml` | Durable subscription → Protobuf JSON → typed rows → Parquet files |
| `pipelines/consume-s3.yaml` | Separate durable subscription → same conversion → S3 objects |
| `tools/demo.py` | Infrastructure setup, fixture generation, and independent PyArrow verification |

Both consumers receive every message because they have distinct durable names. Stop either consumer to demonstrate that the other continues; restart it to catch up:

```bash
docker compose stop consume-s3
# Publish another input, then restart the consumer before verification:
docker compose run --rm -e RUN_ID=offline-demo publish-csv
docker compose start consume-s3
# Use the total publisher-run count since reset:
EXPECTED_COPIES=3 make verify
```

## Delivery, persistence, and scope

- NATS uses JetStream file storage in a named Docker volume, limits retention, and one replica. MinIO also uses a named volume. `docker compose down` preserves both volumes and durable consumer positions.
- Each input row becomes one Protobuf message and one single-row Parquet file per destination. This deliberately makes the demo easy to inspect. Production workloads should batch rows into larger Parquet files, with a clear retry and file-commit strategy.
- Delivery is at least once. Sink filenames use the JetStream stream sequence, so redelivery overwrites the same object/file. There is no transaction spanning both sinks. Each sink acknowledges independently after its own write.
- Publisher message IDs use a run ID, source type, and per-process counter to deduplicate immediate output retries within the JetStream deduplication window. This is not durable source checkpointing. Restarting a publisher reads the whole file again; the demo script generates a new run ID intentionally.
- Processor errors are rejected rather than being silently published or acknowledged. A permanently invalid row can block progress while retrying; production deployments should add validation, a dead-letter destination, and alerting.
- Services bind to loopback and use demo-only credentials. This is a local example, with no NATS authentication/TLS or multi-node fault tolerance.
- To use real S3, change `endpoint`, credentials, bucket, and region in `consume-s3.yaml`; normally omit the custom endpoint and use an IAM role instead of inline credentials.

## Stop or reset

```bash
make stop                        # preserve all stored data
```

For a **destructive demo reset**, remove this project's volumes and generated output:

```bash
docker compose down -v
rm -f output/*.parquet
make demo
```

Do not remove just the stream volume while keeping old output: sequence numbers restart and existing files could be mistaken for new output.

## References

- [CSV file input](https://docs.redpanda.com/connect/components/inputs/file/)
- [Parquet input](https://docs.redpanda.com/connect/components/inputs/parquet/)
- [Protobuf processor](https://docs.redpanda.com/connect/components/processors/protobuf/)
- [JetStream input](https://docs.redpanda.com/connect/components/inputs/nats_jetstream/) and [output](https://docs.redpanda.com/connect/components/outputs/nats_jetstream/)
- [Parquet encoder](https://docs.redpanda.com/connect/components/processors/parquet_encode/)
- [S3 output and compatible services](https://docs.redpanda.com/connect/components/outputs/aws_s3/)

## Validation performed

Validated on 28 November 2026: all four configs passed Connect lint; CSV and Parquet publishers each sent five records; both filesystem and MinIO contained all ten exact rows; both durable consumers acknowledged every record. A NATS restart preserved the stream and consumer state.

The delivered local environment is running with these ten records. Inspect it with `EXPECTED_COPIES=2 make verify`. The next publisher run should use `EXPECTED_COPIES=3`, or follow the reset instructions to start from zero.
