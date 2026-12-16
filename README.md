# RTB event producer

A Spring Boot service publishes one terminal bid request result per valid HTTP request to
`rtb.bid-request-results.v1`. It starts idle. The application has no consumer, consumer group
or database connection. A separate native SingleStore Pipeline will read Kafka.

## Build and test

Use JDK 21 and Maven 3.9+. Run from the repository root.

```sh
mvn -version
mvn clean verify
```

Tests start a temporary Kafka broker, bind the API on loopback and inspect actual record
bytes with a test-only probe. They require no cloud account or local credentials.
The same Maven build checks the generated OpenAPI request against the saved smoke event.

## Publish one event

Keep your existing writer-only `client.properties` in the repository root. If starting
fresh, copy [client.properties.example](client.properties.example) there and replace its
placeholders privately. Only the four connection settings in the example are imported.
The file is ignored by Git. Keep reader credentials separate.

```sh
mvn spring-boot:run
```

Choose **one** way to send the saved event. Each execution can add a new Kafka record.
The service is unauthenticated. Keep it on loopback.

- Open [Swagger UI](http://127.0.0.1:8080/swagger-ui/index.html), expand `POST /api/v1/events`,
  select **Try it out**, keep the example and click **Execute** once.
- Or run this command once from a second terminal at the repository root.

```sh
curl -i -H 'Content-Type: application/json' \
  --data-binary @src/main/resources/smoke-v1.json \
  http://127.0.0.1:8080/api/v1/events
```

| HTTP | Meaning | What to check |
|---|---|---|
| 200 | Kafka acknowledged the record | Match the returned topic, partition and offset in the Kafka viewer. Verify the key and JSON value. SingleStore ingestion is a separate check. |
| 400 | Invalid JSON or event | Correct the input. No Kafka send is attempted. |
| 503 | Publication failed or could not be confirmed | Check the writer settings, connectivity and authorization. |
| 504 | Delivery is unknown | Reconcile by event ID before retrying. A late acknowledgment is possible. |

The receipt contains `event_id`, optional `run_id`, `topic`, `partition`, `offset` and
`status=ACKNOWLEDGED`. A repeated POST can create another Kafka record at a new offset.
Preserve the same event ID and payload on retries. Producer idempotence protects transport
retries. Business-level replay still requires downstream deduplication.

## Contract decisions

[BidRequestResultV1](src/main/java/com/pgaharwar/rtb/event/BidRequestResultV1.java) defines
the event. Springdoc generates [OpenAPI](http://127.0.0.1:8080/v3/api-docs) from the Java API.
See the [example request](src/main/resources/smoke-v1.json)
and [compact wire example](src/test/resources/smoke-v1.golden.json). The file’s final newline is excluded
from the Kafka value.

- Generate a lowercase UUID v7 for each new observation before the first POST. The JSON
  `event_id` is also the UTF-8 Kafka key. Save the entire payload for retries and backfill.
  The API rejects missing or noncanonical IDs. The fixed Swagger example always replays
  the same observation. `request_id` remains the bidder's independent correlation ID.
- The Java example uses a shared JUG `timeBasedEpochRandomGenerator()` with a random
  tail per event. Its timestamp records generation time in milliseconds. Use
  `received_at` for bidder arrival time. IDs generated within a millisecond can sort
  in any order. The demo request ID is independent and may have a `req-` prefix.
- Store `event_id` as `BINARY(16)` with `UUID_TO_BIN(id,0)` and read it with
  `BIN_TO_UUID(event_id,0)`. Keep `request_id` as `VARCHAR(80)` for opaque references.
  POST enforces v7. The SingleStore pipeline `kafka_bid_request_results_v1` only
  converts UUIDs to bytes. It does not enforce the version or remap old IDs.
  Review retained offsets before first start and use a fresh v7 sample for replay.

To generate a new example with a fresh UUID v7, call `GET /api/v1/events/example`.
It omits `run_id` and sends nothing to Kafka. Save the file once. To replay, repeat only
the POST with that same file.

```sh
sample=$(mktemp)
curl -fsS http://127.0.0.1:8080/api/v1/events/example -o "$sample"
curl -fsS -H 'Content-Type: application/json' --data-binary @"$sample" http://127.0.0.1:8080/api/v1/events
```

### Other fields and delivery

- `run_id` groups synthetic events for reconciliation. Omit it outside a run. Explicit null,
  blank or malformed values are invalid. The service never fabricates a run ID.
- `received_at` is arrival at the bidder in UTC with six fractional digits. TIMEOUT ends at
  `deadline_ms`. BID, NO_BID and ERROR finish earlier. Java checks this cross-field rule.
- Jackson emits compact JSON bytes once. The Kafka value serializer passes those bytes
  through. LZ4 compresses batches. The shared producer uses idempotence and `acks=all`.
- The HTTP response waits for the broker result. Metadata/buffer waits are bounded to
  5 seconds and delivery to 15 seconds. These are demo settings to tune under load.

## Step 12 · Prove ingestion and replay

The checked-in [fixture](data/fixture-v1.ndjson) has 100 UUID v7 events for `fixture-001`.
It starts at 2026-12-15 18:00 UTC. Query by run ID, even outside the live dashboard window.
The [manifest](data/fixture-v1.manifest.json) records SHA-256, ordered IDs and counts.
Both the example endpoint and the offline generator use `EventIds.next()` for new IDs.
Replay never generates IDs. The loader checks the entire file, including canonical JSON
bytes, before using the same Kafka publisher as the HTTP endpoint.

| Exchange | Region | Version | Requests | Timeouts |
|---|---|---|---:|---:|
| 101 | us-east-1 | 2.4.0 | 25 | 1 |
| 101 | us-east-1 | 2.4.1 | 25 | 7 |
| 101 | us-west-2 | 2.4.1 | 25 | 1 |
| 102 | us-east-1 | 2.4.1 | 25 | 1 |

### Before sending

1. Run `mvn clean verify`. Tests use a disposable Kafka broker.
2. Confirm the native Pipeline `rtb_demo.kafka_bid_request_results_v1` is running,
   the UUID smoke event committed once, and `fixture-001` has no rows for a fresh trial.
   Keep the Pipeline offsets intact. The destination needs an enforced binary event ID key
   and duplicate-key skipping on ingestion.
3. Use the producer's local writer configuration. For snapshots use a separate MySQL CLI
   connection configured for your Helios endpoint with TLS verification, read-only access
   to the table and visibility into Pipeline cursors. Keep secrets out of the repository.
   Set `HELIOS_CNF` to the path of that private MySQL client option file.

### Run all three passes with one command

After the checks above, use Bash with the MySQL CLI and Maven installed.

```bash
HELIOS_CNF="$HOME/.helios.cnf" bash scripts/step12.sh
```

The script builds the jar and publishes **210 Kafka records** in three passes.
It reads the running Pipeline's `SUCCESSFUL_CURSOR_OFFSET`, verifies all stored fields
and checks SQL totals after each pass. It saves receipts, snapshots and query results
under `evidence/fixture-001/`. A lagging cursor triggers another read for up to 90 seconds.
A missing acknowledgment, mismatched row or stopped Pipeline blocks further passes.
To resume after a read timeout, run the same command from the same checkout.
Existing reports prevent automatic resends. Keep the evidence directory intact.
An empty or incomplete report requires manual reconciliation before another send.

### Manual alternative for individual passes

Run these commands from the project root in Bash. The jar exits after each command.
Each **send** publishes real records. The report contains one receipt per acknowledged
ID with its partition and offset. The harness sends at most 16 concurrently, drains
the current window on error and exits nonzero for incomplete delivery. An unconfirmed
record may have reached Kafka. Reconcile before retrying with a new report path.

```bash
jar=target/ccloud-java-client-1.0.0.jar
stem=data/fixture-v1
snapshot() {
  mysql --defaults-extra-file="$HELIOS_CNF" --batch --raw --skip-column-names \
    < sql/04_fixture_snapshot.sql > "$1.tsv.tmp" && mv "$1.tsv.tmp" "$1.tsv"
}

java -jar "$jar" fixture send "$stem" initial evidence/initial
snapshot evidence/initial && java -jar "$jar" fixture check "$stem" initial evidence/initial
```

If the cursor has not passed the acknowledged offset, repeat only the **snapshot and check**
line. Check Pipeline errors if progress stalls. Preserve the passing snapshot. Proceed to
each next send only after the previous check passes. Each attempt needs a new report path.

```bash
java -jar "$jar" fixture send "$stem" full evidence/full
snapshot evidence/full && java -jar "$jar" fixture check "$stem" full evidence/full evidence/initial
```

```bash
java -jar "$jar" fixture send "$stem" timeouts evidence/timeouts
snapshot evidence/timeouts && java -jar "$jar" fixture check "$stem" timeouts evidence/timeouts evidence/full
```

Expect **100, 100, then 10** acknowledgments. The checker compares the twelve stored fields
by ID for every event. It checks the next Pipeline offset on every touched partition.
Replays also require new offsets and unchanged `ingested_at` values. The checker reads
local reports and TSV files. It opens no database connection.

Run [the count and cohort queries](sql/05_fixture_counts.sql) after each drain.
Expect 100 unique rows, 44 bids, 42 no-bids, 4 errors and 10 timeouts (10%).
The affected cohort is at 28% versus 4% in each comparison cohort.

### Fresh run or separate same-batch test

For a new dataset, run `java -jar "$jar" fixture generate fixture-002 data/fixture-002`
offline. Use a new run ID and file stem. Set `stem` and update the run filter in both SQL
files before using that dataset. Never regenerate the original fixture for replay.

For the separate same-batch drill, pause only an isolated demo Pipeline, save one fresh
GET example and POST that file twice. Resume without resetting offsets. Verify that both
offsets fall inside one committed batch for their partition and that a lookup by the
saved UUID returns one row. Use [the same-batch query](sql/06_same_batch.sql) with the two receipts to check both offsets and the stored UUID. This separate drill is outside the automated three passes.
