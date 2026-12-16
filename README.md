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
- Store `event_id` as `VARBINARY(16)` with `UUID_TO_BIN(id,0)` and read it with
  `BIN_TO_UUID(event_id,0)`. Keep `request_id` as `VARCHAR(80)` for opaque references.
  The demo pipeline maps only the original text smoke ID and the former draft's
  fixed v4 sample to the v7 sample. Confirm the remaining fields match before load.
  POST accepts v7 only. Inspect retained data before changing an existing deployment.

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
