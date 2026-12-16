package com.pgaharwar.rtb.fixture;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import com.pgaharwar.rtb.event.EventJson;
import com.pgaharwar.rtb.publish.PublishReceipt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static com.pgaharwar.rtb.publish.ProducerConfiguration.TOPIC;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FixtureCheckTest {
    @Test
    void checksReceiptsCursorsAllFieldsAndOriginalIngestionTimes(@TempDir Path dir) throws Exception {
        var json = new EventJson().jsonMapper();
        String stem = "data/fixture-v1";
        var fixture = Fixture.load(Path.of(stem), json);
        // Model the two headerless SQL result sets without connecting CI to Helios.
        var rows = Files.readAllLines(Path.of(stem + ".ndjson")).stream().map(json::readTree)
                .map(row -> String.join("\t", row.get("event_id").asString(), "1", "fixture-001",
                        row.get("request_id").asString(), row.get("received_at").asString(),
                        row.get("exchange_id").toString(), row.get("publisher_id").toString(),
                        row.get("region").asString(), row.get("service_version").asString(), "100",
                        row.get("duration_ms").toString(), row.get("outcome").asString(), "2026-12-16T01:02:03.000000Z"))
                .collect(Collectors.joining("\n"));
        var offset = new AtomicLong(100);
        var receipts = fixture.events().stream().map(e -> new PublishReceipt(e.eventId(), e.runId(), TOPIC,
                1, offset.getAndIncrement(), "ACKNOWLEDGED")).toList();
        var result = new FixturePublisher.Result(receipts, java.util.List.of(), 0);
        String attempt = dir.resolve("replay").toString();
        Path snapshot = dir.resolve("replay.tsv");
        Files.writeString(dir.resolve("replay.json"), json.writeValueAsString(result));
        Files.writeString(dir.resolve("initial.tsv"), "cursor\t1\t100\n" + rows);
        var args = new String[]{"fixture", "check", stem, "full", attempt, dir.resolve("initial").toString()};
        String valid = "cursor\t1\t200\n" + rows;
        Files.writeString(snapshot, valid);
        FixtureCli.run(args);

        Files.writeString(snapshot, "cursor\t1\t199\n" + rows);
        assertThatThrownBy(() -> FixtureCli.run(args)).hasMessageContaining("has not passed");
        Files.writeString(snapshot, valid.replaceFirst("us-east-1", "us-east-2"));
        assertThatThrownBy(() -> FixtureCli.run(args)).hasMessageContaining("altered event");
        Files.writeString(snapshot, valid.replaceFirst("01:02:03", "01:02:04"));
        assertThatThrownBy(() -> FixtureCli.run(args)).hasMessageContaining("ingestion timestamps");
        Files.writeString(snapshot, valid);
        Files.writeString(dir.resolve("initial.tsv"), valid);
        assertThatThrownBy(() -> FixtureCli.run(args)).hasMessageContaining("predates");
    }
}
