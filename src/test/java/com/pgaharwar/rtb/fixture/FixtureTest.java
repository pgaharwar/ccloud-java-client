package com.pgaharwar.rtb.fixture;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import com.pgaharwar.rtb.event.BidRequestResultV1.Outcome;
import com.pgaharwar.rtb.event.EventJson;
import com.pgaharwar.rtb.publish.PublishReceipt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

import static com.pgaharwar.rtb.publish.ProducerConfiguration.TOPIC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FixtureTest {
    private final JsonMapper json = new EventJson().jsonMapper();

    @Test
    void freezesFreshV7IdsAndRejectsOverwriteOrTampering(@TempDir Path dir) throws Exception {
        var stem = dir.resolve("demo");
        var args = new String[]{"fixture", "generate", "demo-002", stem.toString()};
        FixtureCli.run(args);
        var fixture = Fixture.load(stem, json);
        assertThat(fixture.events()).hasSize(100).allSatisfy(event -> {
            var id = UUID.fromString(event.eventId());
            assertThat(id.version()).isEqualTo(7);
            assertThat(id.variant()).isEqualTo(2);
        });
        assertThatThrownBy(() -> FixtureCli.run(args)).isInstanceOf(FileAlreadyExistsException.class);
        Path data = dir.resolve("demo.ndjson");
        Files.writeString(data, Files.readString(data).replaceFirst("TIMEOUT", "NO_BID"));
        assertThatThrownBy(() -> Fixture.load(stem, json)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void isolatesTheReleaseInOneRegionOnOneExchange() throws Exception {
        var events = Fixture.load(Path.of("data/fixture-v1"), json).events();
        assertThat(events).filteredOn(e -> e.outcome() == Outcome.BID).hasSize(44);
        assertThat(events).filteredOn(e -> e.outcome() == Outcome.NO_BID).hasSize(42);
        assertThat(events).filteredOn(e -> e.outcome() == Outcome.ERROR).hasSize(4);
        assertThat(events).filteredOn(e -> e.outcome() == Outcome.TIMEOUT).hasSize(10);
        var hotspot = events.stream().filter(e -> e.exchangeId() == 101 && e.region().equals("us-east-1")
                && e.serviceVersion().equals("2.4.1")).toList();
        assertThat(hotspot).hasSize(25).filteredOn(e -> e.outcome() == Outcome.TIMEOUT).hasSize(7);
    }

    @Test
    void drainsPendingReceiptsAndStopsAfterSyncAndAsyncFailures() {
        var events = Fixture.generate("failure-test").events();
        var sender = new FixturePublisher(event -> {
            if (event == events.get(1)) throw new org.apache.kafka.common.KafkaException("unavailable");
            if (event == events.get(2)) return CompletableFuture.failedFuture(new java.util.concurrent.TimeoutException());
            return CompletableFuture.completedFuture(new PublishReceipt(event.eventId(), event.runId(),
                    TOPIC, 0, events.indexOf(event), "ACKNOWLEDGED"));
        });
        var result = sender.send(events);
        assertThat(result.unconfirmed()).containsExactly(events.get(1).eventId(), events.get(2).eventId());
        assertThat(result.receipts()).hasSize(14);
        assertThat(result.unsent()).isEqualTo(84);
    }
}
