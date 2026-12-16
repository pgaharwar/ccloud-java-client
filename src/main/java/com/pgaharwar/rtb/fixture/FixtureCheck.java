package com.pgaharwar.rtb.fixture;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import com.pgaharwar.rtb.event.BidRequestResultV1;
import com.pgaharwar.rtb.publish.PublishReceipt;
import com.pgaharwar.rtb.publish.ProducerConfiguration;

/** Offline comparison with sql/04_fixture_snapshot.sql. The producer never needs database credentials. */
record FixtureCheck(Map<Integer, Long> cursors, Map<String, String> rows) {
    private static final DateTimeFormatter MICROS = new DateTimeFormatterBuilder().appendInstant(6).toFormatter();

    static FixtureCheck read(Path snapshot) throws IOException {
        var cursors = new HashMap<Integer, Long>();
        var rows = new HashMap<String, String>();
        for (String line : Files.readAllLines(snapshot)) {
            var fields = line.split("\t", -1);
            if (fields.length == 3 && fields[0].equals("cursor")) {
                if (!fields[2].equals("NULL")) cursors.put(Integer.valueOf(fields[1]), Long.valueOf(fields[2]));
            } else if (fields.length != 13 || fields[12].isBlank() || fields[12].equals("NULL")
                    || rows.put(fields[0], line) != null) {
                throw new IllegalArgumentException("Malformed snapshot or duplicate event ID");
            }
        }
        return new FixtureCheck(cursors, rows);
    }

    void verify(Fixture fixture, List<BidRequestResultV1> selected, FixturePublisher.Result result,
                FixtureCheck previous) {
        if (!result.unconfirmed().isEmpty() || result.unsent() != 0 || result.receipts().size() != selected.size()) {
            throw new IllegalStateException("Incomplete Kafka delivery");
        }
        var offsets = new HashSet<String>();
        for (int i = 0; i < selected.size(); i++) {
            PublishReceipt ack = result.receipts().get(i);
            if (!ack.eventId().equals(selected.get(i).eventId()) || !fixture.runId().equals(ack.runId())
                    || !"ACKNOWLEDGED".equals(ack.status()) || !ProducerConfiguration.TOPIC.equals(ack.topic())
                    || ack.partition() < 0 || ack.offset() < 0 || !offsets.add(ack.partition() + ":" + ack.offset())) {
                throw new IllegalStateException("Invalid receipt for " + selected.get(i).eventId());
            }
            // CURSOR_OFFSET is the next offset, so the last acknowledged record must be strictly below it.
            if (cursors.getOrDefault(ack.partition(), -1L) <= ack.offset()) {
                throw new IllegalStateException("Pipeline has not passed partition " + ack.partition() + " offset " + ack.offset());
            }
            if (previous != null && ack.offset() < previous.cursors.getOrDefault(ack.partition(), Long.MAX_VALUE)) {
                throw new IllegalStateException("Replay offset predates the previous snapshot on partition " + ack.partition());
            }
        }
        if (rows.size() != fixture.events().size()) throw new IllegalStateException("Unexpected row count: " + rows.size());
        for (var e : fixture.events()) {
            var expected = String.join("\t", e.eventId(), Integer.toString(e.schemaVersion()), e.runId(),
                    e.requestId(), MICROS.format(e.receivedAt()), Integer.toString(e.exchangeId()),
                    Long.toString(e.publisherId()), e.region(), e.serviceVersion(), Integer.toString(e.deadlineMs()),
                    Integer.toString(e.durationMs()), e.outcome().name()) + "\t";
            if (!rows.getOrDefault(e.eventId(), "").startsWith(expected)) {
                throw new IllegalStateException("Missing or altered event " + e.eventId());
            }
        }
        if (previous != null && !rows.equals(previous.rows)) {
            throw new IllegalStateException("Replay changed stored rows or ingestion timestamps");
        }
    }
}
