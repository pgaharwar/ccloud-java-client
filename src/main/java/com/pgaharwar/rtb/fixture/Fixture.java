package com.pgaharwar.rtb.fixture;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.IntStream;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.pgaharwar.rtb.event.BidRequestResultV1;
import com.pgaharwar.rtb.event.BidRequestResultV1.Outcome;
import com.pgaharwar.rtb.event.EventIds;
import jakarta.validation.Validation;
import tools.jackson.databind.json.JsonMapper;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.joining;

/** The recipe fixes the values. The saved IDs fix the identities across processes. */
record Fixture(String runId, List<BidRequestResultV1> events) {
    private static final Instant START = Instant.parse("2026-12-15T18:00:00Z");
    private static final int SIZE = 100;

    record Manifest(@JsonProperty("run_id") String runId, String sha256,
                    @JsonProperty("event_ids") List<String> ids, Map<Outcome, Long> counts) {}

    static Fixture generate(String runId) {
        if (!runId.matches("[a-z0-9-]{1,40}") || runId.equals("smoke-001")) {
            throw new IllegalArgumentException("Use a fresh run ID of 1 to 40 lowercase letters, digits or hyphens");
        }
        return new Fixture(runId, IntStream.range(0, SIZE)
                .mapToObj(i -> event(runId, i, EventIds.next())).toList());
    }

    private static BidRequestResultV1 event(String runId, int i, String id) {
        int cohort = i % 4;
        int ordinal = i / 4;
        Outcome outcome;
        if (ordinal == 12 || (cohort == 1 && ordinal % 4 == 0)) {
            outcome = Outcome.TIMEOUT;
        } else if (ordinal == 1) {
            outcome = Outcome.ERROR;
        } else {
            outcome = ordinal % 2 == 0 ? Outcome.NO_BID : Outcome.BID;
        }
        return new BidRequestResultV1(1, id, runId, String.format(Locale.ROOT, "req-%s-%06d", runId, i),
                START.plusSeconds(2L * i), cohort == 3 ? 102 : 101, 7001 + ordinal % 5,
                cohort == 2 ? "us-west-2" : "us-east-1", cohort == 0 ? "2.4.0" : "2.4.1",
                100, outcome == Outcome.TIMEOUT ? 100 : 10 + ordinal, outcome);
    }

    private String ndjson(JsonMapper json) {
        return events.stream().map(json::writeValueAsString).collect(joining("\n", "", "\n"));
    }

    private Manifest manifest(String data) {
        var ids = events.stream().map(BidRequestResultV1::eventId).toList();
        var counts = events.stream().collect(groupingBy(BidRequestResultV1::outcome, counting()));
        try {
            var digest = MessageDigest.getInstance("SHA-256").digest(data.getBytes(UTF_8));
            return new Manifest(runId, HexFormat.of().formatHex(digest), ids, counts);
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    void save(Path stem, JsonMapper json) throws IOException {
        String data = ndjson(json);
        Files.createDirectories(stem.toAbsolutePath().getParent());
        Files.writeString(Path.of(stem + ".ndjson"), data, CREATE_NEW);
        Files.writeString(Path.of(stem + ".manifest.json"),
                json.writerWithDefaultPrettyPrinter().writeValueAsString(manifest(data)) + "\n", CREATE_NEW);
    }

    static Fixture load(Path stem, JsonMapper json) throws IOException {
        String data = Files.readString(Path.of(stem + ".ndjson"));
        var manifest = json.readValue(Files.readString(Path.of(stem + ".manifest.json")), Manifest.class);
        var events = data.lines().map(line -> json.readValue(line, BidRequestResultV1.class)).toList();
        var fixture = new Fixture(manifest.runId(), events);
        if (events.size() != SIZE || !fixture.manifest(data).equals(manifest)
                || manifest.ids().stream().distinct().count() != SIZE || !fixture.ndjson(json).equals(data)) {
            throw new IllegalArgumentException("Fixture bytes, IDs or counts do not match the manifest");
        }
        try (var factory = Validation.buildDefaultValidatorFactory()) {
            var validator = factory.getValidator();
            for (int i = 0; i < SIZE; i++) {
                var row = events.get(i);
                if (!validator.validate(row).isEmpty() || row.runId() == null || "smoke-001".equals(row.runId())
                        || !row.equals(event(manifest.runId(), i, row.eventId()))) {
                    throw new IllegalArgumentException("Invalid fixture at line " + (i + 1));
                }
            }
        }
        return fixture;
    }
}
