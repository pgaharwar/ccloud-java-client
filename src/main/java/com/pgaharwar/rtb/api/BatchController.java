package com.pgaharwar.rtb.api;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.pgaharwar.rtb.batch.Fixture;
import com.pgaharwar.rtb.batch.FixturePublisher;
import com.pgaharwar.rtb.event.BidRequestResultV1.Outcome;
import com.pgaharwar.rtb.publish.EventPublisher;
import com.pgaharwar.rtb.publish.PublishReceipt;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Validator;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.json.JsonMapper;

import static java.util.stream.Collectors.toMap;

@RestController
@RequestMapping("/api/v1/batches/{runId}")
public class BatchController {
    private static final String RUN_ID = "[a-z0-9-]{1,40}";
    private final Path runs;
    private final JsonMapper json;
    private final Validator validator;
    private final FixturePublisher sender;

    public BatchController(@Value("${rtb.runs-directory:runs}") Path runs, JsonMapper json,
                           Validator validator, EventPublisher publisher) {
        this.runs = runs;
        this.json = json;
        this.validator = validator;
        this.sender = new FixturePublisher(publisher);
    }

    record Summary(@JsonProperty("run_id") String runId, int selected, long timeouts, int acknowledged,
                   int unconfirmed, int unsent, @JsonProperty("last_offsets") Map<Integer, Long> lastOffsets) {}

    @Operation(summary = "Generate, save and publish a new batch. Use a fresh run ID.")
    @PostMapping
    public ResponseEntity<Summary> create(@PathVariable @Pattern(regexp = RUN_ID) String runId,
            @RequestParam(defaultValue = "100") @Min(1) @Max(Fixture.MAX_SIZE) int size) throws IOException {
        if (runId.equals("fixture-001") || runId.equals("smoke-001")) return ResponseEntity.status(409).build();
        var fixture = Fixture.generate(runId, size);
        try {
            fixture.save(runs.resolve(runId), json);
        } catch (FileAlreadyExistsException exists) {
            return ResponseEntity.status(409).build();
        }
        return publish(fixture, false);
    }

    @Operation(summary = "Republish saved events with their original IDs and payloads")
    @PostMapping("/replay")
    public ResponseEntity<Summary> replay(@PathVariable @Pattern(regexp = RUN_ID) String runId,
            @RequestParam(defaultValue = "false") boolean timeoutsOnly) throws IOException {
        Path stem = runId.equals("fixture-001") ? Path.of("data/fixture-v1") : runs.resolve(runId);
        try {
            var fixture = Fixture.load(stem, json, validator);
            if (!runId.equals(fixture.runId())) return ResponseEntity.status(409).build();
            return publish(fixture, timeoutsOnly);
        } catch (NoSuchFileException missing) {
            return ResponseEntity.notFound().build();
        }
    }

    private ResponseEntity<Summary> publish(Fixture fixture, boolean timeoutsOnly) {
        var events = fixture.events();
        var timeouts = events.stream().filter(e -> e.outcome() == Outcome.TIMEOUT).toList();
        var selected = timeoutsOnly ? timeouts : events;
        var result = sender.send(selected);
        var offsets = result.receipts().stream().collect(toMap(PublishReceipt::partition, PublishReceipt::offset, Math::max));
        var summary = new Summary(fixture.runId(), selected.size(), timeouts.size(), result.receipts().size(),
                result.unconfirmed().size(), result.unsent(), offsets);
        return ResponseEntity.status(summary.acknowledged() == selected.size() ? 200 : 503).body(summary);
    }
}
