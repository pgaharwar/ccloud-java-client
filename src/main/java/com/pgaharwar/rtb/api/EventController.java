package com.pgaharwar.rtb.api;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;
import com.pgaharwar.rtb.event.BidRequestResultV1;
import com.pgaharwar.rtb.publish.EventPublisher;
import com.pgaharwar.rtb.publish.PublishReceipt;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import jakarta.validation.Valid;
import org.apache.kafka.common.KafkaException;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class EventController {
    private static final NoArgGenerator EVENT_IDS = Generators.timeBasedEpochRandomGenerator();
    private final EventPublisher publisher;

    public EventController(EventPublisher publisher) {
        this.publisher = publisher;
    }

    @Operation(summary = "Generate a new example without publishing it",
            description = "Save the response and POST it unchanged for every attempt at the same event.")
    @GetMapping("/api/v1/events/example")
    public BidRequestResultV1 example() {
        return new BidRequestResultV1(1, EVENT_IDS.generate().toString(), null, "req-" + UUID.randomUUID(),
                Instant.now().truncatedTo(ChronoUnit.MICROS), 101, 7001, "us-east-1", "2.4.1",
                100, 100, BidRequestResultV1.Outcome.TIMEOUT);
    }

    @Operation(summary = "Publish one bid request result to Kafka",
            description = "TIMEOUT ends at the deadline. All other outcomes finish before it. Each execution sends a new record.")
    @ApiResponse(responseCode = "200", description = "Kafka acknowledged the record",
            content = @Content(schema = @Schema(implementation = PublishReceipt.class)))
    @ApiResponse(responseCode = "400", description = "Invalid event, no send attempted",
            content = @Content(schema = @Schema(implementation = ApiExceptionHandler.InvalidEvent.class)))
    @ApiResponse(responseCode = "503", description = "Delivery unconfirmed",
            content = @Content(schema = @Schema(implementation = Failure.class)))
    @ApiResponse(responseCode = "504", description = "Timeout. Check the event ID before retrying.",
            content = @Content(schema = @Schema(implementation = Failure.class)))
    @PostMapping(path = "/api/v1/events", consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public CompletableFuture<ResponseEntity<?>> publish(@Valid @RequestBody BidRequestResultV1 event) {
        try {
            return publisher.publish(event).orTimeout(18, TimeUnit.SECONDS)
                    .handle((receipt, failure) -> failure == null
                            ? ResponseEntity.ok(receipt) : deliveryFailure(event.eventId(), failure));
        } catch (KafkaException | org.springframework.kafka.KafkaException failure) {
            // Metadata or buffer allocation can fail before Kafka returns a future.
            return CompletableFuture.completedFuture(deliveryFailure(event.eventId(), failure));
        }
    }

    private static ResponseEntity<Failure> deliveryFailure(String eventId, Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof TimeoutException || cause instanceof org.apache.kafka.common.errors.TimeoutException) {
                // A timeout cannot retract a record that the broker may have accepted.
                return ResponseEntity.status(504).body(new Failure(eventId, "TIMEOUT", "UNKNOWN"));
            }
        }
        return ResponseEntity.status(503).body(new Failure(eventId, "PUBLISH_FAILED", "UNCONFIRMED"));
    }

    record Failure(@JsonProperty("event_id") String eventId, String error, String delivery) {}
}
