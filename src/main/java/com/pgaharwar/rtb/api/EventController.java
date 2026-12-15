package com.pgaharwar.rtb.api;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.pgaharwar.rtb.event.BidRequestResultV1;
import com.pgaharwar.rtb.publish.EventPublisher;
import com.pgaharwar.rtb.publish.PublishReceipt;
import jakarta.validation.Valid;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class EventController {
    private final EventPublisher publisher;

    public EventController(EventPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping(path = "/api/v1/events", consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public CompletableFuture<ResponseEntity<?>> publish(@Valid @RequestBody BidRequestResultV1 event) {
        CompletableFuture<PublishReceipt> send;
        try {
            send = publisher.publish(event);
        } catch (RuntimeException failure) {
            // Metadata lookup and buffer allocation can fail before send returns a future.
            send = CompletableFuture.failedFuture(failure);
        }
        return send.orTimeout(18, TimeUnit.SECONDS).handle((receipt, failure) -> {
            if (failure == null) {
                return ResponseEntity.ok(receipt);
            }
            // An HTTP timeout cannot retract a record already accepted by Kafka.
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof TimeoutException
                        || cause instanceof org.apache.kafka.common.errors.TimeoutException) {
                    return ResponseEntity.status(504).body(new Failure(event.eventId(), "TIMEOUT", "UNKNOWN"));
                }
            }
            return ResponseEntity.status(503).body(new Failure(event.eventId(), "PUBLISH_FAILED", "UNCONFIRMED"));
        });
    }

    record Failure(String eventId, String error, String delivery) {}
}
