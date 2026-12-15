package com.pgaharwar.rtb.api;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;

import com.pgaharwar.rtb.event.BidRequestResultV1;
import com.pgaharwar.rtb.event.EventJson;
import com.pgaharwar.rtb.publish.PublishReceipt;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class EventControllerTest {
    private final BidRequestResultV1 event = new EventJson().jsonMapper()
            .readValue(Files.readAllBytes(Path.of("data/smoke-v1.json")), BidRequestResultV1.class);

    EventControllerTest() throws Exception {}

    @Test
    void pendingDeliveryCannotProduceAnEarlySuccess() {
        var send = new CompletableFuture<PublishReceipt>();
        var result = new EventController(ignored -> send).publish(event);
        assertThat(result.isDone()).isFalse();
        var receipt = new PublishReceipt(event.eventId(), event.runId(), "topic", 4, 29, "ACKNOWLEDGED");
        send.complete(receipt);
        assertThat(result.join().getStatusCode().value()).isEqualTo(200);
        assertThat(result.join().getBody()).isEqualTo(receipt);
    }

    @Test
    void ambiguousDeliveryIsNeverReportedAsAnAcknowledgment() {
        for (var error : new Exception[]{new TimeoutException(), new CompletionException(
                new org.apache.kafka.common.errors.TimeoutException("broker timeout"))}) {
            var result = new EventController(e -> CompletableFuture.failedFuture(error)).publish(event).join();
            assertThat(result.getStatusCode().value()).isEqualTo(504);
            assertThat(result.getBody()).isEqualTo(new EventController.Failure(event.eventId(), "TIMEOUT", "UNKNOWN"));
        }
    }

    @Test
    void immediateAndAsyncFailuresAreSanitized() {
        var error = new org.apache.kafka.common.KafkaException("sensitive details");
        var immediate = new EventController(e -> { throw error; });
        var async = new EventController(e -> CompletableFuture.failedFuture(error));
        for (var controller : new EventController[]{immediate, async}) {
            var response = controller.publish(event).join();
            assertThat(response.getStatusCode().value()).isEqualTo(503);
            assertThat(response.getBody()).isEqualTo(
                    new EventController.Failure(event.eventId(), "PUBLISH_FAILED", "UNCONFIRMED"));
        }
    }
}
