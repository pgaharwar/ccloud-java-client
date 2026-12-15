package com.pgaharwar.rtb.publish;

import java.util.concurrent.CompletableFuture;

import com.pgaharwar.rtb.event.BidRequestResultV1;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

@Service
public class KafkaEventPublisher implements EventPublisher {
    private final KafkaTemplate<String, byte[]> kafka;
    private final JsonMapper json;

    public KafkaEventPublisher(KafkaTemplate<String, byte[]> kafka, JsonMapper json) {
        this.kafka = kafka;
        this.json = json;
    }

    @Override
    public CompletableFuture<PublishReceipt> publish(BidRequestResultV1 event) {
        byte[] payload = json.writeValueAsBytes(event);
        return kafka.send(ProducerConfiguration.TOPIC, event.eventId(), payload)
                .thenApply(result -> PublishReceipt.acknowledged(event, result.getRecordMetadata()));
    }
}
