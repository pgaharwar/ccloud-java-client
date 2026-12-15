package com.pgaharwar.rtb.publish;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.kafka.clients.producer.RecordMetadata;
import com.pgaharwar.rtb.event.BidRequestResultV1;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record PublishReceipt(String eventId, String runId, String topic, int partition, long offset, String status) {
    static PublishReceipt acknowledged(BidRequestResultV1 event, RecordMetadata metadata) {
        if (!metadata.hasOffset()) {
            throw new IllegalStateException("Missing Kafka acknowledgment offset");
        }
        return new PublishReceipt(event.eventId(), event.runId(), metadata.topic(),
                metadata.partition(), metadata.offset(), "ACKNOWLEDGED");
    }
}
