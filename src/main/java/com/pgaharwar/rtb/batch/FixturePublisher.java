package com.pgaharwar.rtb.batch;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.pgaharwar.rtb.event.BidRequestResultV1;
import com.pgaharwar.rtb.publish.EventPublisher;
import com.pgaharwar.rtb.publish.PublishReceipt;

import static com.pgaharwar.rtb.publish.ProducerConfiguration.TOPIC;

public record FixturePublisher(EventPublisher publisher) {
    private static final int WINDOW = 16;

    public record Result(List<PublishReceipt> receipts, List<String> unconfirmed, int unsent) {}

    public Result send(List<BidRequestResultV1> events) {
        var offsets = new HashSet<String>();
        var receipts = new ArrayList<PublishReceipt>();
        var unconfirmed = new ArrayList<String>();
        for (int start = 0; start < events.size(); start += WINDOW) {
            var batch = events.subList(start, Math.min(start + WINDOW, events.size()));
            var pending = batch.stream().map(this::sendOne).toList();
            for (int i = 0; i < pending.size(); i++) {
                var receipt = pending.get(i).join();
                var event = batch.get(i);
                if (receipt == null || !event.eventId().equals(receipt.eventId()) || !event.runId().equals(receipt.runId())
                        || !TOPIC.equals(receipt.topic()) || !"ACKNOWLEDGED".equals(receipt.status())
                        || receipt.partition() < 0 || receipt.offset() < 0
                        || !offsets.add(receipt.partition() + ":" + receipt.offset())) {
                    unconfirmed.add(event.eventId());
                } else {
                    receipts.add(receipt);
                }
            }
            // Drain every outstanding send, then stop scheduling on ambiguous delivery.
            if (!unconfirmed.isEmpty()) break;
        }
        return new Result(receipts, unconfirmed, events.size() - receipts.size() - unconfirmed.size());
    }

    private CompletableFuture<PublishReceipt> sendOne(BidRequestResultV1 event) {
        try {
            return publisher.publish(event).orTimeout(20, TimeUnit.SECONDS).exceptionally(error -> null);
        } catch (org.apache.kafka.common.KafkaException | org.springframework.kafka.KafkaException failure) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
