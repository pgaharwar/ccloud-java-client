package com.pgaharwar.rtb.fixture;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.pgaharwar.rtb.event.BidRequestResultV1;
import com.pgaharwar.rtb.publish.EventPublisher;
import com.pgaharwar.rtb.publish.PublishReceipt;

record FixturePublisher(EventPublisher publisher) {
    private static final int WINDOW = 16;

    record Result(List<PublishReceipt> receipts, List<String> unconfirmed, int unsent) {}

    Result send(List<BidRequestResultV1> events) {
        var receipts = new ArrayList<PublishReceipt>();
        var unconfirmed = new ArrayList<String>();
        for (int start = 0; start < events.size(); start += WINDOW) {
            var batch = events.subList(start, Math.min(start + WINDOW, events.size()));
            var pending = batch.stream().map(this::sendOne).toList();
            for (int i = 0; i < pending.size(); i++) {
                var receipt = pending.get(i).join();
                if (receipt == null) {
                    unconfirmed.add(batch.get(i).eventId());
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
