package com.pgaharwar.rtb.publish;

import java.util.concurrent.CompletableFuture;

import com.pgaharwar.rtb.event.BidRequestResultV1;

@FunctionalInterface
public interface EventPublisher {
    CompletableFuture<PublishReceipt> publish(BidRequestResultV1 event);
}
