package com.pgaharwar.rtb.event;

import java.time.Instant;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.annotation.OptBoolean;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import tools.jackson.databind.annotation.JsonDeserialize;

/** One terminal bidder decision. A retry retains the event ID and the original payload. */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"schema_version", "event_id", "run_id", "request_id", "received_at",
        "exchange_id", "publisher_id", "region", "service_version", "deadline_ms", "duration_ms", "outcome"})
public record BidRequestResultV1(
        @Min(1) @Max(1) int schemaVersion,
        @NotNull @Pattern(regexp = "[a-z0-9-]{1,64}") String eventId,
        @JsonDeserialize(using = EventJson.RunIdDeserializer.class)
        @Pattern(regexp = "[a-z0-9-]{1,40}") String runId,
        @NotNull @Pattern(regexp = "[a-z0-9-]{1,80}") String requestId,
        @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'",
                timezone = "UTC", lenient = OptBoolean.FALSE)
        @NotNull Instant receivedAt,
        @Positive int exchangeId,
        @Positive long publisherId,
        @NotNull @Pattern(regexp = "[a-z0-9-]{1,32}") String region,
        @NotNull @Pattern(regexp = "[a-zA-Z0-9._+-]{1,32}") String serviceVersion,
        @Min(1) @Max(10_000) int deadlineMs,
        @JsonProperty(value = "duration_ms", required = true) @Min(0) int durationMs,
        @NotNull Outcome outcome
) {
    public enum Outcome { BID, NO_BID, ERROR, TIMEOUT }

    @JsonIgnore
    @AssertTrue(message = "TIMEOUT must end at the deadline; other outcomes must finish before it")
    public boolean isTimingValid() {
        return outcome == Outcome.TIMEOUT ? durationMs == deadlineMs : durationMs < deadlineMs;
    }
}
