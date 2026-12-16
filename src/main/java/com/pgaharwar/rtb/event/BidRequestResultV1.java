package com.pgaharwar.rtb.event;

import java.time.Instant;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import tools.jackson.databind.annotation.JsonDeserialize;

/** One terminal bidder decision. A retry retains the event ID and the original payload. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record BidRequestResultV1(
        @JsonProperty(value = "schema_version", required = true) @Min(1) @Max(1) int schemaVersion,
        @JsonProperty("event_id") @NotNull
        @Schema(format = "uuid", description = "Lowercase UUID v7. Reuse the original ID and payload for retries.")
        @Pattern(regexp = "[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
        String eventId,
        @JsonProperty("run_id")
        @Schema(description = "Omit outside a simulation. Explicit null is invalid.")
        @JsonDeserialize(using = EventJson.RunIdDeserializer.class)
        @Pattern(regexp = "[a-z0-9-]{1,40}") String runId,
        @JsonProperty("request_id") @NotNull
        @Schema(description = "Original bidder request reference, preserved as text.")
        @Pattern(regexp = "[a-z0-9-]{1,80}") String requestId,
        @JsonProperty("received_at")
        @Schema(description = "UTC bidder arrival time with six fractional digits and a trailing Z")
        @JsonFormat(pattern = EventJson.UTC_MICROS, timezone = "UTC", shape = JsonFormat.Shape.STRING)
        @JsonDeserialize(using = EventJson.ReceivedAtDeserializer.class)
        @NotNull Instant receivedAt,
        @JsonProperty(value = "exchange_id", required = true) @Positive int exchangeId,
        @JsonProperty(value = "publisher_id", required = true) @Positive long publisherId,
        @NotNull @Pattern(regexp = "[a-z0-9-]{1,32}") String region,
        @JsonProperty("service_version") @NotNull @Pattern(regexp = "[a-zA-Z0-9._+-]{1,32}") String serviceVersion,
        @JsonProperty(value = "deadline_ms", required = true) @Min(1) @Max(10_000) int deadlineMs,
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
