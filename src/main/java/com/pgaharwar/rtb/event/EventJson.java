package com.pgaharwar.rtb.event;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.Locale;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.cfg.CoercionAction;
import tools.jackson.databind.cfg.CoercionInputShape;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.type.LogicalType;

/** The HTTP converter and Kafka publisher share a single wire contract. */
@Configuration(proxyBeanMethods = false)
public class EventJson {
    static final String UTC_MICROS = "uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'";

    // Jackson's Instant reader also accepts numeric epochs, which violate the v1 contract.
    public static final class ReceivedAtDeserializer extends ValueDeserializer<Instant> {
        private static final DateTimeFormatter FORMAT = DateTimeFormatter.ofPattern(UTC_MICROS, Locale.ROOT)
                .withResolverStyle(ResolverStyle.STRICT).withZone(ZoneOffset.UTC);

        @Override
        public Instant deserialize(JsonParser in, DeserializationContext context) {
            if (!in.hasToken(JsonToken.VALUE_STRING) || in.getString().length() != 27) {
                return context.reportInputMismatch(Instant.class, "Expected UTC with six fractional digits");
            }
            try {
                return FORMAT.parse(in.getString(), Instant::from);
            } catch (DateTimeParseException ex) {
                return context.reportInputMismatch(Instant.class, "Invalid received_at");
            }
        }
    }

    // For record constructors an absent parameter and an explicit JSON null need distinct handling.
    public static final class RunIdDeserializer extends ValueDeserializer<String> {
        @Override
        public String deserialize(JsonParser in, DeserializationContext context) {
            return context.readValue(in, String.class);
        }

        @Override
        public String getNullValue(DeserializationContext context) {
            return context.reportInputMismatch(String.class, "Omit run_id when there is no run");
        }

        @Override
        public String getAbsentValue(DeserializationContext context) {
            return null;
        }
    }

    @Bean
    public JsonMapper jsonMapper() {
        return JsonMapper.builder()
                .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
                .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
                        DeserializationFeature.FAIL_ON_IGNORED_PROPERTIES,
                        DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                        DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
                .withCoercionConfig(LogicalType.Textual, c -> c
                        .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                        .setCoercion(CoercionInputShape.Float, CoercionAction.Fail)
                        .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail))
                .withCoercionConfig(LogicalType.Enum, c ->
                        c.setCoercion(CoercionInputShape.Integer, CoercionAction.Fail))
                .build();
    }
}
