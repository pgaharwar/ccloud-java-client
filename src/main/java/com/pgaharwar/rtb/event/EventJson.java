package com.pgaharwar.rtb.event;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.Locale;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.ValueSerializer;
import tools.jackson.databind.cfg.CoercionAction;
import tools.jackson.databind.cfg.CoercionInputShape;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.module.SimpleModule;
import tools.jackson.databind.type.LogicalType;

/** The HTTP converter and Kafka publisher share a single wire contract. */
@Configuration(proxyBeanMethods = false)
public class EventJson {
    private static final DateTimeFormatter UTC_MICROS =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'", Locale.ROOT)
                    .withResolverStyle(ResolverStyle.STRICT);

    // For record constructors an absent parameter and an explicit JSON null need distinct handling.
    public static final class RunIdDeserializer extends ValueDeserializer<String> {
        @Override
        public String deserialize(JsonParser in, DeserializationContext context) {
            if (in.hasToken(JsonToken.VALUE_STRING)) {
                return in.getString();
            }
            return context.reportInputMismatch(String.class, "Expected a string run_id");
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
        SimpleModule time = new SimpleModule();
        time.addSerializer(Instant.class, new ValueSerializer<Instant>() {
            @Override
            public void serialize(Instant value, JsonGenerator out, SerializationContext context) {
                out.writeString(UTC_MICROS.format(value.atOffset(ZoneOffset.UTC)));
            }
        });
        time.addDeserializer(Instant.class, new ValueDeserializer<Instant>() {
            @Override
            public Instant deserialize(JsonParser in, DeserializationContext context) {
                if (in.hasToken(JsonToken.VALUE_STRING) && in.getString().length() == 27) {
                    try {
                        return LocalDateTime.parse(in.getString(), UTC_MICROS).toInstant(ZoneOffset.UTC);
                    } catch (DateTimeParseException ignored) {
                        // Report invalid calendar dates and invalid wire formats consistently.
                    }
                }
                return context.reportInputMismatch(Instant.class, "Expected UTC with six fractional digits");
            }
        });
        return JsonMapper.builder()
                .addModule(time)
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
