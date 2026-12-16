package com.pgaharwar.rtb.publish;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
public class ProducerConfiguration {
    public static final String TOPIC = "rtb.bid-request-results.v1";

    @Bean
    ProducerFactory<String, byte[]> producerFactory(@Value("${rtb.client-properties}") Path file)
            throws IOException {
        Properties settings = new Properties();
        try (Reader input = Files.newBufferedReader(file)) {
            settings.load(input);
        }
        return new DefaultKafkaProducerFactory<>(writerProperties(settings));
    }

    static Map<String, Object> writerProperties(Properties settings) {
        var config = deliveryProperties();
        for (String key : List.of("bootstrap.servers", "security.protocol", "sasl.mechanism", "sasl.jaas.config")) {
            String value = settings.getProperty(key, "").strip();
            if (value.isEmpty() || value.contains("<writer-") || value.contains("<bootstrap-host>")) {
                throw new IllegalStateException("Missing writer setting: " + key);
            }
            config.put(key, value);
        }
        if (!"SASL_SSL".equals(config.get("security.protocol")) || !"PLAIN".equals(config.get("sasl.mechanism"))) {
            throw new IllegalStateException("Expected SASL_SSL with PLAIN for Confluent Cloud");
        }
        return config;
    }

    public static Map<String, Object> deliveryProperties() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.CLIENT_ID_CONFIG, "rtb-java-producer");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15_000);
        return config;
    }

    @Bean
    KafkaTemplate<String, byte[]> kafkaTemplate(ProducerFactory<String, byte[]> factory) {
        KafkaTemplate<String, byte[]> template = new KafkaTemplate<>(factory);
        // Avoid logging failed record contents through the default producer listener.
        template.setProducerListener(null);
        return template;
    }

    @Bean
    EventPublisher eventPublisher(KafkaTemplate<String, byte[]> kafka, JsonMapper json) {
        return event -> kafka.send(TOPIC, event.eventId(), json.writeValueAsBytes(event))
                .thenApply(result -> PublishReceipt.acknowledged(event, result.getRecordMetadata()));
    }
}
