package com.pgaharwar.rtb.publish;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import com.pgaharwar.rtb.event.BidRequestResultV1;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.convention.TestBean;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import static com.pgaharwar.rtb.publish.ProducerConfiguration.TOPIC;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext
class ProducerIntegrationTest {
    private static final EmbeddedKafkaKraftBroker BROKER = new EmbeddedKafkaKraftBroker(1, 1, TOPIC);
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private final HttpClient client = HttpClient.newHttpClient();
    @LocalServerPort int port;
    @Autowired JsonMapper mapper;

    // Replace the entire factory so this test never reads a developer's client.properties.
    @TestBean(enforceOverride = true)
    ProducerFactory<String, byte[]> producerFactory;

    static ProducerFactory<String, byte[]> producerFactory() throws Exception {
        BROKER.afterPropertiesSet();
        var properties = ProducerConfiguration.writerProperties(ProducerConfigurationTest.testSettings());
        properties.put("bootstrap.servers", BROKER.getBrokersAsString());
        properties.put("security.protocol", "PLAINTEXT");
        properties.remove("sasl.jaas.config");
        properties.remove("sasl.mechanism");
        return new DefaultKafkaProducerFactory<>(properties);
    }

    @AfterAll
    static void shutdownBroker() {
        BROKER.destroy();
    }

    private HttpResponse<String> post(String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/v1/events"))
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void validateThenTraceHttpThroughKafkaWithAndWithoutARunId() throws Exception {
        String smoke = Files.readString(Path.of("data/smoke-v1.json"));
        String golden = Files.readString(Path.of("data/smoke-v1.golden.json")).stripTrailing();
        var event = mapper.readValue(smoke, BidRequestResultV1.class);
        assertThat(mapper.writeValueAsString(event)).isEqualTo(golden);
        assertThat(mapper.readValue(golden, BidRequestResultV1.class)).isEqualTo(event);

        var config = Map.<String, Object>of("bootstrap.servers", BROKER.getBrokersAsString(),
                "enable.auto.commit", false);
        try (var probe = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer())) {
            probe.assign(List.of(PARTITION));
            probe.seekToBeginning(List.of(PARTITION));
            assertThat(probe.endOffsets(List.of(PARTITION)).get(PARTITION)).isZero();

            ObjectNode valid = (ObjectNode) mapper.readTree(smoke);
            for (var patch : mapper.readTree(Files.readString(Path.of("contracts/invalid-fields.json")))) {
                ObjectNode bad = valid.deepCopy();
                bad.setAll((ObjectNode) patch);
                assertRejected(bad.toString());
            }
            for (String field : valid.propertyNames()) {
                if (field.equals("run_id")) continue;
                ObjectNode bad = valid.deepCopy();
                bad.remove(field);
                assertRejected(bad.toString());
            }
            assertRejected(golden.replace("TIMEOUT", "BID"));
            assertRejected(golden.replace("\"duration_ms\":100", "\"duration_ms\":99"));
            assertRejected(golden.replaceFirst("\\{", "{\"duration_ms\":100,"));
            assertRejected(golden + "{}");
            assertThat(probe.endOffsets(List.of(PARTITION)).get(PARTITION)).isZero();

            String noRun = golden.replace("\"run_id\":\"smoke-001\",", "")
                    .replace("smoke-001-000001", "standalone-001")
                    .replace("TIMEOUT", "NO_BID").replace("\"duration_ms\":100", "\"duration_ms\":0");
            assertThat(mapper.readValue(noRun, BidRequestResultV1.class).runId()).isNull();
            verifyDelivery(probe, smoke, golden, 0L);
            verifyDelivery(probe, noRun, noRun, 1L);
            assertThat(probe.endOffsets(List.of(PARTITION)).get(PARTITION)).isEqualTo(2L);
        }
    }

    private void assertRejected(String json) throws Exception {
        var result = post(json);
        assertThat(result.statusCode()).as("response for %s: %s", json, result.body()).isEqualTo(400);
    }

    private void verifyDelivery(KafkaConsumer<String, byte[]> probe, String request, String expected, long offset)
            throws Exception {
        var result = post(request);
        assertThat(result.statusCode()).as(result.body()).isEqualTo(200);
        var receipt = mapper.readTree(result.body());
        var event = mapper.readTree(expected);
        assertThat(receipt.get("event_id")).isEqualTo(event.get("event_id"));
        assertThat(receipt.get("run_id")).isEqualTo(event.get("run_id"));
        assertThat(receipt.get("status").asString()).isEqualTo("ACKNOWLEDGED");
        assertThat(receipt.get("topic").asString()).isEqualTo(TOPIC);
        assertThat(receipt.get("partition").asInt()).isZero();
        assertThat(receipt.get("offset").asLong()).isEqualTo(offset);
        var records = probe.poll(Duration.ofSeconds(10)).records(PARTITION);
        assertThat(records).hasSize(1);
        var record = records.getFirst();
        assertThat(record.offset()).isEqualTo(offset);
        assertThat(record.key()).isEqualTo(event.get("event_id").asString());
        assertThat(record.value()).isEqualTo(expected.getBytes(StandardCharsets.UTF_8));
    }
}
