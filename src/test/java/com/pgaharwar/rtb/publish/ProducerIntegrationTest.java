package com.pgaharwar.rtb.publish;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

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
import org.springframework.core.io.ClassPathResource;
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
        var properties = ProducerConfiguration.deliveryProperties();
        properties.put("bootstrap.servers", BROKER.getBrokersAsString());
        return new DefaultKafkaProducerFactory<>(properties);
    }

    @AfterAll
    static void shutdownBroker() {
        BROKER.destroy();
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).timeout(Duration.ofSeconds(30));
    }

    private HttpResponse<String> post(String body) throws Exception {
        var request = request("/api/v1/events").header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String readResource(String name) throws IOException {
        return new ClassPathResource(name).getContentAsString(StandardCharsets.UTF_8);
    }

    @Test
    void swaggerDocumentsTheActualWireFieldsAndSmokeRequest() throws Exception {
        var ui = client.send(request("/swagger-ui/index.html").build(), HttpResponse.BodyHandlers.ofString());
        assertThat(ui.statusCode()).isEqualTo(200);
        var docs = client.send(request("/v3/api-docs").build(), HttpResponse.BodyHandlers.ofString());
        assertThat(docs.statusCode()).as(docs.body()).isEqualTo(200);
        var api = mapper.readTree(docs.body());
        var post = api.at("/paths/~1api~1v1~1events/post");
        assertThat(post.path("responses").propertyNames()).contains("200", "400", "503", "504");
        var ref = post.at("/requestBody/content/application~1json/schema/$ref").asString();
        assertThat(ref).isEqualTo("#/components/schemas/BidRequestResultV1");
        var schema = api.at(ref.substring(1));
        var sample = mapper.readTree(readResource("smoke-v1.json"));
        assertThat(schema.path("example")).isEqualTo(sample);
        assertThat(schema.path("properties").propertyNames()).containsExactlyInAnyOrderElementsOf(sample.propertyNames());
        var required = sample.propertyNames().stream().filter(name -> !name.equals("run_id")).toList();
        assertThat(schema.path("required").valueStream().map(node -> node.asString()).toList())
                .containsExactlyInAnyOrderElementsOf(required);
    }

    @Test
    void sendsOnlyValidEventsWithAndWithoutRunId() throws Exception {
        String smoke = readResource("smoke-v1.json");
        String golden = readResource("smoke-v1.golden.json").stripTrailing();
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
            checkInvalidRequests(valid);
            assertThat(probe.endOffsets(List.of(PARTITION)).get(PARTITION)).isZero();

            verifyDelivery(probe, smoke, golden, 0L);
            verifyDelivery(probe, smoke, golden, 1L); // Replay preserves the original UUID and bytes.
            long before = System.currentTimeMillis();
            String noRun = example();
            var id = UUID.fromString(mapper.readTree(noRun).get("event_id").asString());
            assertThat(id.version()).isEqualTo(7);
            assertThat(id.getMostSignificantBits() >>> 16).isBetween(before, System.currentTimeMillis());
            assertThat(id.variant()).isEqualTo(2);
            assertThat(mapper.readTree(noRun).has("run_id")).isFalse();
            var nextId = mapper.readTree(example()).get("event_id").asString();
            assertThat(nextId).isNotEqualTo(id.toString());
            verifyDelivery(probe, noRun, noRun, 2L);
            ObjectNode bid = valid.deepCopy();
            bid.put("event_id", nextId).put("request_id", "r".repeat(80))
                    .put("outcome", "NO_BID").put("duration_ms", 0)
                    .put("received_at", "2026-12-15T19:00:00.123456Z");
            verifyDelivery(probe, bid.toString(), bid.toString(), 3L);
            assertThat(probe.endOffsets(List.of(PARTITION)).get(PARTITION)).isEqualTo(4L);
        }
    }

    private String example() throws Exception {
        var result = client.send(request("/api/v1/events/example").build(), HttpResponse.BodyHandlers.ofString());
        assertThat(result.statusCode()).isEqualTo(200);
        return result.body();
    }

    private void checkInvalidRequests(ObjectNode valid) throws Exception {
        for (var patch : mapper.readTree(readResource("invalid-fields.json"))) {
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
        assertRejected(valid.deepCopy().put("outcome", "BID").toString());
        assertRejected(valid.deepCopy().put("duration_ms", 99).toString());
        assertRejected("{\"duration_ms\":100," + valid.toString().substring(1));
        assertRejected(valid + "{}");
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
