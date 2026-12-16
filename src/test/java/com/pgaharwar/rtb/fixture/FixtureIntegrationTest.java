package com.pgaharwar.rtb.fixture;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import com.pgaharwar.rtb.event.BidRequestResultV1.Outcome;
import com.pgaharwar.rtb.publish.ProducerConfiguration;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import jakarta.validation.Validator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.convention.TestBean;
import tools.jackson.databind.json.JsonMapper;

import static com.pgaharwar.rtb.publish.ProducerConfiguration.TOPIC;
import static java.util.stream.Collectors.toMap;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext
class FixtureIntegrationTest {
    private static final EmbeddedKafkaKraftBroker BROKER = new EmbeddedKafkaKraftBroker(1, 8, TOPIC);

    @TempDir static Path runs;
    @LocalServerPort int port;
    @Autowired JsonMapper json;
    @Autowired Validator validator;

    @DynamicPropertySource
    static void settings(DynamicPropertyRegistry properties) {
        properties.add("rtb.runs-directory", () -> runs.toString());
    }

    @TestBean(enforceOverride = true)
    ProducerFactory<String, byte[]> producerFactory;

    static ProducerFactory<String, byte[]> producerFactory() throws Exception {
        BROKER.afterPropertiesSet();
        var config = ProducerConfiguration.deliveryProperties();
        config.put("bootstrap.servers", BROKER.getBrokersAsString());
        return new DefaultKafkaProducerFactory<>(config);
    }

    @AfterAll
    static void stop() {
        BROKER.destroy();
    }

    private final HttpClient client = HttpClient.newHttpClient();

    private tools.jackson.databind.JsonNode post(String path, int status) throws Exception {
        var uri = URI.create("http://127.0.0.1:" + port + "/api/v1/batches/" + path);
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(path + " " + response.body()).isEqualTo(status);
        return status == 200 ? json.readTree(response.body()) : null;
    }

    @Test
    void generatesVariableBatchesAndReplaysSavedEvents() throws Exception {
        post("bad_id", 400);
        post("demo?size=0", 400);
        post("demo?size=1001", 400);
        post("demo/replay", 404);
        post("fixture-001", 409);
        var initial = post("demo?size=237", 200);
        assertThat(initial.get("acknowledged").asInt()).isEqualTo(237);
        post("demo?size=237", 409);
        var saved = Fixture.load(runs.resolve("demo"), json, validator);
        var timeoutCount = saved.events().stream().filter(e -> e.outcome() == Outcome.TIMEOUT).count();
        assertThat(initial.get("timeouts").asLong()).isEqualTo(timeoutCount);
        var replay = post("demo/replay?timeoutsOnly=true", 200);
        assertThat(replay.get("acknowledged").asLong()).isEqualTo(timeoutCount);
        assertThat(post("one?size=1", 200).get("acknowledged").asInt()).isOne();
        assertThat(post("one/replay?timeoutsOnly=true", 200).get("selected").asInt()).isZero();
    }

    @Test
    void replayMatchesFrozenBytesAndAcknowledgedOffsets() throws Exception {
        var fixture = Fixture.load(Path.of("data/fixture-v1"), json, validator);
        var lines = Files.readAllLines(Path.of("data/fixture-v1.ndjson"));
        var all = fixture.events();
        var timeouts = all.stream().filter(e -> e.outcome() == Outcome.TIMEOUT).toList();
        var partitions = IntStream.range(0, 8).mapToObj(i -> new TopicPartition(TOPIC, i)).toList();
        var config = Map.<String, Object>of("bootstrap.servers", BROKER.getBrokersAsString(), "enable.auto.commit", false);
        try (var probe = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            probe.assign(partitions);
            probe.seekToEnd(partitions);
            long start = partitions.stream().mapToLong(probe::position).sum();
            for (var batch : List.of(all, all, timeouts)) {
                var result = post("fixture-001/replay?timeoutsOnly=" + (batch == timeouts), 200);
                assertThat(result.get("acknowledged").asInt()).isEqualTo(batch.size());
                assertThat(result.get("unconfirmed").asInt()).isZero();
                var bytes = batch.stream().collect(toMap(e -> e.eventId(), e -> lines.get(all.indexOf(e))));
                var offsets = new java.util.HashMap<String, Long>();
                while (!bytes.isEmpty()) {
                    var records = probe.poll(Duration.ofSeconds(10));
                    assertThat(records.isEmpty()).isFalse();
                    for (var record : records) {
                        assertThat(bytes.remove(record.key())).isEqualTo(record.value());
                        offsets.put(Integer.toString(record.partition()), record.offset());
                    }
                }
                offsets.forEach((partition, offset) ->
                        assertThat(result.get("last_offsets").get(partition).asLong()).isEqualTo(offset));
            }
            assertThat(probe.endOffsets(partitions).values().stream().mapToLong(Long::longValue).sum() - start)
                    .isEqualTo(210);
        }
    }
}
