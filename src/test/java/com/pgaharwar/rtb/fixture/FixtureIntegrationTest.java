package com.pgaharwar.rtb.fixture;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import com.pgaharwar.rtb.event.BidRequestResultV1.Outcome;
import com.pgaharwar.rtb.publish.EventPublisher;
import com.pgaharwar.rtb.publish.ProducerConfiguration;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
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

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@DirtiesContext
class FixtureIntegrationTest {
    private static final EmbeddedKafkaKraftBroker BROKER = new EmbeddedKafkaKraftBroker(1, 8, TOPIC);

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

    @Test
    void replayMatchesFrozenBytesAndAcknowledgedOffsets(@Autowired JsonMapper json,
                                                         @Autowired EventPublisher publisher) throws Exception {
        var fixture = Fixture.load(Path.of("data/fixture-v1"), json);
        var lines = Files.readAllLines(Path.of("data/fixture-v1.ndjson"));
        var all = fixture.events();
        var timeouts = all.stream().filter(e -> e.outcome() == Outcome.TIMEOUT).toList();
        var sender = new FixturePublisher(publisher);
        var partitions = IntStream.range(0, 8).mapToObj(i -> new TopicPartition(TOPIC, i)).toList();
        var config = Map.<String, Object>of("bootstrap.servers", BROKER.getBrokersAsString(), "enable.auto.commit", false);
        try (var probe = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            probe.assign(partitions);
            probe.seekToBeginning(partitions);
            for (var batch : List.of(all, all, timeouts)) {
                var result = sender.send(batch);
                assertThat(result.unconfirmed()).isEmpty();
                assertThat(result.receipts()).hasSize(batch.size());
                var expected = result.receipts().stream().collect(toMap(
                        ack -> ack.partition() + ":" + ack.offset(), ack -> ack.eventId()));
                var bytes = batch.stream().collect(toMap(e -> e.eventId(), e -> lines.get(all.indexOf(e))));
                while (!expected.isEmpty()) {
                    var records = probe.poll(Duration.ofSeconds(10));
                    assertThat(records.isEmpty()).isFalse();
                    for (var record : records) {
                        assertThat(expected.remove(record.partition() + ":" + record.offset())).isEqualTo(record.key());
                        assertThat(bytes.remove(record.key())).isEqualTo(record.value());
                    }
                }
                assertThat(bytes).isEmpty();
            }
            assertThat(probe.endOffsets(partitions).values().stream().mapToLong(Long::longValue).sum()).isEqualTo(210);
        }
    }
}
