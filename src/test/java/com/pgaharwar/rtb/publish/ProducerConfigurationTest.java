package com.pgaharwar.rtb.publish;

import java.util.Properties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProducerConfigurationTest {
    private static Properties testSettings() {
        var settings = new Properties();
        settings.setProperty("bootstrap.servers", "localhost:9092");
        settings.setProperty("security.protocol", "SASL_SSL");
        settings.setProperty("sasl.mechanism", "PLAIN");
        settings.setProperty("sasl.jaas.config", "test-only");
        return settings;
    }

    @Test
    void allowlistProtectsDeliverySettingsAndDiscardsConsumerOptions() {
        var settings = testSettings();
        settings.setProperty("acks", "0");
        settings.setProperty("group.id", "unused");
        settings.setProperty("interceptor.classes", "unused");
        assertThat(ProducerConfiguration.writerProperties(settings))
                .doesNotContainKeys("group.id", "interceptor.classes")
                .containsEntry("acks", "all")
                .containsEntry("enable.idempotence", true)
                .containsEntry("compression.type", "lz4")
                .containsEntry("max.in.flight.requests.per.connection", 5);
    }

    @Test
    void rejectsMissingCredentialsOrPlaintextWithoutEchoingValues() {
        var settings = testSettings();
        settings.setProperty("security.protocol", "PLAINTEXT");
        assertThatThrownBy(() -> ProducerConfiguration.writerProperties(settings))
                .isInstanceOf(IllegalStateException.class).hasMessageNotContaining("test-only");
        for (var key : testSettings().stringPropertyNames()) {
            var incomplete = testSettings();
            incomplete.remove(key);
            assertThatThrownBy(() -> ProducerConfiguration.writerProperties(incomplete))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining(key);
        }
    }
}
