package io.graxa.dlq;

import io.graxa.common.ClientConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaClientsTest {
    static List<Map<String, Object>> securitySettings() {
        return List.of(
                Map.of("bootstrap.servers", "broker:9092", "security.protocol", "SASL_SSL",
                        "sasl.mechanism", "PLAIN",
                        "sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"p\\\"q\";",
                        "ssl.truststore.type", "PEM", "ssl.truststore.location", "/tls/ca.crt"),
                Map.of("bootstrap.servers", "broker:9092", "security.protocol", "SASL_SSL",
                        "sasl.mechanism", "SCRAM-SHA-512",
                        "sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"u\" password=\"p\";"),
                Map.of("bootstrap.servers", "pkc-1.example.cloud:9092", "security.protocol", "SASL_SSL",
                        "sasl.mechanism", "OAUTHBEARER",
                        "sasl.login.callback.handler.class", "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler",
                        "sasl.oauthbearer.token.endpoint.url", "https://idp.example.com/oauth2/token",
                        "sasl.jaas.config", "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required "
                                + "clientId=\"graxa\" clientSecret=\"s\" scope=\"kafka\" "
                                + "extension_logicalCluster=\"lkc-1\" extension_identityPoolId=\"pool-1\";"),
                Map.of("bootstrap.servers", "broker:9093", "security.protocol", "SSL",
                        "ssl.keystore.type", "PEM", "ssl.keystore.location", "/tls/client.pem",
                        "ssl.truststore.type", "PEM", "ssl.truststore.location", "/tls/ca.crt"));
    }

    @ParameterizedTest
    @MethodSource("securitySettings")
    void clientSecurityPassesThroughUnchanged(Map<String, Object> client) {
        var config = mock(DlqProperties.class);
        when(config.transactionalId()).thenReturn("graxa-dlq");
        for (var settings : List.of(KafkaClients.settings(client), KafkaClients.consumerSettings(client),
                KafkaClients.producerSettings(client, config))) {
            assertThat(settings).containsAllEntriesOf(client);
        }
    }

    @Test void actionsAreTransactionalAndReadersOnlySeeCommittedRecords() {
        // The app's own guarantees win over anything in the client properties.
        var client = new HashMap<String, Object>(Map.of("bootstrap.servers", "broker:9092",
                "isolation.level", "read_uncommitted", "enable.auto.commit", "true", "auto.offset.reset", "latest",
                "acks", "1", "enable.idempotence", "false", "transactional.id", "other"));
        var config = mock(DlqProperties.class);
        when(config.transactionalId()).thenReturn("test-actions");
        var producer = KafkaClients.producerSettings(client, config);
        assertThat(producer.get("transactional.id")).isEqualTo("test-actions");
        assertThat(producer.get("acks")).isEqualTo("all");
        assertThat(producer.get("enable.idempotence")).isEqualTo(true);
        var consumer = KafkaClients.consumerSettings(client);
        assertThat(consumer.get("isolation.level")).isEqualTo("read_committed");
        assertThat(consumer.get("enable.auto.commit")).isEqualTo(false);
        assertThat(consumer.get("auto.offset.reset")).isEqualTo("earliest");
        assertThat(client.get("isolation.level")).as("input map untouched").isEqualTo("read_uncommitted");
    }

    @Test void missingBootstrapServersNamesTheVariable() {
        assertThatThrownBy(() -> KafkaClients.settings(Map.of("security.protocol", "SSL")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(ClientConfig.KAFKA_PREFIX + "BOOTSTRAP_SERVERS");
    }

    @Test void environmentVariablesBecomeClientProperties() {
        var client = ClientConfig.kafka(Map.of("GRAXA_KAFKA_BOOTSTRAP_SERVERS", "broker:9092",
                "GRAXA_KAFKA_SASL_MECHANISM", "OAUTHBEARER", "GRAXA_DLQ_UI_PAGESIZE", "10"));
        assertThat(KafkaClients.consumerSettings(client))
                .containsEntry("bootstrap.servers", "broker:9092")
                .containsEntry("sasl.mechanism", "OAUTHBEARER")
                .doesNotContainKey("dlq.ui.pagesize");
    }
}
