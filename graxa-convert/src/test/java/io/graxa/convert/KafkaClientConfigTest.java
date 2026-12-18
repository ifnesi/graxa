package io.graxa.convert;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class KafkaClientConfigTest {
    @Test void oauthPropertiesPassThroughOverStreamDefaults() {
        var p = App.streamSettings("app", null, 1179648);
        var oauth = Map.<String, Object>of(
                "bootstrap.servers", "broker:9093",
                "security.protocol", "SASL_SSL",
                "sasl.mechanism", "OAUTHBEARER",
                "sasl.login.callback.handler.class",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler",
                "sasl.oauthbearer.token.endpoint.url", "https://idp.example.com/oauth2/token",
                "sasl.jaas.config", "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required"
                        + " clientId=\"graxa\" clientSecret=\"s\" scope=\"kafka\";");
        App.kafkaConnection(p, oauth);
        oauth.forEach((k, v) -> assertEquals(v, p.get(k), k));
        assertEquals("app", p.get("application.id"));
        assertEquals("exactly_once_v2", p.get("processing.guarantee"));
    }

    @Test void bootstrapServersAreRequired() {
        var e = assertThrows(IllegalStateException.class, () -> App.kafkaConnection(new Properties(), Map.of()));
        assertTrue(e.getMessage().contains("GRAXA_KAFKA_BOOTSTRAP_SERVERS"), e.getMessage());
    }

    @Test void replicationFactorDefaultsToTheBroker() {
        assertEquals(-1, App.streamSettings("app", null, 1).get("replication.factor"));
        assertEquals(3, App.streamSettings("app", "at_least_once", 1, 3).get("replication.factor"));
    }
}
