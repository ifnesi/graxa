package io.graxa.common;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ClientConfigTest {
    @Test void mapsEnvironmentNamesToProperties() {
        assertEquals("sasl.mechanism", ClientConfig.propertyName("SASL_MECHANISM"));
        assertEquals("sasl.oauthbearer.token.endpoint.url", ClientConfig.propertyName("SASL_OAUTHBEARER_TOKEN_ENDPOINT_URL"));
        assertEquals("extension_logicalCluster".toLowerCase(), ClientConfig.propertyName("EXTENSION__LOGICALCLUSTER"));
        assertEquals("a-b.c", ClientConfig.propertyName("A___B_C"));
    }

    @Test void environmentOverridesFileAndPrefixesStaySeparate(@TempDir Path dir) throws Exception {
        Path file = Files.writeString(dir.resolve("kafka.properties"), """
                bootstrap.servers=file:9092
                security.protocol=SASL_SSL
                """);
        var env = Map.of(
                "GRAXA_KAFKA_CONFIG_FILE", file.toString(),
                "GRAXA_KAFKA_BOOTSTRAP_SERVERS", "env:9092",
                "GRAXA_SR_SCHEMA_REGISTRY_URL", "https://sr:8081",
                "GRAXA_SR_BEARER_AUTH_CREDENTIALS_SOURCE", "OAUTHBEARER",
                "KAFKA_PORT", "tcp://10.0.0.1:9092"); // a Kubernetes service link, never a property
        var kafka = ClientConfig.kafka(env);
        assertEquals(Map.of("bootstrap.servers", "env:9092", "security.protocol", "SASL_SSL"), kafka);
        var sr = ClientConfig.schemaRegistry(env);
        assertEquals(Map.of("schema.registry.url", "https://sr:8081", "bearer.auth.credentials.source", "OAUTHBEARER"), sr);
    }

    @Test void resolvesSecretsWithConfigProviders(@TempDir Path dir) throws Exception {
        Path secrets = Files.writeString(dir.resolve("secrets.properties"), "secret=s3cr\"et\n");
        var env = Map.of(
                "GRAXA_SR_CONFIG_PROVIDERS", "file",
                "GRAXA_SR_CONFIG_PROVIDERS_FILE_CLASS", "org.apache.kafka.common.config.provider.FileConfigProvider",
                "GRAXA_SR_BEARER_AUTH_CLIENT_SECRET", "${file:" + secrets + ":secret}");
        var sr = ClientConfig.schemaRegistry(env);
        assertEquals("s3cr\"et", sr.get("bearer.auth.client.secret"));
        assertFalse(sr.keySet().stream().anyMatch(k -> k.startsWith("config.providers")), sr::toString);
    }

    @Test void requireNamesTheVariable() {
        var e = assertThrows(IllegalStateException.class,
                () -> ClientConfig.require(Map.of(), "bootstrap.servers", ClientConfig.KAFKA_PREFIX));
        assertTrue(e.getMessage().contains("GRAXA_KAFKA_BOOTSTRAP_SERVERS"), e.getMessage());
    }

    @Test void redactsSecrets() {
        var safe = ClientConfig.redacted(Map.of("sasl.jaas.config", "x", "basic.auth.user.info", "u:p",
                "bearer.auth.client.secret", "s", "ssl.key.password", "k", "ssl.keystore.key", "pem",
                "bootstrap.servers", "b:9092"));
        assertEquals("b:9092", safe.get("bootstrap.servers"));
        assertEquals(1, safe.values().stream().filter("b:9092"::equals).count());
    }

    @Test
    void redactionHidesCredentialsInsideUrls() {
        var safe = ClientConfig.redacted(Map.of(
                "schema.registry.url", "https://svc-user:s3cret@sr-1.example.com,https://svc-user:s3cret@sr-2.example.com/x",
                "bootstrap.servers", "b:9092"));
        assertEquals("https://[hidden]@sr-1.example.com,https://[hidden]@sr-2.example.com/x", safe.get("schema.registry.url"));
        assertEquals("b:9092", safe.get("bootstrap.servers"));
    }
}
