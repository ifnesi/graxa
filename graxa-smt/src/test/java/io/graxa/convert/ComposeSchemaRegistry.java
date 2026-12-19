package io.graxa.convert;

import io.confluent.connect.avro.AvroConverter;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * Tests using it are tagged {@value #TAG} and run by the registryTest task, never by test.
 * The Schema Registry of docker-compose.yml (docker compose up -d broker schema-registry). Each test
 * takes unique topic names, so its subjects never meet another test's, and deletes them afterwards.
 */
final class ComposeSchemaRegistry implements AutoCloseable {
    static final String TAG = "registry";
    static final String URL = System.getenv().getOrDefault("GRAXA_TEST_SCHEMA_REGISTRY_URL", "http://localhost:8081");

    final SchemaRegistryClient client = new CachedSchemaRegistryClient(URL, 100);
    private final List<String> subjects = new ArrayList<>();

    ComposeSchemaRegistry() {
        try {
            client.getAllSubjects();
        } catch (Exception e) {
            fail("Schema Registry not reachable at " + URL + ": start it with "
                    + "`docker compose up -d broker schema-registry` (" + e.getMessage() + ")");
        }
    }

    /** A topic name unique to this run; its -key and -value subjects are deleted on close. */
    String topic(String name) {
        String topic = "graxa-smt-test." + name + "." + UUID.randomUUID();
        subjects.add(topic + "-key");
        subjects.add(topic + "-value");
        return topic;
    }

    AvroConverter converter(boolean isKey, boolean autoRegister, boolean useLatest) {
        var converter = new AvroConverter(client);
        converter.configure(Map.of("schema.registry.url", URL,
                "auto.register.schemas", String.valueOf(autoRegister),
                "use.latest.version", String.valueOf(useLatest)), isKey);
        return converter;
    }

    /** Tries every subject, then closes the client; rethrows the first failure with the rest suppressed. */
    @Override
    public void close() throws Exception {
        Exception failure = null;
        try {
            for (String subject : subjects) {
                try {
                    if (!client.getAllSubjects().contains(subject)) continue;
                    client.deleteSubject(subject);
                    client.deleteSubject(subject, true);
                } catch (Exception e) {
                    if (failure == null) failure = e; else failure.addSuppressed(e);
                }
            }
        } finally {
            try {
                client.close();
            } catch (Exception e) {
                if (failure == null) failure = e; else failure.addSuppressed(e);
            }
        }
        if (failure != null) throw failure;
    }
}
