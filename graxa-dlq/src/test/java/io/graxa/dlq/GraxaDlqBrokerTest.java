package io.graxa.dlq;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * graxa-convert and the DLQ Manager on a real broker: the converter's jar (built by brokerTest) runs
 * twice, with dlqCopyRecord off (the default) and on, each failing one XML record into its DLQ. The
 * command line shows and re-drives the record of headers only from its input record, and the copy
 * as it is. Needs docker-compose's broker and Schema Registry: run with -PbrokerTest=true.
 */
@Tag("broker")
class GraxaDlqBrokerTest {
    private static final Duration WAIT = Duration.ofSeconds(120);
    private final String bootstrap = System.getenv().getOrDefault("GRAXA_TEST_BOOTSTRAP_SERVERS", "localhost:9092");
    private final String registry = System.getenv().getOrDefault("GRAXA_TEST_SCHEMA_REGISTRY_URL", "http://localhost:8081");
    private final Map<String, Object> client = Map.of("bootstrap.servers", bootstrap);
    private final String run = UUID.randomUUID().toString().substring(0, 8);
    private final String output = "graxa-test-out-" + run;
    private final String auditTopic = "graxa-test-audit-" + run;

    @Test void graxaConvertDlqRecordsAreReDrivenFromTheirInputOrAsCopies() throws Exception {
        var headersOnly = new App("headers-" + run, false);
        var copies = new App("copies-" + run, true);
        var topics = List.of(output, auditTopic, headersOnly.input, headersOnly.dlq, copies.input, copies.dlq);
        var dir = Files.createTempDirectory("graxa-test-");
        try (var admin = Admin.create(client)) {
            // A DLQ of copies must take the producer's max.request.size (graxa-convert's startup check).
            admin.createTopics(topics.stream().map(t -> t.equals(auditTopic)
                    ? new NewTopic(t, 1, (short) 1).configs(Map.of("cleanup.policy", "compact,delete"))
                    : t.equals(copies.dlq) ? new NewTopic(t, 1, (short) 1).configs(Map.of("max.message.bytes", "1179648"))
                    : new NewTopic(t, 1, (short) 1)).toList()).all().get();
            try {
                registerSchema();
                var yaml = dir.resolve("application.yaml");
                Files.writeString(yaml, """
                        graxa-dlq:
                          audit:
                            topic: %s
                          transactional-id: graxa-dlq-test-%s
                          dlqs:
                            - topic: %s
                              value-format: TEXT
                              allowed-targets: [%s]
                            - topic: %s
                              value-format: TEXT
                              allowed-targets: [%s]
                        """.formatted(auditTopic, run, headersOnly.dlq, headersOnly.input, copies.dlq, copies.input));
                headersOnly.start(dir);
                copies.start(dir);
                for (var app : List.of(headersOnly, copies)) {
                    try {
                        check(app, yaml);
                    } catch (AssertionError failure) {
                        throw new AssertionError(failure.getMessage() + "\ngraxa-convert " + app.id + " log:\n"
                                + Files.readString(dir.resolve(app.id + ".log")), failure);
                    }
                }
            } finally {
                try {
                    try {
                        headersOnly.stop();
                    } finally {
                        copies.stop();
                    }
                } finally {
                    try {
                        deleteSubject();
                    } finally {
                        admin.deleteTopics(topics).all().get();
                    }
                }
            }
        } finally {
            try (var files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
            }
        }
    }

    /** graxa-convert dead-letters one record; the command line shows it and re-drives it to the input. */
    private void check(App app, Path yaml) throws Exception {
        var sent = app.sendBrokenXml();
        var dead = read(app.dlq, 0, 1).getFirst();
        if (app.copy) {
            assertThat(dead.key()).isEqualTo(sent.key());
            assertThat(dead.value()).isEqualTo(sent.value());
        } else {
            assertThat(dead.key()).as("dlqCopyRecord false: headers only").isNull();
            assertThat(dead.value()).isNull();
            assertThat(text(dead.headers())).allMatch(h -> h.startsWith("__graxa.errors."));
        }
        JsonNode shown = AuditRecord.JSON.readTree(ShareGroupBrokerTest.cli(client, yaml, "messages", "--dlq", app.dlq, "--json"));
        assertThat(shown.get("reason").asString()).isEqualTo("XML_MALFORMED");
        assertThat(shown.get("writer").asString()).isEqualTo("graxa");
        if (app.copy) assertThat(shown.has("original")).isFalse();
        else assertThat(shown.get("original").get("value").asString()).isEqualTo("<broken");

        var result = AuditRecord.JSON.readTree(ShareGroupBrokerTest.cli(client, yaml, "redrive", "--dlq", app.dlq,
                "--offsets", "0:" + dead.offset(), "--user", "tester", "--execute", "--json"));
        assertThat(result.get("outcome").asString()).isEqualTo("OK");
        var copy = read(app.input, sent.offset() + 1, 1).getFirst();
        assertThat(copy.key()).isEqualTo(sent.key());
        assertThat(copy.value()).isEqualTo(sent.value());
        assertThat(text(copy.headers())).as("the producer's headers, no DLQ header").containsExactly("trace=t-1");
    }

    /** One graxa-convert process with its own input and DLQ, sharing the output topic. */
    private final class App {
        final String id;
        final String input;
        final String dlq;
        final boolean copy;
        private Process process;

        App(String id, boolean copy) {
            this.id = id;
            this.copy = copy;
            input = "graxa-test-xml-" + id;
            dlq = "graxa-test-dlq-" + id;
        }

        void start(Path dir) throws Exception {
            var routes = dir.resolve(id + ".yaml");
            Files.writeString(routes, """
                    applicationId: graxa-test-%s
                    dlqTopic: %s
                    dlqCopyRecord: %s
                    routes:
                      - from: %s
                        to: %s
                    """.formatted(id, dlq, copy, input, output));
            String java = ProcessHandle.current().info().command().orElse("java");
            var builder = new ProcessBuilder(java, "-jar", System.getProperty("graxa.convert.jar"))
                    .redirectErrorStream(true).redirectOutput(dir.resolve(id + ".log").toFile());
            builder.environment().putAll(Map.of("GRAXA_ROUTES_FILE", routes.toString(), "GRAXA_REPLICATION_FACTOR", "1",
                    "GRAXA_STATE_FILE", dir.resolve(id + ".state").toString(),
                    "GRAXA_KAFKA_BOOTSTRAP_SERVERS", bootstrap, "GRAXA_SR_SCHEMA_REGISTRY_URL", registry));
            process = builder.start();
        }

        ConsumerRecord<byte[], byte[]> sendBrokenXml() throws Exception {
            try (var producer = new KafkaProducer<>(client, new ByteArraySerializer(), new ByteArraySerializer())) {
                byte[] key = "k-1".getBytes(UTF_8);
                byte[] value = "<broken".getBytes(UTF_8);
                var sent = producer.send(new ProducerRecord<>(input, null, key, value,
                        new RecordHeaders().add("trace", "t-1".getBytes(UTF_8)))).get();
                return new ConsumerRecord<>(input, 0, sent.offset(), key, value);
            }
        }

        void stop() throws InterruptedException {
            if (process == null) return;
            process.destroy();
            if (!process.waitFor(30, TimeUnit.SECONDS) && !process.destroyForcibly().waitFor(30, TimeUnit.SECONDS))
                throw new IllegalStateException("graxa-convert " + id + " (pid " + process.pid() + ") did not stop");
        }
    }

    private void registerSchema() throws Exception {
        String schema = "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}";
        var response = registry(HttpRequest.newBuilder(URI.create(registry + "/subjects/" + output + "-value/versions"))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .POST(HttpRequest.BodyPublishers.ofString(AuditRecord.JSON.writeValueAsString(Map.of("schema", schema)))));
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    }

    /** Soft, then hard: Schema Registry deletes a subject for good only once soft-deleted. */
    private void deleteSubject() throws Exception {
        for (String query : List.of("", "?permanent=true")) {
            var response = registry(HttpRequest.newBuilder(URI.create(registry + "/subjects/" + output + "-value" + query)).DELETE());
            assertThat(response.statusCode()).as(response.body()).isIn(200, 404);
        }
    }

    private static HttpResponse<String> registry(HttpRequest.Builder request) throws Exception {
        try (var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()) {
            return http.send(request.timeout(Duration.ofSeconds(30)).build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    private List<ConsumerRecord<byte[], byte[]>> read(String topic, long from, int count) {
        try (var consumer = KafkaClients.consumer(client)) {
            var partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seek(partition, from);
            var found = new ArrayList<ConsumerRecord<byte[], byte[]>>();
            var deadline = Instant.now().plus(WAIT);
            while (found.size() < count && Instant.now().isBefore(deadline))
                consumer.poll(Duration.ofMillis(500)).forEach(found::add);
            assertThat(found).as("records in %s from %d", topic, from).hasSizeGreaterThanOrEqualTo(count);
            return found.subList(0, count);
        }
    }

    private static List<String> text(Iterable<Header> headers) {
        var all = new ArrayList<String>();
        headers.forEach(h -> all.add(h.key() + "=" + new String(h.value(), UTF_8)));
        return all;
    }
}
