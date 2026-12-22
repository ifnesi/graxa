package io.graxa.convert;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Pins what graxa-convert relies on in Kafka Streams' DLQ (KIP-1034), on a real broker
 * (GRAXA_TEST_BOOTSTRAP_SERVERS, default localhost:9092): the DLQ record shares the outputs'
 * exactly-once transaction, and a DLQ record too large to send stops the app with its size error
 * (DeadLetter.Production; Streams 8.4.1 alone recurses into a StackOverflowError).
 */
@Tag("broker")
class DeadLetterBrokerTest {
    private final String bootstrap = System.getenv().getOrDefault("GRAXA_TEST_BOOTSTRAP_SERVERS", "localhost:9092");
    private final String id = UUID.randomUUID().toString().substring(0, 8);
    private final String in = "dlqtest-in-" + id, out = "dlqtest-out-" + id, dlq = "dlqtest-dlq-" + id;
    private final String scope = "dlq-broker-" + id;
    private final List<KafkaStreams> apps = new ArrayList<>();

    @AfterEach void cleanUp() throws Exception {
        apps.forEach(app -> app.close(Duration.ofSeconds(10)));
        try (var admin = admin()) { admin.deleteTopics(List.of(in, out, dlq)).all().get(); }
        MockSchemaRegistry.dropScope(scope);
    }

    @Test void aDlqRecordCommitsWithTheOutputInOneTransaction() throws Exception {
        topics();
        send("<E><id>1</id></E>", "<broken");
        start(App.producerMaxRequestSize(), "20000", new AtomicReference<>());
        await(() -> count(out, "read_uncommitted") == 1 && count(dlq, "read_uncommitted") == 1, "both records written");
        assertEquals(0, count(out, "read_committed"), "the output waits for the commit");
        assertEquals(0, count(dlq, "read_committed"), "so does the DLQ record");
        assertNull(committedOffset(), "and so does the input's offset");
        await(() -> committedOffset() != null, "the commit");
        // One transaction: output, DLQ record and offset are all there at once, each exactly once.
        assertEquals(List.of(1, 1, 2L), List.of(count(out, "read_committed"), count(dlq, "read_committed"), committedOffset()));
    }

    @Test void theStartupCheckNamesAMissingDlq() throws Exception {
        topics();
        try (var admin = admin()) {
            assertDoesNotThrow(() -> App.describeDlq(admin, dlq));
            String missing = "dlqtest-missing-" + id;
            var e = assertThrows(IllegalStateException.class, () -> App.describeDlq(admin, missing));
            assertEquals("Cannot describe DLQ topic " + missing, e.getMessage());
            assertNotNull(e.getCause(), "the Admin error is kept");
        }
    }

    @Test void aDlqRecordTooLargeToSendStopsTheAppWithItsSizeErrorThenIsWrittenOnce() throws Exception {
        topics();
        send("<E><id>1</id></E>", "<broken" + "x".repeat(3000));   // a good input first, in the same transaction
        var failure = new AtomicReference<Throwable>();
        var small = start(2500, "1000", failure);
        await(() -> small.state() == KafkaStreams.State.ERROR, "the app stops");
        boolean tooLarge = false;
        for (Throwable t = failure.get(); t != null; t = t.getCause()) {
            assertFalse(t instanceof StackOverflowError, "no recursion: " + failure.get());
            tooLarge |= t instanceof RecordTooLargeException;
        }
        assertTrue(tooLarge, String.valueOf(failure.get()));
        assertEquals(List.of(0, 0), List.of(count(out, "read_committed"), count(dlq, "read_committed")), "nothing committed");
        assertNull(committedOffset(), "both inputs will be read again");
        // Fixed (a larger max.request.size), both inputs are processed again, each exactly once.
        start(App.producerMaxRequestSize(), "1000", new AtomicReference<>());
        await(() -> Long.valueOf(2).equals(committedOffset()), "both inputs committed after the fix");
        assertEquals(List.of(1, 1), List.of(count(out, "read_committed"), count(dlq, "read_committed")));
    }

    /** The application's committed offset on the input, or null. */
    private Long committedOffset() {
        try (var admin = admin()) {
            var offset = admin.listConsumerGroupOffsets("dlqtest-" + id).partitionsToOffsetAndMetadata().get()
                    .get(new TopicPartition(in, 0));
            return offset == null ? null : offset.offset();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private KafkaStreams start(int requestSize, String commitInterval, AtomicReference<Throwable> failure) throws Exception {
        var routes = new Routes("dlqtest-" + id, dlq, List.of(new Routes.Route(in, out, null, null, null, null)));
        var registry = MockSchemaRegistry.getClientForScope(scope);
        registry.register(out + "-value", new AvroSchema("""
                {"type":"record","name":"E","fields":[{"name":"id","type":"int"}]}"""));
        Properties p = App.settings(dlq, Map.of("bootstrap.servers", bootstrap), routes.applicationId(), null,
                requestSize, 1, null);
        p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, commitInterval);
        p.put(StreamsConfig.producerPrefix("transaction.timeout.ms"), "60000");
        p.put(StreamsConfig.consumerPrefix("auto.offset.reset"), "earliest");
        p.put(StreamsConfig.STATE_DIR_CONFIG, System.getProperty("java.io.tmpdir") + "/dlqtest-" + id + "-" + apps.size());
        var app = new KafkaStreams(App.topology(routes, registry, Map.of("schema.registry.url", "mock://" + scope),
                XmlToAvro::parse, new GenericAvroSerde(registry), topic -> requestSize), p);
        app.setUncaughtExceptionHandler(e -> { failure.set(e); return App.onStreamFailure(e); });
        apps.add(app);
        app.start();
        return app;
    }

    private Admin admin() { return Admin.create(Map.of("bootstrap.servers", bootstrap)); }

    private void topics() throws Exception {
        try (var admin = admin()) {
            admin.createTopics(List.of(in, out, dlq).stream().map(t -> new NewTopic(t, 1, (short) 1)).toList()).all().get();
        }
    }

    private void send(String... values) throws Exception {
        try (var producer = new KafkaProducer<String, String>(Map.of("bootstrap.servers", bootstrap),
                new StringSerializer(), new StringSerializer())) {
            for (String v : values) producer.send(new ProducerRecord<>(in, "k", v)).get();
        }
    }

    /** Records in partition 0 that a consumer with this isolation level can read. */
    private int count(String topic, String isolation) {
        try (var consumer = new KafkaConsumer<>(Map.<String, Object>of("bootstrap.servers", bootstrap,
                "isolation.level", isolation), new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var tp = new TopicPartition(topic, 0);
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            long end = consumer.endOffsets(List.of(tp)).get(tp);
            int n = 0;
            long deadline = System.currentTimeMillis() + 10_000;
            while (consumer.position(tp) < end && System.currentTimeMillis() < deadline)
                n += consumer.poll(Duration.ofMillis(200)).count();
            return n;
        }
    }

    private static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 90_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) fail("timed out waiting: " + what);
            Thread.sleep(500);
        }
    }
}
