package io.graxa.dlq;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Pins what "one writer at a time" relies on: writers that share a transactional ID fence each other,
 * the newest initTransactions() settles the previous writer's transaction (a committed one stays, an
 * open one is aborted), and a fenced send or commit is what {@link RedriveService#fenced} recognizes.
 * Needs docker-compose's broker (GRAXA_TEST_BOOTSTRAP_SERVERS, default localhost:9092): run with
 * -PbrokerTest=true.
 */
@Tag("broker")
class SharedTransactionalIdBrokerTest {
    private final Map<String, Object> client = Map.of("bootstrap.servers",
            System.getenv().getOrDefault("GRAXA_TEST_BOOTSTRAP_SERVERS", "localhost:9092"));
    private final String run = UUID.randomUUID().toString().substring(0, 8);
    private final String topic = "txn-test-" + run;
    private final String id = "graxa-dlq-test-" + run;

    @Test void writersSharingAnIdFenceEachOtherAndSettleOpenTransactions() throws Exception {
        try (var admin = Admin.create(client)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
            try {
                try (var predecessor = producer()) {
                    predecessor.initTransactions();
                    predecessor.beginTransaction();
                    predecessor.send(record("committed")).get();
                    predecessor.commitTransaction();
                }
                var abandoned = producer();
                try {
                    abandoned.initTransactions();
                    abandoned.beginTransaction();
                    abandoned.send(record("abandoned")).get();
                    try (var next = producer()) {
                        next.initTransactions();   // aborts the abandoned transaction
                        try {
                            abandoned.send(record("stale")).get();
                            fail("a fenced producer could send");
                        } catch (Exception fenced) {
                            assertThat(RedriveService.fenced(fenced)).as("fenced send: %s", fenced).isTrue();
                        }
                        next.beginTransaction();
                        next.send(record("overtaken")).get();
                        try (var latest = producer()) {
                            latest.initTransactions();   // aborts next's open transaction
                            try {
                                next.commitTransaction();
                                fail("a fenced producer could commit");
                            } catch (Exception fenced) {
                                assertThat(RedriveService.fenced(fenced)).as("fenced commit: %s", fenced).isTrue();
                            }
                            latest.beginTransaction();
                            latest.send(record("latest")).get();
                            latest.commitTransaction();
                        }
                    }
                } finally {
                    abandoned.close(Duration.ZERO);
                }
                assertThat(committed()).containsExactly("committed", "latest");
            } finally {
                admin.deleteTopics(List.of(topic)).all().get();
            }
        }
    }

    private KafkaProducer<byte[], byte[]> producer() {
        var settings = new HashMap<>(client);
        settings.put("transactional.id", id);
        return new KafkaProducer<>(settings, new ByteArraySerializer(), new ByteArraySerializer());
    }

    private ProducerRecord<byte[], byte[]> record(String value) {
        return new ProducerRecord<>(topic, value.getBytes(UTF_8));
    }

    /** The values the app's read_committed reader sees, up to the last stable offset. */
    private List<String> committed() {
        try (var consumer = new KafkaConsumer<>(KafkaClients.consumerSettings(client), new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            var values = new ArrayList<String>();
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (consumer.position(partition) < end && System.nanoTime() < deadline)
                consumer.poll(Duration.ofMillis(500)).forEach(r -> values.add(new String(r.value(), UTF_8)));
            return values;
        }
    }
}
