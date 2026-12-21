package io.graxa.dlq;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;

import static io.graxa.dlq.DlqMessage.Location;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins the KIP-1191 share group DLQ contract to the broker we ship against, then acts on a header-only
 * DLQ record with the web app's services and the command line in turn, sharing one transactional ID:
 * each sees the other's writes, and the CLI re-drives the record from its source topic. With the
 * copy on, pins what the broker copies and that the app still re-drives the original. Needs
 * docker-compose's broker (GRAXA_TEST_BOOTSTRAP_SERVERS, default localhost:9092) and finalizes
 * share.version=2 there: run with -PbrokerTest=true.
 */
@Tag("broker")
class ShareGroupBrokerTest {
    private static final Duration WAIT = Duration.ofSeconds(60);
    private final Map<String, Object> client = Map.of("bootstrap.servers",
            System.getenv().getOrDefault("GRAXA_TEST_BOOTSTRAP_SERVERS", "localhost:9092"));
    private final String run = UUID.randomUUID().toString().substring(0, 8);
    private final String source = "qfk-test-" + run;
    private final String dlqTopic = "dlq.qfk-test-" + run;   // the broker's default DLQ prefix is dlq.
    private final String auditTopic = "qfk-test-audit-" + run;
    private final String group = "qfk-test-" + run;
    @TempDir Path temp;

    @Test void rejectedRecordIsDeadLetteredAndReDrivenFromTheSource() throws Exception {
        withGroup(false, admin -> {
            var original = produce();
            reject();
            var dead = readOne(dlqTopic, 0);
            assertThat(dead.key()).isNull();   // copy.record.enable is off: a header-only record
            assertThat(dead.value()).isNull();
            assertSourceHeadersOnly(dead, original);

            actInTurns(admin, new Location(dead.partition(), dead.offset()), original.offset());
            assertReDriven(original);
        });
    }

    /**
     * With copy.record.enable the broker copies the key and value but not the original's headers, so the
     * copy is not faithful: the app still reads the original from the source topic, shows it, and
     * re-drives it with its headers.
     */
    @Test void copiedRecordIsReDrivenFromTheSourceWithItsHeaders() throws Exception {
        withGroup(true, admin -> {
            var original = produce();
            reject();
            var dead = readOne(dlqTopic, 0);
            assertThat(dead.key()).isEqualTo(original.key());
            assertThat(dead.value()).isEqualTo(original.value());
            assertSourceHeadersOnly(dead, original);   // the original's trace header is not copied

            var yaml = config();
            var shown = AuditRecord.JSON.readTree(cli(yaml, "messages", "--json")).get("original");
            assertThat(shown.get("value").asString()).isEqualTo("Order #0001");
            assertThat(shown.get("headers")).hasSize(1);
            assertThat(shown.get("headers").get(0).get("key").asString()).isEqualTo("trace");
            assertThat(shown.get("headers").get(0).get("value").asString()).isEqualTo("t-1");

            // One DLQ topic, two writers: a graxa-convert copy next to the broker's record, each read by its own headers.
            var graxa = produceGraxaCopy(original.offset());
            assertThat(cli(yaml, "messages")).contains("Queues for Kafka", "Kafka Streams", "XML_MALFORMED");
            assertThat(cli(yaml, "redrive", "--offsets", dead.partition() + ":" + dead.offset() + ",0:" + graxa,
                    "--user", "tester", "--execute").lines().filter(l -> l.contains("re-driven"))).hasSize(2);
            assertReDriven(original);
            var copy = readOne(source, original.offset() + 2);
            assertThat(copy.value()).isEqualTo("<broken".getBytes(UTF_8));
            assertThat(text(copy.headers())).as("graxa's headers dropped, the producer's kept").containsExactly("trace=t-2");
        });
    }

    interface Body { void run(Admin admin) throws Exception; }

    /** Sets up the topics and the group (with the copy on or off), runs {@code body}, then cleans up. */
    private void withGroup(boolean copy, Body body) throws Exception {
        try (var admin = Admin.create(client)) {
            Throwable failure = null;
            try {
                setUp(admin, copy);
                body.run(admin);
            } catch (Throwable t) {
                failure = t;
                throw t;
            } finally {
                cleanUp(admin, failure);
            }
        }
    }

    /** The six KIP-1191 headers of a REJECT on the first delivery, and nothing else. */
    private void assertSourceHeadersOnly(ConsumerRecord<byte[], byte[]> dead, ConsumerRecord<byte[], byte[]> original) {
        assertThat(text(dead.headers())).containsExactlyInAnyOrder(
                "__dlq.errors.topic=" + source, "__dlq.errors.partition=0",
                "__dlq.errors.offset=" + original.offset(), "__dlq.errors.group=" + group,
                "__dlq.errors.delivery.count=1", "__dlq.errors.message=Offset rejected by client.");
    }

    /** The first re-driven copy in the source topic: the original's key, value and headers. */
    private void assertReDriven(ConsumerRecord<byte[], byte[]> original) {
        var copy = readOne(source, original.offset() + 1);
        assertThat(copy.offset()).isGreaterThan(original.offset());
        assertThat(copy.key()).isEqualTo(original.key());
        assertThat(copy.value()).isEqualTo(original.value());
        assertThat(text(copy.headers())).containsExactly("trace=t-1");
    }

    private void setUp(Admin admin, boolean copy) throws Exception {
        admin.updateFeatures(Map.of("share.version", new FeatureUpdate((short) 2, FeatureUpdate.UpgradeType.UPGRADE)),
                new UpdateFeaturesOptions()).all().get();
        admin.createTopics(List.of(new NewTopic(source, 1, (short) 1),
                new NewTopic(dlqTopic, 1, (short) 1).configs(Map.of("errors.deadletterqueue.group.enable", "true")),
                new NewTopic(auditTopic, 1, (short) 1).configs(Map.of("cleanup.policy", "compact,delete")))).all().get();
        var configs = new ArrayList<>(List.of(
                new AlterConfigOp(new ConfigEntry("errors.deadletterqueue.topic.name", dlqTopic), AlterConfigOp.OpType.SET),
                new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"), AlterConfigOp.OpType.SET)));
        // Without the copy the group keeps the broker's default, which the header-only test pins.
        if (copy) configs.add(new AlterConfigOp(new ConfigEntry("errors.deadletterqueue.copy.record.enable", "true"),
                AlterConfigOp.OpType.SET));
        admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.GROUP, group), configs)).all().get();
    }

    /**
     * Removes the group's configs, the group and the topics, each attempted on its own. A cleanup error
     * fails the test, but never hides the test's own failure: it is added to that as suppressed.
     */
    private void cleanUp(Admin admin, Throwable failure) throws Exception {
        var errors = new ArrayList<Exception>();
        step(errors, admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.GROUP, group), List.of(
                new AlterConfigOp(new ConfigEntry("errors.deadletterqueue.topic.name", ""), AlterConfigOp.OpType.DELETE),
                new AlterConfigOp(new ConfigEntry("errors.deadletterqueue.copy.record.enable", ""), AlterConfigOp.OpType.DELETE),
                new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", ""), AlterConfigOp.OpType.DELETE))))
                .all());
        step(errors, admin.deleteShareGroups(List.of(group)).all());
        step(errors, admin.deleteTopics(List.of(source, dlqTopic, auditTopic)).all());
        if (errors.isEmpty()) return;
        if (failure != null) errors.forEach(failure::addSuppressed);
        else {
            errors.subList(1, errors.size()).forEach(errors.getFirst()::addSuppressed);
            throw errors.getFirst();
        }
    }

    /** Waits for one cleanup step; what a run that failed early never created is not an error. */
    private static void step(List<Exception> errors, KafkaFuture<Void> future) throws InterruptedException {
        try {
            future.get();
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof GroupIdNotFoundException || e.getCause() instanceof UnknownTopicOrPartitionException))
                errors.add(e);
        }
    }

    private ConsumerRecord<byte[], byte[]> produce() throws Exception {
        byte[] key = "order-1".getBytes(UTF_8);
        byte[] value = "Order #0001".getBytes(UTF_8);
        try (var producer = new KafkaProducer<>(client, new ByteArraySerializer(), new ByteArraySerializer())) {
            var headers = new RecordHeaders().add("trace", "t-1".getBytes(UTF_8));
            var sent = producer.send(new ProducerRecord<>(source, null, key, value, headers)).get();
            return new ConsumerRecord<>(source, 0, sent.offset(), key, value);
        }
    }

    /** A graxa-convert DLQ copy (Kafka Streams') in this run's DLQ topic, naming the source record at {@code offset}; its DLQ offset. */
    private long produceGraxaCopy(long offset) throws Exception {
        try (var producer = new KafkaProducer<>(client, new ByteArraySerializer(), new ByteArraySerializer())) {
            var headers = new RecordHeaders().add("trace", "t-2".getBytes(UTF_8))
                    .add("__streams.errors.topic", source.getBytes(UTF_8)).add("__streams.errors.partition", "0".getBytes(UTF_8))
                    .add("__streams.errors.offset", Long.toString(offset).getBytes(UTF_8))
                    .add("__streams.errors.exception", "io.graxa.convert.ConversionException".getBytes(UTF_8))
                    .add("__streams.errors.message", "XML_MALFORMED: x".getBytes(UTF_8));
            return producer.send(new ProducerRecord<>(dlqTopic, 0, "k-2".getBytes(UTF_8), "<broken".getBytes(UTF_8), headers))
                    .get().offset();
        }
    }

    private void reject() {
        var settings = new HashMap<>(client);
        settings.put("group.id", group);
        settings.put("share.acknowledgement.mode", "explicit");
        try (var chef = new KafkaShareConsumer<>(settings, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            chef.subscribe(List.of(source));
            var deadline = Instant.now().plus(WAIT);
            while (Instant.now().isBefore(deadline)) {
                var records = chef.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) continue;
                records.forEach(r -> chef.acknowledge(r, AcknowledgeType.REJECT));
                chef.commitSync().forEach((partition, error) ->
                        assertThat(error).as("REJECT of " + partition).isEmpty());
                return;
            }
            throw new AssertionError("The share consumer got no record");
        }
    }

    private ConsumerRecord<byte[], byte[]> readOne(String topic, long from) {
        try (var consumer = consumer()) {
            var partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seek(partition, from);
            var deadline = Instant.now().plus(WAIT);
            while (Instant.now().isBefore(deadline)) {
                var records = consumer.poll(Duration.ofSeconds(1));
                if (!records.isEmpty()) return records.iterator().next();
            }
            throw new AssertionError("No record in " + topic + " from offset " + from);
        }
    }

    /**
     * In turns: the web app archives the record, so the CLI skips it; the web app unarchives it, so the
     * CLI re-drives it; the web app archives it again. Then at once: the web app archives while the CLI
     * re-drives. Either order wins, a writer fenced twice may fail, and one fenced while committing may
     * not know: but no write is lost. The web app's memory, the audit topic the CLI reads afresh and
     * the copies committed to the source topic all agree, and with every outcome that is known.
     */
    private void actInTurns(Admin admin, Location location, long originalOffset) throws Exception {
        var yaml = config();
        var config = CliSession.config(Map.of(), Path.of("config/application.yaml"), yaml);
        var clock = Clock.systemUTC();
        var audit = new AuditService(config.audit(), clock, consumer());
        var access = new AccessService(admin, config, clock, audit);
        var pool = new ConsumerPool(1, this::consumer);
        var web = new RedriveService(config, audit, access, new DlqBrowser(config, pool, audit, access), clock,
                () -> KafkaClients.producer(client, config));
        String offsets = location.partition() + ":" + location.offset();
        var ok = new RedriveService.Result(RedriveService.Outcome.OK, null, null);
        boolean archived;
        int redrives;
        try {
            assertThat(web.archive(dlqTopic, List.of(location), true, "web", "hold")).containsEntry(location, ok);
            assertThat(cli(yaml, "redrive", "--offsets", offsets, "--again", "--user", "tester", "--execute")).contains("skipped", Statuses.ARCHIVED_BLOCK);
            assertThat(web.archive(dlqTopic, List.of(location), false, "web", null)).containsEntry(location, ok);
            assertThat(cli(yaml, "redrive", "--offsets", offsets, "--user", "tester", "--execute")).contains("re-driven");
            assertThat(web.archive(dlqTopic, List.of(location), true, "web", "done")).containsEntry(location, ok);
            var held = audit.find(dlqTopic, location.partition(), location.offset());
            assertThat(held.archived()).isTrue();
            assertThat(held.redrives()).isEqualTo(1);

            assertThat(web.archive(dlqTopic, List.of(location), false, "web", null)).containsEntry(location, ok);
            var start = new CountDownLatch(1);
            RedriveService.Result byWeb;
            JsonNode byCli;
            try (var both = Executors.newFixedThreadPool(2)) {
                var archiving = both.submit(() -> {
                    start.await();
                    return web.archive(dlqTopic, List.of(location), true, "web", "race").get(location);
                });
                var redriving = both.submit(() -> {
                    start.await();
                    return run(yaml, "redrive", "--offsets", offsets, "--again", "--user", "tester", "--execute", "--json");
                });
                start.countDown();
                byWeb = archiving.get();
                var cliRun = redriving.get();
                byCli = AuditRecord.JSON.readTree(cliRun.out());
                assertThat(cliRun.code()).as(cliRun.err())
                        .isEqualTo(Set.of("FAILED", "UNKNOWN").contains(byCli.get("outcome").asString()) ? Cli.FAILED : Cli.OK);
            }
            String fenced = "Another graxa-dlq writer is active; retry";
            String webOutcome = byWeb.outcome().name(), cliOutcome = byCli.get("outcome").asString();
            assertThat(webOutcome).isIn("OK", "FAILED", "UNKNOWN");
            assertThat(cliOutcome).isIn("OK", "SKIPPED", "FAILED", "UNKNOWN");
            if (webOutcome.equals("FAILED")) assertThat(byWeb.reason()).isEqualTo(fenced);
            if (cliOutcome.equals("FAILED")) assertThat(byCli.get("reason").asString()).isEqualTo(fenced);
            if (cliOutcome.equals("SKIPPED")) {   // the archive came first
                assertThat(byCli.get("reason").asString()).isEqualTo(Statuses.ARCHIVED_BLOCK);
                assertThat(webOutcome).isNotEqualTo("FAILED");
            }

            // What happened, from the web app's memory; the known outcomes must agree with it.
            audit.catchUp();
            held = audit.find(dlqTopic, location.partition(), location.offset());
            archived = held.archived();
            redrives = held.redrives();
            if (!webOutcome.equals("UNKNOWN")) assertThat(archived).as("web %s", webOutcome).isEqualTo(webOutcome.equals("OK"));
            if (cliOutcome.equals("SKIPPED")) assertThat(archived).as("CLI skipped it as archived").isTrue();
            if (!cliOutcome.equals("UNKNOWN")) assertThat(redrives).as("CLI %s", cliOutcome).isEqualTo(cliOutcome.equals("OK") ? 2 : 1);
            assertThat(redrives).isBetween(1, 2);
            assertThat(committedAfter(source, originalOffset + 1)).as("copies in the source topic").isEqualTo(redrives);
        } finally {
            web.close();
            pool.close();
            audit.stop();
        }
        var history = AuditRecord.JSON.readTree(cli(yaml, "history", "--json"));
        assertThat(history.hasNonNull("archivedAt")).as("audit topic").isEqualTo(archived);
        assertThat(history.get("redrives").asInt()).as("audit topic").isEqualTo(redrives);
        var message = AuditRecord.JSON.readTree(cli(yaml, "messages", "--json"));
        assertThat(message.get("status").toString().contains("\"Archived\"")).isEqualTo(archived);
        assertThat(message.get("original").get("value").asString()).isEqualTo("Order #0001");
    }

    /** The app's config for this run's share group DLQ, in JUnit's temporary directory. */
    private Path config() throws java.io.IOException {
        var yaml = temp.resolve("graxa-dlq.yaml");
        Files.writeString(yaml, """
                graxa-dlq:
                  audit:
                    topic: %s
                  transactional-id: graxa-dlq-test-%s
                  dlqs:
                    - topic: %s
                      value-format: TEXT
                      allowed-targets: [%s]
                """.formatted(auditTopic, run, dlqTopic, source));
        return yaml;
    }

    record Run(int code, String out, String err) {}

    /** One command on this test's broker. */
    private Run run(Path yaml, String... args) {
        return run(client, yaml, args);
    }

    /** One command on the broker of {@code client}. */
    static Run run(Map<String, Object> client, Path yaml, String... args) {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        var all = new ArrayList<>(List.of(args));
        all.addAll(List.of("--config", yaml.toString(), "--bootstrap-server", client.get("bootstrap.servers").toString()));
        int code = Cli.run(all.toArray(String[]::new), Map.of(), new PrintStream(out, true, UTF_8), new PrintStream(err, true, UTF_8));
        return new Run(code, out.toString(UTF_8), err.toString(UTF_8));
    }

    /** One command that must exit 0: its stdout. */
    private String cli(Path yaml, String... args) {
        return cli(client, yaml, args);
    }

    static String cli(Map<String, Object> client, Path yaml, String... args) {
        var result = run(client, yaml, args);
        assertThat(result.code()).as("%s: %s", List.of(args), result.err()).isEqualTo(Cli.OK);
        return result.out();
    }

    /** How many records a read_committed reader sees in {@code topic} from offset {@code from}. */
    private int committedAfter(String topic, long from) {
        try (var consumer = consumer()) {
            var partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seek(partition, from);
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            int count = 0;
            var deadline = Instant.now().plus(WAIT);
            while (consumer.position(partition) < end && Instant.now().isBefore(deadline))
                count += consumer.poll(Duration.ofMillis(500)).count();
            assertThat(consumer.position(partition)).as("read %s to its end", topic).isEqualTo(end);
            return count;
        }
    }

    private Consumer<byte[], byte[]> consumer() {
        return KafkaClients.consumer(client);
    }

    private static List<String> text(Iterable<Header> headers) {
        var all = new ArrayList<String>();
        headers.forEach(h -> all.add(h.key() + "=" + new String(h.value(), UTF_8)));
        return all;
    }
}
