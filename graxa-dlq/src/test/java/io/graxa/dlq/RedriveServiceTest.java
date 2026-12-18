package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.time.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;

import static io.graxa.dlq.AccessService.Permission;
import static io.graxa.dlq.DlqBrowserTest.*;
import static io.graxa.dlq.DlqMessage.Location;
import static io.graxa.dlq.RedriveService.Outcome.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class RedriveServiceTest {
    private final Instant now = Instant.parse("2026-12-16T12:00:00Z");
    private final DlqProperties config = config(6, 20, 5);
    private final AuditService audit = mock(AuditService.class);
    private final AccessService access = mock(AccessService.class);
    private final DlqBrowser browser = mock(DlqBrowser.class);
    private final Map<Location, DlqMessage> records = new HashMap<>();
    private final Location first = new Location(0, 1);
    private final Location second = new Location(0, 2);
    private final List<Location> both = List.of(first, second);
    private final Permission full = new Permission(false, true, true, true);
    private final Map<String, Permission> permissions = new HashMap<>(Map.of("input", full, "dead", full,
            "audit", full, "blocked", new Permission(false, true, false, false)));
    private final List<String> attempted = new ArrayList<>();
    private String failTopic;
    private final MockProducer<byte[], byte[]> producer =
            new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer()) {
        @Override public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
            attempted.add(record.topic());
            if (record.topic().equals(failTopic))
                return CompletableFuture.failedFuture(new TopicAuthorizationException(Set.of(record.topic())));
            return super.send(record);
        }
    };
    private final RedriveService service = new RedriveService(config, audit, access, browser,
            Clock.fixed(now, ZoneOffset.UTC), () -> producer);

    RedriveServiceTest() {
        when(access.refresh()).thenReturn(new AccessService.Snapshot(now, null, Set.of(), true, permissions,
                Map.of(new TopicPartition("dead", 0), 1L)));
        when(browser.read(eq("dead"), anyCollection())).thenReturn(records);
        records.put(first, message(0, 1, 10, "input"));
        records.put(second, message(0, 2, 20, "input"));
    }

    @Test @ExtendWith(OutputCaptureExtension.class)
    void archiveBlockedAndUnarchiveOnlySendAuditAndLogCoordinates(CapturedOutput output) {
        records.put(first, message(0, 1, 10, "blocked"));
        records.put(second, message(0, 2, 20, null));
        var results = service.archive("dead", both, true, "alice", "private note");
        assertThat(results.values()).allMatch(r -> r.outcome() == OK);
        assertThat(attempted).containsExactly("audit", "audit");
        assertThat(producer.commitCount()).isOne();
        var event = producer.history().getFirst();
        assertThat(new String(event.key(), UTF_8)).isEqualTo("dead:0:1");
        var archived = AuditRecord.parse(event.value());
        assertThat(archived.action()).isEqualTo(AuditRecord.Action.ARCHIVE);
        assertThat(archived.archivedBy()).isEqualTo("alice");
        assertThat(archived.archivedAt()).isEqualTo(now);
        assertThat(archived.archiveNote()).isEqualTo("private note");
        assertThat(archived.redriven()).isFalse();
        assertThat(archived.targetOffset()).isNull();
        when(audit.find("dead", 0, 1)).thenReturn(archived);
        assertThat(service.archive("dead", List.of(first), false, "bob", null).get(first).outcome()).isEqualTo(OK);
        var cleared = AuditRecord.parse(producer.history().getLast().value());
        assertThat(cleared.archivedAt()).isNull();
        assertThat(cleared.archivedBy()).isNull();
        assertThat(cleared.archiveNote()).isNull();
        assertThat(cleared.action()).isEqualTo(AuditRecord.Action.UNARCHIVE);
        assertThat(cleared.actionBy()).isEqualTo("bob");
        assertThat(cleared.actionAt()).isEqualTo(now);
        assertThat(attempted).containsExactly("audit", "audit", "audit");
        assertThat(output.getAll()).containsOnlyOnce("Archive user=alice count=2")
                .containsOnlyOnce("Unarchive user=bob count=1").contains("offset=1", "offset=2")
                .doesNotContain("private note", "key-1");
    }

    @Test void archivedMessagesMustBeUnarchivedBeforeRedrive() {
        var archived = AuditRecord.initial(records.get(first)).withArchive(true, "bob", now, "keep me");
        when(audit.find("dead", 0, 1)).thenReturn(archived);
        var one = List.of(first);
        int sentBefore = producer.history().size();
        for (boolean again : List.of(false, true))
            assertThat(service.redrive("dead", one, again, "alice").get(first))
                    .isEqualTo(new RedriveService.Result(SKIPPED, MainLayout.ARCHIVED_BLOCK));
        assertThat(producer.history()).hasSize(sentBefore);

        service.archive("dead", one, false, "bob", null);
        var unarchived = AuditRecord.parse(producer.history().getLast().value());
        assertThat(unarchived.archived()).isFalse();
        when(audit.find("dead", 0, 1)).thenReturn(unarchived);
        assertThat(service.redrive("dead", one, false, "alice").get(first).outcome()).isEqualTo(OK);
        var sent = AuditRecord.parse(producer.history().getLast().value());
        assertThat(sent.action()).isEqualTo(AuditRecord.Action.REDRIVE);
        assertThat(sent.redrives()).isOne();
        assertThat(sent.archivedBy()).isNull();
    }

    @Test void archivingKeepsRedriveHistory() {
        var one = List.of(first);
        assertThat(service.redrive("dead", one, false, "alice").get(first).outcome()).isEqualTo(OK);
        var sent = AuditRecord.parse(producer.history().getLast().value());
        when(audit.find("dead", 0, 1)).thenReturn(sent);
        service.archive("dead", one, true, "other", null);
        var latest = AuditRecord.parse(producer.history().getLast().value());
        assertThat(latest.actionBy()).isEqualTo("other");
        assertThat(latest.archivedBy()).isEqualTo("other");
        assertThat(latest.redrivenBy()).isEqualTo("alice");
        assertThat(latest.redrivenAt()).isEqualTo(sent.redrivenAt());
        assertThat(latest.redrives()).isOne();
        assertThat(latest.targetTopic()).isEqualTo("input");
        assertThat(latest.targetOffset()).isEqualTo(sent.targetOffset());
    }

    @Test void archiveLimitsStaleActionsAndTransactionFailure() {
        assertThatThrownBy(() -> service.archive("dead", both, true, "a", "x".repeat(501)))
                .isInstanceOf(IllegalArgumentException.class);
        when(config.ui().maxRedrive()).thenReturn(1);
        assertThatThrownBy(() -> service.archive("dead", both, true, "a", null))
                .isInstanceOf(IllegalArgumentException.class);
        var one = List.of(first);
        assertThat(service.archive("dead", one, false, "a", null).get(first).outcome()).isEqualTo(SKIPPED);
        failTopic = "audit";
        assertThat(service.archive("dead", one, true, "a", "x".repeat(500)).get(first).outcome()).isEqualTo(FAILED);
        assertThat(producer.transactionAborted()).isTrue();
        assertThat(producer.history()).isEmpty();
        verify(audit, never()).apply(any());
    }

    @Test void redriveCopiesAnySerializedKeyValueAndHeadersAsIs() {
        // Schema Registry framing (magic byte, schema id), Avro/Protobuf body, a binary key: never decoded.
        byte[] value = {0, 0, 0, 0, 42, 2, 6, 'f', 'o', 'o', (byte) 0xC3, (byte) 0xFF};
        byte[] key = {0, 0, 0, 0, 7, (byte) 0x80, 1};
        var headers = new org.apache.kafka.common.header.internals.RecordHeaders()
                .add("__dlq.errors.topic", "input".getBytes(UTF_8)).add("__dlq.errors.offset", "9".getBytes(UTF_8))
                .add("traceparent", "00-abc-01".getBytes(UTF_8)).add("bin", new byte[]{(byte) 0xFE, 0})
                .add("bin", null).add("err.reason", "bad".getBytes(UTF_8));
        var message = new DlqMessage(DLQ, new ConsumerRecord<>("dead", 0, 5, 1L,
                org.apache.kafka.common.record.TimestampType.CREATE_TIME, key.length, value.length, key, value,
                headers, Optional.empty()));
        var target = RedriveHeaders.build(message, "alice", now).target();
        assertThat(target.topic()).isEqualTo("input");
        assertThat(target.key()).isEqualTo(key);
        assertThat(target.value()).isEqualTo(value);
        assertThat(target.headers()).extracting(Header::key).containsExactly("traceparent", "bin", "bin",
                "retry.count", "retry.from", "retry.by", "retry.at", "retry.original.timestamp");
        assertThat(target.headers().headers("bin")).extracting(Header::value)
                .containsExactly(new byte[]{(byte) 0xFE, 0}, null);
    }

    @Test void attemptFollowsTheAuditWhenReDriveHeadersWereLost() {
        var plain = DlqBrowserTest.message(0, 1, 1, "input");   // no re-drive headers
        assertThat(plain.attempt()).isEqualTo(1);
        // The audit says its source record was written by a re-drive on attempt 4.
        var audited = new DlqMessage(plain.dlq(), plain.record(), 4);
        assertThat(audited.attempt()).isEqualTo(5);
        assertThat(audited.attemptText()).isEqualTo("5");
        assertThat(header(RedriveHeaders.build(audited, "alice", now).target(), "count")).isEqualTo("5");
        // Headers ahead of the audit (for example after its retention): the higher count wins.
        plain.record().headers().add("retry.count", "7".getBytes(UTF_8));
        assertThat(new DlqMessage(plain.dlq(), plain.record(), 4).attempt()).isEqualTo(8);
        // An invalid header stays invalid, whatever the audit says.
        plain.record().headers().add("retry.count", "x".getBytes(UTF_8));
        assertThat(new DlqMessage(plain.dlq(), plain.record(), 4).attempt()).isNull();
    }

    @Test void missingSourceHeaderNamesTheHeader() {
        var message = DlqBrowserTest.message(0, 1, 1, null);
        assertThat(message.noSourceReason()).isEqualTo(
                "No __dlq.errors.topic header, so the topic it came from (where a re-drive goes) is unknown");
    }

    @Test void transformsOnlyConfiguredPrefixesAndPreservesBytes() {
        var m = records.get(first);
        var h = m.record().headers();
        h.add("producer", new byte[]{-1}).add("producer", null).add("retry.old", new byte[]{1});
        h.add("err.original.timestamp", "7".getBytes(UTF_8));
        h.add("__dlq.errors.group", "graxa-convert".getBytes(UTF_8)).add("__dlq.errors.delivery.count", "1".getBytes(UTF_8));
        var target = RedriveHeaders.build(m, "alice", now).target();
        assertThat(target.timestamp()).isEqualTo(now.toEpochMilli());
        assertThat(target.partition()).isNull();
        assertThat(target.key()).isEqualTo(m.record().key());
        assertThat(target.value()).isEqualTo(m.record().value());
        assertThat(target.headers()).extracting(Header::key).containsExactly("producer", "producer", "retry.count",
                "retry.from", "retry.by", "retry.at", "retry.original.timestamp");
        assertThat(target.headers().lastHeader("producer").value()).isNull();
        assertThat(header(target, "count")).isEqualTo("1");
        assertThat(header(target, "from")).isEqualTo("dead:0:1");
        assertThat(header(target, "by")).isEqualTo("alice");
        assertThat(header(target, "at")).isEqualTo(now.toString());
        assertThat(header(target, "original.timestamp")).isEqualTo("7");
        h.add("retry.count", "3".getBytes(UTF_8)).add("retry.original.timestamp", "2".getBytes(UTF_8));
        var repeat = RedriveHeaders.build(m, "bob", now).target();
        assertThat(header(repeat, "count")).isEqualTo("4");
        assertThat(header(repeat, "original.timestamp")).isEqualTo("2");
        assertThat(header(RedriveHeaders.build(records.get(second), "bob", now).target(), "original.timestamp"))
                .isEqualTo("20");
    }

    private String header(ProducerRecord<byte[], byte[]> target, String suffix) {
        return new String(target.headers().lastHeader("retry." + suffix).value(), UTF_8);
    }

    @Test @ExtendWith(OutputCaptureExtension.class)
    void commitsTargetsThenAuditsWithBrokerMetadata(CapturedOutput output) {
        var results = service.redrive("dead", both, false, "alice");
        assertThat(results.values()).allMatch(r -> r.outcome() == OK);
        assertThat(output.getAll()).contains("Re-drive user=alice count=2 targets=[input] dlq=dead", "succeeded=2");
        var order = inOrder(audit, access, browser);
        order.verify(audit).catchUp();
        order.verify(access).refresh();
        order.verify(browser).read("dead", both);
        assertThat(producer.transactionCommitted()).isTrue();
        assertThat(attempted).containsExactly("input", "input", "audit", "audit");
        var event = producer.history().get(3);
        assertThat(new String(event.key(), UTF_8)).isEqualTo("dead:0:2");
        assertThat(AuditRecord.parse(event.value())).isEqualTo(new AuditRecord("dead", 0, 2, "key-2", "bad",
                "input", 0, 1, 1, "alice", now));
    }

    @Test void producerIsReusedReplacedAfterFailureAndClosedOnShutdown() {
        var replacement = new MockProducer<byte[], byte[]>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        var clients = new ArrayDeque<>(List.of(producer, replacement));
        var shared = new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC), clients::remove);
        assertThat(shared.redrive("dead", both, false, "a").get(first).outcome()).isEqualTo(OK);
        assertThat(shared.redrive("dead", both, false, "b").get(first).outcome()).isEqualTo(OK);
        assertThat(producer.commitCount()).isEqualTo(2);
        assertThat(producer.closed()).isFalse();
        failTopic = "input";
        assertThat(shared.redrive("dead", both, false, "a").get(first).outcome()).isEqualTo(FAILED);
        assertThat(producer.closed()).isTrue();
        assertThat(shared.redrive("dead", both, false, "a").get(first).outcome()).isEqualTo(OK);
        assertThat(replacement.transactionCommitted()).isTrue();
        shared.close();
        assertThat(replacement.closed()).isTrue();
    }

    @Test void malformedCountSkipsOnlyThatRecord() {
        records.get(first).record().headers().add("retry.count", "bad".getBytes(UTF_8));
        var results = service.redrive("dead", both, false, "alice");
        assertThat(results.get(first)).isEqualTo(new RedriveService.Result(SKIPPED, "Invalid retry.count header"));
        assertThat(results.get(second).outcome()).isEqualTo(OK);
        assertThat(attempted).containsExactly("input", "audit");
        verify(audit, times(2)).catchUp();
    }

    @Test void commitTimeoutHasUnknownOutcomeAndRefreshesHistory() {
        producer.commitTransactionException = new org.apache.kafka.common.errors.TimeoutException();
        var results = service.redrive("dead", both, false, "alice");
        assertThat(results.values()).containsOnly(new RedriveService.Result(UNKNOWN, "Outcome unknown, check History"));
        assertThat(producer.transactionAborted()).isFalse();
        verify(audit, times(2)).catchUp();
    }

    @Test void lostCommitResponseIsReconciledAfterProducerInitializationBeforeRetry() {
        var clock = mock(Clock.class);
        when(clock.instant()).thenReturn(now);
        var partition = new TopicPartition("audit", 0);
        var consumer = new MockConsumer<byte[], byte[]>("earliest");
        consumer.updatePartitions("audit", List.of(new PartitionInfo("audit", 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, 0L));
        var history = new AuditService(new DlqProperties.Audit("audit", Duration.ofDays(14), Duration.ofMinutes(1)), clock, consumer);
        var original = new MockProducer<byte[], byte[]>(true, null, new ByteArraySerializer(), new ByteArraySerializer()) {
            @Override public synchronized void commitTransaction() {
                super.commitTransaction();
                throw new TimeoutException("commit response missing");
            }
        };
        var replacement = new MockProducer<byte[], byte[]>(true, null, new ByteArraySerializer(), new ByteArraySerializer()) {
            @Override public synchronized void initTransactions() {
                super.initTransactions();
                var row = original.history().getLast();
                consumer.updateEndOffsets(Map.of(partition, 1L));
                consumer.schedulePollTask(() ->
                        consumer.addRecord(new ConsumerRecord<>("audit", 0, 0, row.key(), row.value())));
            }
        };
        var clients = new ArrayDeque<>(List.of(original, replacement));
        var shared = new RedriveService(config, history, access, browser, clock, clients::remove);
        var one = List.of(first);
        assertThat(shared.redrive("dead", one, false, "alice").get(first).outcome()).isEqualTo(UNKNOWN);
        assertThat(original.history()).extracting(r -> r.topic()).containsExactly("input", "audit");
        var blocked = new RedriveService.Result(SKIPPED, "Outcome unknown, check History");
        assertThat(shared.redrive("dead", one, false, "alice").get(first)).isEqualTo(blocked);
        var deadline = now.plus(KafkaClients.transactionTimeout());
        when(clock.instant()).thenReturn(deadline.minusMillis(1));
        assertThat(shared.redrive("dead", one, true, "alice").get(first)).isEqualTo(blocked);
        assertThat(shared.archive("dead", one, true, "alice", null).get(first)).isEqualTo(blocked);
        when(clock.instant()).thenReturn(deadline.plusMillis(1));
        var retry = shared.redrive("dead", one, false, "alice").get(first);
        assertThat(retry.outcome()).isEqualTo(SKIPPED);
        assertThat(retry.reason()).startsWith("Already re-driven by alice");
        assertThat(replacement.history()).isEmpty();
    }

    @Test void absentAuditAllowsRetryOnlyAfterSuccessfulPostTimeoutCatchUp() {
        var clock = mock(Clock.class);
        when(clock.instant()).thenReturn(now);
        var replacement = new MockProducer<byte[], byte[]>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        var clients = new ArrayDeque<>(List.of(producer, replacement));
        var shared = new RedriveService(config, audit, access, browser, clock, clients::remove);
        producer.commitTransactionException = new TimeoutException();
        assertThat(shared.archive("dead", both, true, "alice", null).values()).allMatch(r -> r.outcome() == UNKNOWN);
        assertThat(shared.redrive("dead", both, false, "alice").values()).allMatch(r -> r.outcome() == SKIPPED);
        when(clock.instant()).thenReturn(now.plus(KafkaClients.transactionTimeout()).plusMillis(1));
        doThrow(new TimeoutException()).doNothing().when(audit).catchUp();
        assertThat(shared.archive("dead", both, true, "alice", null).values())
                .containsOnly(new RedriveService.Result(SKIPPED, "Outcome unknown, check History"));
        assertThat(replacement.history()).isEmpty();
        assertThat(shared.redrive("dead", both, false, "alice").values()).allMatch(r -> r.outcome() == OK);
    }

    @Test void nextActionUsesFreshProducerAfterUncertainCommit() {
        var replacement = new MockProducer<byte[], byte[]>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        var clients = new ArrayDeque<>(List.of(producer, replacement));
        var shared = new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC), clients::remove);
        producer.commitTransactionException = new org.apache.kafka.common.errors.TimeoutException();
        assertThat(shared.redrive("dead", List.of(first), false, "a").get(first).outcome()).isEqualTo(UNKNOWN);
        assertThat(producer.closed()).isTrue();
        assertThat(shared.redrive("dead", List.of(second), false, "b").get(second).outcome()).isEqualTo(OK);
        assertThat(replacement.transactionCommitted()).isTrue();
        shared.close();
    }

    @Test void revokedBeforeSendingSkipsOnlyThatRecord() {
        records.put(second, message(0, 2, 20, "blocked"));
        var results = service.redrive("dead", both, false, "alice");
        assertThat(results.get(first).outcome()).isEqualTo(OK);
        assertThat(results.get(second)).isEqualTo(new RedriveService.Result(SKIPPED,
                "no write access to blocked (changed since the page was loaded)"));
        assertThat(attempted).containsExactly("input", "audit");
    }

    @Test void revokedDuringTransactionAbortsEverythingWithoutSendingAudit() {
        permissions.put("blocked", full);
        records.put(second, message(0, 2, 20, "blocked"));
        failTopic = "blocked";
        var results = service.redrive("dead", both, false, "alice");
        assertThat(results.values()).allMatch(r -> r.outcome() == FAILED && r.reason().contains("Write") && r.reason().contains("blocked"));
        assertThat(producer.transactionAborted()).isTrue();
        assertThat(producer.history()).isEmpty();
        assertThat(attempted).containsExactly("input", "blocked");
    }

    @Test void failedAuditAlsoAbortsTargets() {
        failTopic = "audit";
        var results = service.redrive("dead", both, false, "alice");
        assertThat(results.get(first).reason()).contains("Write", "audit");
        assertThat(producer.transactionAborted()).isTrue();
        assertThat(producer.history()).isEmpty();
    }

    @Test void skipsGoneMissingDisallowedAndUnknown() {
        var gone = new Location(0, 0);
        var missing = new Location(0, 3);
        records.put(first, message(0, 1, 10, null));
        records.put(second, message(0, 2, 20, "outside"));
        records.put(missing, message(0, 3, 30, "input"));
        permissions.put("input", new Permission(true, false, false, false));
        var results = service.redrive("dead", List.of(first, second, gone, missing), true, "bob");
        assertThat(results.values()).allMatch(r -> r.outcome() == SKIPPED);
        assertThat(results.get(gone).reason()).contains("Expired");
        assertThat(results.get(first).reason()).contains("No __dlq.errors.topic header");
        assertThat(results.get(second).reason()).contains("allow-list");
        assertThat(results.get(missing).reason()).contains("doesn't exist");
        assertThat(producer.transactionInitialized()).isFalse();
    }

    @Test void failureGenerationIsIndependentOfThisRecordsRedrives() {
        var selected = List.of(first);
        records.get(first).record().headers().add("retry.count", "4".getBytes(UTF_8));
        service.archive("dead", selected, true, "alice", null);
        var archived = AuditRecord.parse(producer.history().getLast().value());
        assertThat(archived.redrives()).isZero();
        assertThat(archived.attempt()).isEqualTo(5);
        when(audit.find("dead", 0, 1)).thenReturn(archived);
        service.archive("dead", selected, false, "alice", null); // re-drive needs it unarchived
        var unarchived = AuditRecord.parse(producer.history().getLast().value());
        assertThat(unarchived.attempt()).isEqualTo(5);
        when(audit.find("dead", 0, 1)).thenReturn(unarchived);
        for (int n = 1; n <= 2; n++) {
            service.redrive("dead", selected, true, "alice");
            var events = producer.history();
            assertThat(header(events.get(events.size() - 2), "count")).isEqualTo("5");
            var value = events.getLast().value();
            assertThat(new String(value, UTF_8)).contains("\"redrives\":" + n, "\"attempt\":5")
                    .doesNotContain("redriveCount");
            var updated = AuditRecord.parse(value);
            assertThat(updated.redrives()).isEqualTo(n);
            assertThat(updated.attempt()).isEqualTo(5);
            when(audit.find("dead", 0, 1)).thenReturn(updated);
        }
    }

    @Test void repeatRequiresExplicitOptIn() {
        when(audit.find("dead", 0, 1)).thenReturn(new AuditRecord("dead", 0, 1, null, "bad",
                "input", 0, 3, 1, "bob", now));
        var selected = List.of(first);
        assertThat(service.redrive("dead", selected, false, "alice").get(first).outcome()).isEqualTo(SKIPPED);
        assertThat(service.redrive("dead", selected, true, "alice").get(first).outcome()).isEqualTo(OK);
        assertThat(AuditRecord.parse(producer.history().getLast().value()).redrives()).isEqualTo(2);
        assertThat(header(producer.history().getFirst(), "count")).isEqualTo("1");
    }

    @Test void refusesStaleAccessAndMissingAuditPermission() {
        when(access.refresh()).thenReturn(new AccessService.Snapshot(now, now, Set.of("blocked", "input"), true, permissions, Map.of()),
                new AccessService.Snapshot(now, null, Set.of(), true, Map.of("audit", new Permission(false, true, true, false)), Map.of()));
        assertThat(service.redrive("dead", both, false, "bob").get(first).reason()).contains("incomplete", "blocked", "input", now.toString());
        assertThat(service.redrive("dead", both, false, "bob").get(first).reason()).contains("Write", "audit");
        assertThat(attempted).isEmpty();
    }

    @Test void enforcesAllowListAndBothSizeLimitsBeforeReading() {
        var selected = java.util.stream.IntStream.range(0, 6).mapToObj(i -> new Location(0, i)).toList();
        assertThatThrownBy(() -> service.redrive("dead", selected, false, "bob")).isInstanceOf(IllegalArgumentException.class);
        when(config.ui().pageSize()).thenReturn(1);
        assertThatThrownBy(() -> service.redrive("dead", both, false, "bob")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.redrive("input", List.of(first), false, "bob")).isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(audit, browser);
    }

    @Test void rejectsDuplicateLocationsBeforeReadingOrSending() {
        var duplicate = List.of(first, new Location(first.partition(), first.offset()));
        assertThatThrownBy(() -> service.redrive("dead", duplicate, false, "alice"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("distinct");
        assertThatThrownBy(() -> service.archive("dead", duplicate, true, "alice", null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("distinct");
        verifyNoInteractions(audit, access, browser);
        assertThat(attempted).isEmpty();
    }

    @Test void rearchiveAtPageAndActionLimitKeepsFirstNoteAndOnlyWritesNewRow() {
        when(config.ui().pageSize()).thenReturn(2);
        when(config.ui().maxRedrive()).thenReturn(2);
        var original = AuditRecord.initial(records.get(first)).withArchive(true, "alice", now, "first note");
        when(audit.find("dead", 0, 1)).thenReturn(original);
        var result = service.archive("dead", both, true, "bob", "second note");
        assertThat(result.get(first)).isEqualTo(new RedriveService.Result(SKIPPED, "Already archived"));
        assertThat(result.get(second).outcome()).isEqualTo(OK);
        assertThat(producer.history()).hasSize(1);
        var sent = AuditRecord.parse(producer.history().getFirst().value());
        assertThat(sent.dlqOffset()).isEqualTo(second.offset());
        assertThat(sent.archiveNote()).isEqualTo("second note");
        verify(audit).committed(eq(sent), anyInt(), anyLong());
    }

    @Test void incompleteTargetCheckAllowsArchiveButInaccessibleAuditOrDlqBlocksIt() {
        when(access.refresh()).thenReturn(
                new AccessService.Snapshot(now, now, Set.of("input"), true, permissions, Map.of()),
                new AccessService.Snapshot(now, now, Set.of("dead"), true, permissions, Map.of()),
                new AccessService.Snapshot(now, now, Set.of("audit"), true, permissions, Map.of()));
        assertThat(service.archive("dead", both, true, "a", null).get(first).outcome()).isEqualTo(OK);
        for (String topic : List.of("dead", "audit")) {
            var result = service.archive("dead", both, true, "a", null).get(first);
            assertThat(result.outcome()).isEqualTo(FAILED);
            assertThat(result.reason()).contains("incomplete", topic);
        }
        assertThat(producer.commitCount()).isOne();
    }

    @Test void missingReadPermissionsFailBeforeReadingDlqValues() {
        var writeOnly = new Permission(false, true, false, true);
        for (String topic : List.of("audit", "dead")) {
            permissions.put(topic, writeOnly);
            var result = service.redrive("dead", both, false, "user");
            assertThat(result.values()).containsOnly(new RedriveService.Result(FAILED, "No Read access to " + topic));
            permissions.put(topic, full);
        }
        verifyNoInteractions(browser);
        assertThat(attempted).isEmpty();
    }

    @Test void failedAuditRefreshDoesNotRewriteAnAcknowledgedCommit() {
        doNothing().doThrow(new IllegalStateException("reader unavailable")).when(audit).catchUp();
        var outcome = service.redrive("dead", both, false, "user");
        assertThat(outcome.values()).containsOnly(new RedriveService.Result(OK, null));
        verify(audit, times(2)).committed(any(), anyInt(), anyLong());
        assertThat(producer.commitCount()).isOne();
    }
}
