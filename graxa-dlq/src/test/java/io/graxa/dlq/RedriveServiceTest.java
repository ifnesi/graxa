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
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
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
import static io.graxa.dlq.RedriveService.Kind;
import static io.graxa.dlq.RedriveService.Outcome.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class RedriveServiceTest {
    private final Instant now = Instant.parse("2026-12-16T12:00:00Z");
    private final DlqProperties config = config(6, 20);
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
    private static final String NO_WRITE = "No write access to blocked: ask an admin for a Write ACL for the app's Kafka principal";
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
                Map.of(new TopicPartition("dead", 0), 1L, new TopicPartition("input", 0), 0L)));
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

    @Test void theCommandLineNamesItsCallerInPermissionSkips() {
        var cli = new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC),
                () -> { throw new AssertionError("a preview opened a producer"); },
                new Statuses(CliSession.CALLER, String::valueOf));
        records.put(second, message(0, 2, 20, "blocked"));
        assertThat(cli.preview(AuditRecord.Action.REDRIVE, "dead", both, false, null).get(second)).isEqualTo(
                new RedriveService.Result(SKIPPED, NO_WRITE.replace("the app's Kafka principal", "your Kafka principal"),
                        Kind.PERMISSION));
    }

    @Test void previewOpensNoProducerAndNeedsOnlyRead() {
        var preview = new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC),
                () -> { throw new AssertionError("a preview opened a producer"); });
        permissions.put("audit", new Permission(false, true, true, false));
        records.put(second, message(0, 2, 20, "blocked"));
        assertThat(preview.preview(AuditRecord.Action.REDRIVE, "dead", both, false, null)).containsExactly(
                Map.entry(first, new RedriveService.Result(OK, null, null)),
                Map.entry(second, new RedriveService.Result(SKIPPED,
                        NO_WRITE, Kind.PERMISSION)));
        when(audit.find("dead", 0, 1)).thenReturn(AuditRecord.initial(records.get(first)).withArchive(true, "bob", now, null));
        assertThat(preview.preview(AuditRecord.Action.ARCHIVE, "dead", both, false, null)).containsExactly(
                Map.entry(second, new RedriveService.Result(OK, null, null)),
                Map.entry(first, new RedriveService.Result(SKIPPED, "Already archived", Kind.INELIGIBLE)));
        assertThat(preview.preview(AuditRecord.Action.UNARCHIVE, "dead", both, false, null)).containsExactly(
                Map.entry(first, new RedriveService.Result(OK, null, null)),
                Map.entry(second, new RedriveService.Result(SKIPPED, "Not archived", Kind.INELIGIBLE)));
        assertThat(preview.preview(AuditRecord.Action.REDRIVE, "dead", List.of(first), true, null).get(first))
                .isEqualTo(new RedriveService.Result(SKIPPED, Statuses.ARCHIVED_BLOCK, Kind.INELIGIBLE));
        // The same audit permissions refuse the action itself, before any record is attempted.
        assertThat(service.archive("dead", List.of(second), true, "alice", null).get(second))
                .isEqualTo(new RedriveService.Result(FAILED, "No Write access to audit", Kind.PERMISSION));
        assertThat(producer.history()).isEmpty();
        verify(audit, never()).committed(any(), anyInt(), anyLong(), anyLong());
    }

    @Test void previewRefusesWithoutReadAndReportsUnavailableRecords() {
        records.remove(second);
        assertThat(service.preview(AuditRecord.Action.REDRIVE, "dead", both, false, null).get(second))
                .isEqualTo(new RedriveService.Result(SKIPPED, "Record no longer available at requested offset", Kind.UNAVAILABLE));
        // Re-driven before: a repeat, eligible with again. A reload during the checks decides nothing.
        when(audit.find("dead", 0, 1)).thenReturn(AuditRecord.initial(records.get(first))
                .withRedrive(new RecordMetadata(new TopicPartition("input", 0), 0, 0, 0, 0, 0), null, "bob", now));
        assertThat(service.preview(AuditRecord.Action.REDRIVE, "dead", List.of(first), false, null).get(first).kind())
                .isEqualTo(Kind.REPEAT);
        assertThat(service.preview(AuditRecord.Action.REDRIVE, "dead", List.of(first), true, null).get(first).outcome())
                .isEqualTo(OK);
        when(audit.generation()).thenReturn(0L, 1L);
        assertThat(service.preview(AuditRecord.Action.REDRIVE, "dead", List.of(first), true, null).get(first))
                .isEqualTo(new RedriveService.Result(FAILED, "The audit was reloaded during this action; retry", Kind.UNAVAILABLE));
        when(audit.generation()).thenReturn(0L);
        assertThatThrownBy(() -> service.preview(AuditRecord.Action.ARCHIVE, "dead", both, false, "x".repeat(501)))
                .isInstanceOf(IllegalArgumentException.class);
        doThrow(new TimeoutException()).when(audit).catchUp();
        assertThat(service.preview(AuditRecord.Action.REDRIVE, "dead", both, false, null).get(first))
                .isEqualTo(new RedriveService.Result(FAILED, "Re-drive failed (TimeoutException)", Kind.UNREACHABLE));
        doThrow(new TimeoutException("stalled", new java.io.IOException("reset"))).when(audit).catchUp();
        assertThat(service.preview(AuditRecord.Action.REDRIVE, "dead", both, false, null).get(first).kind())
                .as("a timeout anywhere in the chain").isEqualTo(Kind.UNREACHABLE);
        doThrow(new TimeoutException("stalled", new IllegalStateException("closed"))).when(audit).catchUp();
        assertThat(service.preview(AuditRecord.Action.REDRIVE, "dead", both, false, null).get(first).kind())
                .isEqualTo(Kind.UNREACHABLE);
        doNothing().when(audit).catchUp();
        permissions.put("audit", new Permission(false, false, false, false));
        assertThat(service.preview(AuditRecord.Action.REDRIVE, "dead", both, false, null).values())
                .containsOnly(new RedriveService.Result(FAILED, "No Read access to audit", Kind.PERMISSION));
        assertThat(producer.history()).isEmpty();
    }

    @Test void invalidProducerSettingsAreAConfigurationFailure() {
        var invalid = new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC), () -> {
            throw new org.apache.kafka.common.KafkaException("Failed to construct kafka producer",
                    new org.apache.kafka.common.config.ConfigException("delivery.timeout.ms should be at least linger.ms + request.timeout.ms"));
        });
        var result = invalid.redrive("dead", both, false, "alice").get(first);
        assertThat(result.outcome()).isEqualTo(FAILED);
        assertThat(result.kind()).isEqualTo(Kind.CONFIGURATION);
        assertThat(result.reason()).startsWith("Invalid Kafka client configuration: delivery.timeout.ms");
    }

    @Test void auditReloadDuringTheChecksWritesNothing() {
        var reloaded = new RedriveService.Result(FAILED, "The audit was reloaded during this action; retry", Kind.UNAVAILABLE);
        when(audit.generation()).thenReturn(0L, 1L);
        assertThat(service.redrive("dead", both, false, "alice").values()).containsOnly(reloaded);
        // The cleared snapshot showed no archive flag: that "Not archived" skip is not reported.
        when(audit.generation()).thenReturn(0L, 1L);
        assertThat(service.archive("dead", both, false, "alice", null).values()).containsOnly(reloaded);
        assertThat(attempted).isEmpty();
        assertThat(producer.history()).isEmpty();
    }

    @Test void archivedMessagesMustBeUnarchivedBeforeRedrive() {
        var archived = AuditRecord.initial(records.get(first)).withArchive(true, "bob", now, "keep me");
        when(audit.find("dead", 0, 1)).thenReturn(archived);
        var one = List.of(first);
        int sentBefore = producer.history().size();
        for (boolean again : List.of(false, true))
            assertThat(service.redrive("dead", one, again, "alice").get(first))
                    .isEqualTo(new RedriveService.Result(SKIPPED, Statuses.ARCHIVED_BLOCK, Kind.INELIGIBLE));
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
        when(config.ui().pageSize()).thenReturn(1);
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
                .add("__graxa.errors.topic", "input".getBytes(UTF_8)).add("__graxa.errors.offset", "9".getBytes(UTF_8))
                .add("traceparent", "00-abc-01".getBytes(UTF_8)).add("bin", new byte[]{(byte) 0xFE, 0})
                .add("bin", null).add("__graxa.errors.reason", "bad".getBytes(UTF_8));
        var message = new DlqMessage(DLQ, new ConsumerRecord<>("dead", 0, 5, 1L,
                org.apache.kafka.common.record.TimestampType.CREATE_TIME, key.length, value.length, key, value,
                headers, Optional.empty()));
        var target = RedriveService.copy(message, message.record(), now);
        assertThat(target.topic()).isEqualTo("input");
        assertThat(target.key()).isEqualTo(key);
        assertThat(target.value()).isEqualTo(value);
        assertThat(target.headers()).extracting(Header::key).containsExactly("traceparent", "bin", "bin");
        assertThat(target.headers().headers("bin")).extracting(Header::value)
                .containsExactly(new byte[]{(byte) 0xFE, 0}, null);
    }

    @Test void shareGroupReDrivesTheOriginalAndSkipsOneThatIsGone() {
        when(config.dlqs()).thenReturn(List.of(SHARE));
        records.put(first, share(1, "input", 3));
        records.put(second, share(2, "input", 4));
        var original = original(3);
        // Every writer's DLQ headers go from a fetched original too.
        original.headers().add("__graxa.errors.reason", "x".getBytes(UTF_8)).add("__connect.errors.stage", "x".getBytes(UTF_8))
                .add("__dlq.errors.message", "x".getBytes(UTF_8)).add("__streams.errors.exception", "x".getBytes(UTF_8));
        when(browser.originals(anyCollection(), any())).thenReturn(Map.of(first, new DlqBrowser.Original(original, null),
                second, new DlqBrowser.Original(null, "No original at input · 0 · 4")));
        var results = service.redrive("dead", both, false, "alice");
        assertThat(results.get(first).outcome()).isEqualTo(OK);
        assertThat(results.get(second)).isEqualTo(new RedriveService.Result(SKIPPED, "No original at input · 0 · 4", Kind.UNAVAILABLE));
        var sent = producer.history().getFirst();
        assertThat(sent.topic()).isEqualTo("input");
        assertThat(sent.key()).isEqualTo(original.key());
        assertThat(sent.value()).isEqualTo(original.value());
        assertThat(sent.headers()).extracting(Header::key).containsExactly("trace");
        assertThat(attempted).containsExactly("input", "audit");
        assertThat(AuditRecord.parse(producer.history().getLast().value()).key())
                .as("History shows the original's key, not the header-only record's").isEqualTo("k");
    }

    @Test void shareGroupRepeatWithoutItsOriginalIsUnavailable() {
        when(config.dlqs()).thenReturn(List.of(SHARE));
        var target = new RecordMetadata(new TopicPartition("input", 0), 0, 0, 0, 0, 0);
        for (var location : both) {
            var message = share(location.offset(), "input", location.offset() + 2);
            records.put(location, message);
            when(audit.find("dead", 0, location.offset()))
                    .thenReturn(AuditRecord.initial(message).withRedrive(target, null, "bob", now));
        }
        when(browser.originals(anyCollection(), any())).thenReturn(Map.of(first, new DlqBrowser.Original(original(3), null),
                second, new DlqBrowser.Original(null, "No original at input · 0 · 4")));
        var results = service.preview(AuditRecord.Action.REDRIVE, "dead", both, false, null);
        assertThat(results.get(first).kind()).isEqualTo(Kind.REPEAT);
        assertThat(results.get(second)).isEqualTo(new RedriveService.Result(SKIPPED, "No original at input · 0 · 4", Kind.UNAVAILABLE));
    }

    @Test void excludedShareGroupRepeatsAreNotReadOnExecution() {
        when(config.dlqs()).thenReturn(List.of(SHARE));
        records.put(first, share(1, "input", 3));
        records.put(second, share(2, "input", 4));
        when(audit.find("dead", 0, 2)).thenReturn(AuditRecord.initial(records.get(second))
                .withRedrive(new RecordMetadata(new TopicPartition("input", 0), 0, 0, 0, 0, 0), null, "bob", now));
        when(browser.originals(eq(List.of(records.get(first))), any())).thenReturn(Map.of(first, new DlqBrowser.Original(original(3), null)));
        var results = service.redrive("dead", both, false, "alice");
        assertThat(results.get(first).outcome()).isEqualTo(OK);
        assertThat(results.get(second).kind()).isEqualTo(Kind.REPEAT);
    }

    @Test void shareGroupOriginalReadFailureFailsOnlyItsRecordsWithItsKind() {
        when(config.dlqs()).thenReturn(List.of(SHARE));
        records.put(first, share(1, "input", 3));
        records.put(second, message(0, 2, 20, "input"));   // a copy: needs no original
        for (var failure : List.<RuntimeException>of(new TimeoutException("Read stalled"),
                new org.apache.kafka.common.errors.TopicAuthorizationException(Set.of("input")))) {
            doAnswer(call -> {
                DlqBrowser.ReadFailure failed = call.getArgument(1);
                return Map.of(first, new DlqBrowser.Original(null, failed.failed("input", failure)));
            }).when(browser).originals(anyCollection(), any());
            boolean timeout = failure instanceof TimeoutException;
            var expected = new RedriveService.Result(FAILED, "Cannot read the original from input: "
                    + (timeout ? "Re-drive failed (TimeoutException)" : "No Read access to input"),
                    timeout ? Kind.UNREACHABLE : Kind.PERMISSION);
            assertThat(service.preview(AuditRecord.Action.REDRIVE, "dead", both, false, null).get(first)).isEqualTo(expected);
            var results = service.redrive("dead", both, false, "alice");
            assertThat(results.get(first)).isEqualTo(expected);
            assertThat(results.get(second).outcome()).as("the other records still go").isEqualTo(OK);
            assertThat(ActionCommand.exitCode(results.get(first))).isEqualTo(timeout ? Cli.UNREACHABLE : Cli.USAGE);
        }
    }

    @Test void missingSourceHeaderNamesTheHeader() {
        var message = DlqBrowserTest.message(0, 1, 1, null);
        assertThat(message.noSourceReason()).isEqualTo(
                "No single __graxa.errors.topic header (missing or repeated), so the topic it came from (where a re-drive goes) is unknown");
    }

    @Test void dropsOnlyDlqHeadersAndPreservesBytes() {
        var m = records.get(first);
        var h = m.record().headers();
        h.add("producer", new byte[]{-1}).add("producer", null).add("retry.old", new byte[]{1});
        h.add("__graxa.errors.original.timestamp", "7".getBytes(UTF_8));
        h.add("__graxa.errors.group", "graxa-convert".getBytes(UTF_8));
        var target = RedriveService.copy(m, m.record(), now);
        assertThat(target.timestamp()).isEqualTo(now.toEpochMilli());
        assertThat(target.partition()).isNull();
        assertThat(target.key()).isEqualTo(m.record().key());
        assertThat(target.value()).isEqualTo(m.record().value());
        assertThat(target.headers()).extracting(Header::key).containsExactly("producer", "producer", "retry.old");
        assertThat(target.headers().lastHeader("producer").value()).isNull();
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
        var replacement = plain();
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

    @Test void commitTimeoutHasUnknownOutcomeAndRefreshesHistory() {
        producer.commitTransactionException = new org.apache.kafka.common.errors.TimeoutException();
        var results = service.redrive("dead", both, false, "alice");
        assertThat(results.values()).containsOnly(new RedriveService.Result(UNKNOWN, "Outcome unknown, check History", Kind.ERROR));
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
        var blocked = new RedriveService.Result(SKIPPED, "Outcome unknown, check History", Kind.UNAVAILABLE);
        assertThat(shared.redrive("dead", one, false, "alice").get(first)).isEqualTo(blocked);
        var deadline = now.plus(KafkaClients.transactionTimeout());
        when(clock.instant()).thenReturn(deadline.minusMillis(1));
        assertThat(shared.redrive("dead", one, true, "alice").get(first)).isEqualTo(blocked);
        assertThat(shared.archive("dead", one, true, "alice", null).get(first)).isEqualTo(blocked);
        when(clock.instant()).thenReturn(deadline.plusMillis(1));
        // Past the deadline a preview no longer blocks the record: it shows what the audit now says.
        assertThat(shared.preview(AuditRecord.Action.REDRIVE, "dead", one, false, null).get(first).kind()).isEqualTo(Kind.REPEAT);
        var retry = shared.redrive("dead", one, false, "alice").get(first);
        assertThat(retry.outcome()).isEqualTo(SKIPPED);
        assertThat(retry.reason()).startsWith("Re-driven by alice");
        assertThat(replacement.history()).isEmpty();
    }

    @Test void absentAuditAllowsRetryOnlyAfterSuccessfulPostTimeoutCatchUp() {
        var clock = mock(Clock.class);
        when(clock.instant()).thenReturn(now);
        var replacement = plain();
        var clients = new ArrayDeque<>(List.of(producer, replacement));
        var shared = new RedriveService(config, audit, access, browser, clock, clients::remove);
        producer.commitTransactionException = new TimeoutException();
        assertThat(shared.archive("dead", both, true, "alice", null).values()).allMatch(r -> r.outcome() == UNKNOWN);
        assertThat(shared.redrive("dead", both, false, "alice").values()).allMatch(r -> r.outcome() == SKIPPED);
        when(clock.instant()).thenReturn(now.plus(KafkaClients.transactionTimeout()).plusMillis(1));
        doThrow(new TimeoutException()).doNothing().when(audit).catchUp();
        assertThat(shared.archive("dead", both, true, "alice", null).values())
                .containsOnly(new RedriveService.Result(SKIPPED, "Outcome unknown, check History", Kind.UNAVAILABLE));
        assertThat(replacement.history()).isEmpty();
        assertThat(shared.redrive("dead", both, false, "alice").values()).allMatch(r -> r.outcome() == OK);
    }

    @Test void nextActionUsesFreshProducerAfterUncertainCommit() {
        var replacement = plain();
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
                NO_WRITE, Kind.PERMISSION));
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
        var unknown = new Location(0, 4);
        records.put(unknown, message(0, 4, 40, null));
        records.get(unknown).record().headers().remove("__graxa.errors.reason");
        var ambiguous = new Location(0, 5);
        records.put(ambiguous, message(0, 5, 50, "input"));
        records.get(ambiguous).record().headers().add("__dlq.errors.topic", "input".getBytes(UTF_8));
        permissions.put("input", new Permission(true, false, false, false));
        var results = service.redrive("dead", List.of(first, second, gone, missing, unknown, ambiguous), true, "bob");
        assertThat(results.values()).allMatch(r -> r.outcome() == SKIPPED);
        assertThat(results.get(gone).reason()).contains("Expired");
        assertThat(results.get(first).reason()).contains("No single __graxa.errors.topic header");
        assertThat(results.get(unknown).reason()).startsWith("No DLQ source headers");
        assertThat(results.get(ambiguous).reason()).startsWith("Several DLQ writers' headers");
        assertThat(results.get(second).reason()).contains("allow-list");
        assertThat(results.get(missing).reason()).contains("doesn't exist");
        assertThat(producer.history()).isEmpty();
        assertThat(producer.commitCount()).isZero();
        // Ambiguous and Unknown records are archived like any other; their re-drive preview blocks them.
        var archived = service.archive("dead", List.of(unknown, ambiguous), true, "bob", null);
        assertThat(archived.values()).allMatch(r -> r.outcome() == OK);
        assertThat(service.preview(AuditRecord.Action.REDRIVE, "dead", List.of(unknown, ambiguous), true, null).values())
                .allMatch(r -> r.outcome() == SKIPPED && r.kind() == Kind.INELIGIBLE);
    }

    @Test void eachReDriveCountsAndSurvivesArchive() {
        var selected = List.of(first);
        service.archive("dead", selected, true, "alice", null);
        var archived = AuditRecord.parse(producer.history().getLast().value());
        assertThat(archived.redrives()).isZero();
        when(audit.find("dead", 0, 1)).thenReturn(archived);
        service.archive("dead", selected, false, "alice", null); // re-drive needs it unarchived
        var unarchived = AuditRecord.parse(producer.history().getLast().value());
        when(audit.find("dead", 0, 1)).thenReturn(unarchived);
        for (int n = 1; n <= 2; n++) {
            service.redrive("dead", selected, true, "alice");
            var value = producer.history().getLast().value();
            assertThat(new String(value, UTF_8)).contains("\"redrives\":" + n);
            var updated = AuditRecord.parse(value);
            assertThat(updated.redrives()).isEqualTo(n);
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
    }

    @Test void refusesStaleAccessAndMissingAuditPermission() {
        when(access.refresh()).thenReturn(new AccessService.Snapshot(now, now, Set.of("blocked", "input"), true, permissions, Map.of()),
                new AccessService.Snapshot(now, null, Set.of(), true, Map.of("audit", new Permission(false, true, true, false)), Map.of()));
        assertThat(service.redrive("dead", both, false, "bob").get(first).reason()).contains("incomplete", "blocked", "input", now.toString());
        assertThat(service.redrive("dead", both, false, "bob").get(first).reason()).contains("Write", "audit");
        assertThat(attempted).isEmpty();
    }

    @Test void enforcesAllowListAndPageSizeBeforeReading() {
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

    @Test void rearchiveAtPageSizeKeepsFirstNoteAndOnlyWritesNewRow() {
        when(config.ui().pageSize()).thenReturn(2);
        var original = AuditRecord.initial(records.get(first)).withArchive(true, "alice", now, "first note");
        when(audit.find("dead", 0, 1)).thenReturn(original);
        var result = service.archive("dead", both, true, "bob", "second note");
        assertThat(result.get(first)).isEqualTo(new RedriveService.Result(SKIPPED, "Already archived", Kind.INELIGIBLE));
        assertThat(result.get(second).outcome()).isEqualTo(OK);
        assertThat(producer.history()).hasSize(1);
        var sent = AuditRecord.parse(producer.history().getFirst().value());
        assertThat(sent.dlqOffset()).isEqualTo(second.offset());
        assertThat(sent.archiveNote()).isEqualTo("second note");
        verify(audit).committed(eq(sent), anyInt(), anyLong(), anyLong());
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
            assertThat(result.values()).containsOnly(new RedriveService.Result(FAILED, "No Read access to " + topic, Kind.PERMISSION));
            permissions.put(topic, full);
        }
        verifyNoInteractions(browser);
        assertThat(attempted).isEmpty();
    }

    @Test void failedAuditRefreshDoesNotRewriteAnAcknowledgedCommit() {
        doNothing().doThrow(new IllegalStateException("reader unavailable")).when(audit).catchUp();
        var outcome = service.redrive("dead", both, false, "user");
        assertThat(outcome.values()).containsOnly(new RedriveService.Result(OK, null, null));
        verify(audit, times(2)).committed(any(), anyInt(), anyLong(), anyLong());
        assertThat(producer.commitCount()).isOne();
    }

    private MockProducer<byte[], byte[]> plain() {
        return new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
    }

    /** Fenced on send, as a real producer reports it: the send's future fails, then abort fails too. */
    private MockProducer<byte[], byte[]> fencedOnSend() {
        var fenced = new MockProducer<byte[], byte[]>(true, null, new ByteArraySerializer(), new ByteArraySerializer()) {
            @Override public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
                return CompletableFuture.failedFuture(new ProducerFencedException("taken over"));
            }
        };
        fenced.abortTransactionException = new ProducerFencedException("taken over");
        return fenced;
    }

    @Test void producerIsInitializedBeforeTheAuditCatchUp() {
        var order = new ArrayList<String>();
        var watched = new MockProducer<byte[], byte[]>(true, null, new ByteArraySerializer(), new ByteArraySerializer()) {
            @Override public synchronized void initTransactions() {
                order.add("init");
                super.initTransactions();
            }
        };
        doAnswer(call -> order.add("catchUp")).when(audit).catchUp();
        new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC), () -> watched)
                .archive("dead", both, true, "a", null);
        assertThat(order).startsWith("init", "catchUp");
    }

    @Test void fencedBeforeCommitRetriesOnceWithAFreshProducer() {
        var direct = plain();
        direct.beginTransactionException = new InvalidProducerEpochException("taken over");
        for (var fenced : List.of(fencedOnSend(), direct)) {
            var replacement = plain();
            var clients = new ArrayDeque<>(List.of(fenced, replacement));
            var shared = new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC), clients::remove);
            assertThat(shared.redrive("dead", both, false, "a").values()).containsOnly(new RedriveService.Result(OK, null, null));
            assertThat(fenced.closed()).isTrue();
            assertThat(replacement.commitCount()).isOne();
        }
    }

    @Test void fencedAgainFailsAndAFencedCommitStaysUnknown() {
        var clients = new ArrayDeque<>(List.of(fencedOnSend(), fencedOnSend()));
        var shared = new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC), clients::remove);
        assertThat(shared.redrive("dead", both, false, "a").values())
                .containsOnly(new RedriveService.Result(FAILED, "Another graxa-dlq writer is active; retry", Kind.ERROR));
        assertThat(clients).isEmpty();
        producer.commitTransactionException = new ProducerFencedException("taken over");
        assertThat(service.redrive("dead", both, false, "a").values())
                .containsOnly(new RedriveService.Result(UNKNOWN, "Outcome unknown, check History", Kind.ERROR));
    }

    @Test void failedAbortKeepsTheOriginalFailure() {
        failTopic = "input";
        producer.abortTransactionException = new ProducerFencedException("taken over");
        var result = service.redrive("dead", both, false, "a").get(first);
        assertThat(result).isEqualTo(new RedriveService.Result(FAILED, "No Write access to input", Kind.PERMISSION));
    }

    @Test void retryAfterFencingSeesTheOtherWritersReDrive() {
        var redriven = new AuditRecord("dead", 0, 1, "k", "bad", "input", 0, 8, 1, "bob", now);
        when(audit.find("dead", 0, 1)).thenReturn(null, redriven);
        var clients = new ArrayDeque<>(List.of(fencedOnSend(), plain()));
        var shared = new RedriveService(config, audit, access, browser, Clock.fixed(now, ZoneOffset.UTC), clients::remove);
        var result = shared.redrive("dead", List.of(first), false, "a").get(first);
        assertThat(result.outcome()).isEqualTo(SKIPPED);
        assertThat(result.reason()).startsWith("Re-driven by bob");
    }
}
