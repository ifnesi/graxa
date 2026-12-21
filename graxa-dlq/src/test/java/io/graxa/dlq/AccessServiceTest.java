package io.graxa.dlq;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.*;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.junit.jupiter.api.extension.ExtendWith;

import java.time.*;
import java.util.*;
import java.util.concurrent.ExecutionException;

import static io.graxa.dlq.AccessService.Availability.*;
import static io.graxa.dlq.AccessService.Status.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.kafka.common.acl.AclOperation.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class AccessServiceTest {
    private final Instant now = Instant.parse("2026-12-10T12:00:00Z");
    private final Admin admin = mock(Admin.class);
    private final Map<String, KafkaFuture<TopicDescription>> descriptions = new HashMap<>();
    private final DlqProperties.Dlq dlq = new DlqProperties.Dlq("dead",
            List.of("bad"), DlqProperties.ValueFormat.TEXT, List.of("in", "missing", "denied", "readonly"));
    private final DlqProperties config = mock(DlqProperties.class);
    private final AuditService reader = mock(AuditService.class);
    private AccessService access;
    private long floor = 5;

    private KafkaFuture<TopicDescription> topic(String name, AclOperation... operations) {
        var partition = new TopicPartitionInfo(0, null, List.of(), List.of());
        return KafkaFuture.completedFuture(new TopicDescription(name, false, List.of(partition), Set.of(operations)));
    }

    @Test void shareGroupNeedsAValidReferenceReadAccessAndARetainedOriginal() {
        var snapshot = access.refresh();
        assertThat(snapshot.status(queues("in"), false)).isEqualTo(NO_READ_ACCESS);
        assertThat(snapshot.originalUnreadable(queues("in"))).startsWith("No Read access to in");
        assertThat(snapshot.status(message(dlq, "in"), false)).as("a Kafka Streams copy needs no original").isEqualTo(READY);
        descriptions.put("in", topic("in", READ, WRITE));
        snapshot = access.refresh();
        assertThat(snapshot.status(queues("in"), false)).isEqualTo(READY);   // offset 7, floor 5
        floor = 8;
        snapshot = access.refresh();
        assertThat(snapshot.status(queues("in"), false)).isEqualTo(ORIGINAL_EXPIRED);
        var invalid = queues("in");
        invalid.record().headers().remove("__dlq.errors.offset");
        assertThat(snapshot.status(invalid, false)).isEqualTo(INVALID_SOURCE);
        assertThat(snapshot.originalUnreadable(invalid)).startsWith("Invalid source reference");
    }

    /** A Kafka Streams copy (it has a value) that names {@code source} as the topic it came from, at partition 0, offset 7. */
    static DlqMessage message(DlqProperties.Dlq dlq, String source) {
        return message(dlq, "__streams.errors.", source);
    }

    /** A Queues for Kafka record (the broker's headers): re-driven from its original at {@code source} · 0 · 7. */
    private DlqMessage queues(String source) {
        return message(dlq, "__dlq.errors.", source);
    }

    private static DlqMessage message(DlqProperties.Dlq dlq, String prefix, String source) {
        var headers = new RecordHeaders();
        if (source != null) headers.add(prefix + "topic", source.getBytes(UTF_8))
                .add(prefix + "partition", "0".getBytes(UTF_8)).add(prefix + "offset", "7".getBytes(UTF_8));
        return new DlqMessage(dlq, new ConsumerRecord<>("dead", 0, 0, 0L, TimestampType.CREATE_TIME, 0, 1,
                null, "v".getBytes(UTF_8), headers, Optional.empty()));
    }

    @SuppressWarnings("unchecked")
    private KafkaFuture<TopicDescription> failure(Exception cause) throws Exception {
        KafkaFuture<TopicDescription> result = mock(KafkaFuture.class);
        when(result.get()).thenThrow(new ExecutionException(cause));
        return result;
    }

    @BeforeEach void setup() throws Exception {
        when(config.dlqs()).thenReturn(List.of(dlq));
        when(config.dlq(anyString())).thenCallRealMethod();
        when(config.audit()).thenReturn(new DlqProperties.Audit("log", Duration.ofDays(1), Duration.ofHours(1)));
        var ui = mock(DlqProperties.Ui.class);
        when(ui.pageSize()).thenReturn(2);
        when(config.ui()).thenReturn(ui);
        descriptions.put("log", topic("log", READ, WRITE));
        descriptions.put("dead", topic("dead", READ));
        descriptions.put("in", topic("in", WRITE));
        descriptions.put("readonly", topic("readonly", READ));
        descriptions.put("missing", failure(new UnknownTopicOrPartitionException()));
        descriptions.put("denied", failure(new TopicAuthorizationException(Set.of("denied"))));
        var result = mock(DescribeTopicsResult.class);
        when(result.topicNameValues()).thenReturn(descriptions);
        when(admin.describeTopics(eq(descriptions.keySet()), any(DescribeTopicsOptions.class))).thenAnswer(call -> {
            DescribeTopicsOptions options = call.getArgument(1);
            assertThat(options.includeAuthorizedOperations()).isTrue();
            return result;
        });
        when(admin.listOffsets(anyMap())).thenAnswer(call -> {
            Map<TopicPartition, OffsetSpec> request = call.getArgument(0);
            assertThat(request.keySet()).containsExactlyInAnyOrder(new TopicPartition("dead", 0),
                    new TopicPartition("in", 0), new TopicPartition("readonly", 0));
            var offsets = new HashMap<TopicPartition, KafkaFuture<ListOffsetsResultInfo>>();
            request.forEach((partition, spec) -> {
                assertThat(spec).isInstanceOf(OffsetSpec.earliest().getClass());
                offsets.put(partition, KafkaFuture.completedFuture(new ListOffsetsResultInfo(floor, -1, Optional.empty())));
            });
            return new ListOffsetsResult(offsets);
        });
        when(reader.loaded()).thenReturn(true);
        access = new AccessService(admin, config, Clock.fixed(now, ZoneOffset.UTC), reader);
    }

    @Test void startupRequiresBothChecks() {
        assertThat(access.ready()).isFalse();
        assertThat(access.snapshot().status(message(dlq, "in"), false)).isEqualTo(CHECKING);
        when(reader.loaded()).thenReturn(false);
        access.start();
        verify(admin).listOffsets(anyMap());
        assertThat(access.ready()).isFalse();
        assertThat(access.snapshot().status(message(dlq, "denied"), false)).isEqualTo(CHECKING);
        when(reader.loaded()).thenReturn(true);
        assertThat(access.ready()).isTrue();
        assertThat(access.snapshot().status(message(dlq, "denied"), false)).isEqualTo(NO_WRITE_ACCESS);
    }

    @Test @ExtendWith(OutputCaptureExtension.class)
    void timeoutRetainsCachedResultsAndWarnsOnce(CapturedOutput output) {
        var before = access.refresh();
        doThrow(new TimeoutException()).when(admin).describeTopics(anyCollection(), any(DescribeTopicsOptions.class));
        access.refresh();
        var after = access.refresh();
        assertThat(after.failedAt()).isEqualTo(now);
        assertThat(after.topics()).isEqualTo(before.topics());
        assertThat(after.floors()).isEqualTo(before.floors());
        assertThat(after.status(message(dlq, "in"), false)).isEqualTo(READY);
        assertThat(output.getAll()).containsOnlyOnce("Access check failed for in (TimeoutException)");
    }

    @Test void initialTimeoutKeepsReadinessFalse() {
        doThrow(new TimeoutException()).when(admin).listOffsets(anyMap());
        access.start();
        assertThat(access.ready()).isFalse();
        assertThat(access.snapshot().status(message(dlq, "in"), false)).isEqualTo(CHECKING);
    }

    @Test void offsetTimeoutRetainsPermissionAndFloors() {
        access.refresh();
        descriptions.put("in", topic("in", READ));
        floor++;
        var failed = mock(ListOffsetsResult.class);
        when(failed.partitionResult(any())).thenThrow(new TimeoutException());
        doReturn(failed).when(admin).listOffsets(anyMap());
        var snapshot = access.refresh();
        assertThat(snapshot.failedAt()).isEqualTo(now);
        assertThat(snapshot.status(message(dlq, "in"), false)).isEqualTo(READY);
        assertThat(snapshot.availability("in", 0, 5)).isEqualTo(AVAILABLE);
    }

    @Test void individualTimeoutDoesNotBlockOtherUpdates() throws Exception {
        access.refresh();
        floor++;
        descriptions.put("log", failure(new TimeoutException()));
        var snapshot = access.refresh();
        assertThat(snapshot.auditUsable("log")).isTrue();
        assertThat(snapshot.failedTopics()).containsExactly("log");
        assertThat(snapshot.failedAt()).isEqualTo(now);
        assertThat(snapshot.availability("in", 0, 5)).isEqualTo(EXPIRED);
        descriptions.put("log", topic("log", READ));
        assertThat(access.refresh().failedAt()).isNull();
        assertThat(access.snapshot().auditUsable("log")).isFalse();
    }

    @Test void statusPriorityAndAuditGate() {
        var snapshot = access.refresh();
        assertThat(snapshot.checkedAt()).isEqualTo(now);
        assertThat(snapshot.auditUsable("log")).isTrue();
        assertThat(snapshot.permission("dead").read()).isTrue();
        assertThat(snapshot.status(message(dlq, null), true)).as("no writer's headers").isEqualTo(NO_WRITER);
        var noTopic = message(dlq, "in");
        noTopic.record().headers().remove("__streams.errors.topic");
        assertThat(snapshot.status(noTopic, true)).as("a known writer, no topic header").isEqualTo(NO_SOURCE);
        var both = message(dlq, "in");
        both.record().headers().add("__connect.errors.topic", "shipments".getBytes(UTF_8));
        assertThat(both.writer()).isEqualTo(DlqMessage.Writer.AMBIGUOUS);
        assertThat(snapshot.status(both, false)).as("two writers' headers").isEqualTo(NO_WRITER);
        assertThat(snapshot.status(message(dlq, "unlisted"), true)).isEqualTo(NOT_ALLOWED);
        assertThat(snapshot.status(message(dlq, "missing"), true)).isEqualTo(TOPIC_MISSING);
        assertThat(snapshot.status(message(dlq, "denied"), true)).isEqualTo(NO_WRITE_ACCESS);
        assertThat(snapshot.status(message(dlq, "readonly"), true)).isEqualTo(NO_WRITE_ACCESS);
        assertThat(snapshot.status(message(dlq, "in"), true)).isEqualTo(REDRIVEN);
        assertThat(snapshot.status(message(dlq, "in"), false)).isEqualTo(READY);
        descriptions.put("log", topic("log", READ));
        descriptions.put("dead", topic("dead", DESCRIBE));
        var changed = access.refresh();
        assertThat(changed.auditUsable("log")).isFalse();
        assertThat(changed.permission("dead").read()).isFalse();
        descriptions.put("log", topic("log", WRITE));
        assertThat(access.refresh().auditUsable("log")).isFalse();
    }

    @Test @ExtendWith(OutputCaptureExtension.class)
    void refreshReplacesCacheAndLogsOnlyChanges(CapturedOutput output) {
        access.refresh();
        floor++;
        descriptions.put("in", topic("in", DESCRIBE));
        assertThat(access.snapshot().availability("in", 0, 5)).isEqualTo(AVAILABLE);
        verify(admin).listOffsets(anyMap());
        access.refresh();
        access.refresh();
        assertThat(access.snapshot().availability("in", 0, 5)).isEqualTo(EXPIRED);
        assertThat(access.snapshot().status(message(dlq, "in"), false)).isEqualTo(NO_WRITE_ACCESS);
        assertThat(output.getAll()).containsOnlyOnce("Access in WRITE denied");
        verify(admin, times(3)).listOffsets(anyMap());
    }

    private AuditRecord row(String topic, long offset, String target, long copy, String user, int age) {
        return new AuditRecord(topic, 0, offset, null, "bad", target, 0, copy, 1, user, now.minusSeconds(age));
    }

    @Test void historyFiltersByLatestActionActorAndTimeWithoutInventingACopy() {
        var audit = mock(AuditService.class);
        var archived = AuditRecord.initial(DlqBrowserTest.message(0, 5, 1, null))
                .withArchive(true, "alice", now, "checked");
        var cleared = row("dead", 6, "in", 5, "bob", 60)
                .withArchive(true, "bob", now.minusSeconds(5), null)
                .withArchive(false, "alice", now.minusSeconds(1), null);
        when(audit.records()).thenReturn(List.of(cleared, archived));
        access.refresh();
        var history = new HistoryService(audit, access, config);
        var start = now.minusSeconds(2);
        assertThat(history.page("dead", start, now, "alice", null, null, 0).rows()).containsExactly(
                new HistoryService.Row(archived, AVAILABLE, null), new HistoryService.Row(cleared, AVAILABLE, AVAILABLE));
        assertThat(history.page("dead", start, now, null, null, AuditRecord.Action.ARCHIVE, 0).rows())
                .extracting(HistoryService.Row::record).containsExactly(archived);
        assertThat(history.page("dead", start, now, "LiC", "N", null, 0).rows())
                .extracting(HistoryService.Row::record).containsExactly(cleared);
        assertThat(history.page("dead", start, now, "alice", "in", AuditRecord.Action.UNARCHIVE, 0).rows())
                .extracting(HistoryService.Row::record).containsExactly(cleared);
        assertThat(history.page("dead", start, now, "bob", "N", null, 0).rows()).isEmpty();
        assertThat(history.page("dead", start, now, null, null, AuditRecord.Action.REDRIVE, 0).rows()).isEmpty();
    }

    @Test void historyUsesCachedFloorsFiltersAndNewestFirstPages() {
        var audit = mock(AuditService.class);
        var first = row("dead", 5, "in", 4, "a", 0);
        var second = row("dead", 4, "in", 5, "b", 1);
        var third = row("dead", 6, "denied", 9, "a", 2);
        var fourth = row("dead", 7, "removed", 9, "b", 3);
        when(audit.records()).thenReturn(List.of(third, second, first, fourth,
                row("other", 1, "in", 1, "a", 1), row("dead", 8, "in", 8, "a", 4)));
        access.refresh();
        var history = new HistoryService(audit, access, config);
        var start = now.minusSeconds(3);
        assertThat(history.page("dead", start, now, null, null, null, 0).rows()).containsExactly(
                new HistoryService.Row(first, AVAILABLE, EXPIRED), new HistoryService.Row(second, EXPIRED, AVAILABLE));
        assertThat(history.page("dead", start, now, null, null, null, 0).total()).isEqualTo(4);
        assertThat(history.page("dead", start, now, null, null, null, 1).rows()).containsExactly(
                new HistoryService.Row(third, AVAILABLE, NO_ACCESS), new HistoryService.Row(fourth, AVAILABLE, NO_ACCESS));
        assertThat(history.page("dead", start, now, "a", "in", null, 0).rows())
                .extracting(HistoryService.Row::record).containsExactly(first);
        assertThat(history.page("dead", start, now.minusSeconds(1), null, null, null, 0).rows())
                .extracting(HistoryService.Row::record).containsExactly(second, third);
        verify(admin).listOffsets(anyMap());
    }

    @Test void zeroOffsetIsAvailableAndNegativeFloorPreservesLastGoodSnapshot() {
        floor = 0;
        var initial = access.refresh();
        assertThat(initial.failedTopics()).isEmpty();
        assertThat(initial.availability("dead", 0, 0)).isEqualTo(AVAILABLE);
        assertThat(initial.availability("dead", 1, 0)).isEqualTo(NO_ACCESS);
        floor = -1;
        var incomplete = access.refresh();
        assertThat(incomplete.failedTopics()).containsExactlyInAnyOrder("dead", "readonly", "in");
        assertThat(incomplete.floors()).isEqualTo(initial.floors());
        assertThat(incomplete.incompleteReason("now")).isEqualTo("Access check incomplete for dead, in, readonly at now");
        when(reader.loaded()).thenReturn(false);
        assertThat(access.ready()).isFalse();
    }

    @Test void denialOnOnePartitionDropsAllCachedFloorsForThatTopic() {
        access.refresh();
        var partitions = List.of(new TopicPartitionInfo(0, null, List.of(), List.of()),
                new TopicPartitionInfo(1, null, List.of(), List.of()));
        descriptions.put("in", KafkaFuture.completedFuture(new TopicDescription("in", false, partitions, Set.of(WRITE))));
        var offsets = mock(ListOffsetsResult.class);
        doReturn(offsets).when(admin).listOffsets(anyMap());
        when(offsets.partitionResult(any())).thenReturn(KafkaFuture.completedFuture(
                new ListOffsetsResultInfo(8, -1, Optional.empty())));
        when(offsets.partitionResult(new TopicPartition("in", 1)))
                .thenThrow(new TopicAuthorizationException(Set.of("in")));
        var result = access.refresh();
        assertThat(result.failedTopics()).isEmpty();
        assertThat(result.status(message(dlq, "in"), false)).isEqualTo(NO_WRITE_ACCESS);
        assertThat(result.availability("in", 0, 10)).isEqualTo(NO_ACCESS);
        assertThat(result.availability("dead", 0, 7)).isEqualTo(EXPIRED);
    }

    @Test void missingOperationsCannotEstablishReadinessAndInterruptRestoresFlag() throws Exception {
        descriptions.put("log", KafkaFuture.completedFuture(new TopicDescription("log", false, List.of(), null)));
        var incomplete = access.refresh();
        assertThat(incomplete.ready()).isFalse();
        assertThat(incomplete.failedTopics()).containsExactly("log");
        assertThat(incomplete.auditUsable("log")).isFalse();
        var interrupted = descriptions.get("denied");
        doThrow(new InterruptedException()).when(interrupted).get();
        try {
            org.assertj.core.api.Assertions.assertThatThrownBy(access::refresh)
                    .isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(InterruptedException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }
}
