package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.time.*;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AuditServiceTest {
    private final Clock clock = Clock.fixed(Instant.parse("2026-12-15T12:00:00Z"), ZoneOffset.UTC);
    private final DlqProperties.Audit config = new DlqProperties.Audit("log", Duration.ofDays(2), Duration.ofHours(1));
    private final TopicPartition partition = new TopicPartition(config.topic(), 0);
    private final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>("earliest");
    private final AuditService audit = new AuditService(config, clock, consumer);

    private AuditRecord row(int count, Instant at) {
        return new AuditRecord("dead", 2, 7, "ø", "bad", "input", 1, 8, count, "user", at);
    }

    private ConsumerRecord<byte[], byte[]> event(long offset, AuditRecord row) {
        return new ConsumerRecord<>(config.topic(), 0, offset, "dead:2:7".getBytes(UTF_8),
                row == null ? null : row.json());
    }

    @Test void localCommitFromBeforeAResetIsIgnoredAndTheReloadReadsIt() {
        snapshot(0);
        audit.catchUp();
        long before = audit.generation();
        var local = row(2, clock.instant());
        snapshot(1);
        consumer.schedulePollTask(() -> { throw new TimeoutException("read failed"); });
        assertThatThrownBy(audit::catchUp).isInstanceOf(TimeoutException.class);
        consumer.schedulePollTask(() -> { throw new TimeoutException("read failed"); });
        assertThatThrownBy(audit::catchUp).isInstanceOf(TimeoutException.class);   // reset, then fails
        audit.committed(local, 0, 0, before);
        assertThat(audit.records()).isEmpty();
        consumer.schedulePollTask(() -> consumer.addRecord(event(0, local)));
        audit.catchUp();
        assertThat(audit.records()).containsExactly(local);
    }

    @Test void lateLocalCommitCannotReplaceNewerEntryOrTombstone() {
        long generation = audit.generation();
        var drive = row(1, clock.instant());
        var archive = drive.withArchive(true, "alice", clock.instant(), "checked");
        audit.apply(event(2, archive));             // another writer's newer entry, read in the background
        audit.committed(drive, 0, 1, generation);   // this writer's older commit, published late
        assertThat(audit.records()).containsExactly(archive);
        audit.apply(event(3, null));
        audit.committed(archive, 0, 2, generation);
        assertThat(audit.records()).isEmpty();
    }

    @Test void evictionKeepsTombstonePositionsWhileAPublicationIsInFlight() {
        var times = mock(Clock.class);
        when(times.instant()).thenReturn(clock.instant());
        var reader = new AuditService(config, times, consumer);
        long generation = reader.generation();
        reader.apply(event(3, null));
        when(times.instant()).thenReturn(clock.instant().plus(config.retention()).plusSeconds(1));
        reader.beginPublication();
        reader.evict();
        reader.committed(row(1, times.instant()), 0, 2, generation);
        reader.endPublication();
        assertThat(reader.records()).isEmpty();
    }

    @Test void delayedReplayCannotUndoNewerLocalCommit() {
        var drive = row(1, clock.instant());
        var archive = drive.withArchive(true, "alice", clock.instant(), "checked");
        audit.committed(drive, 0, 1, audit.generation());
        audit.committed(archive, 0, 2, audit.generation());
        audit.apply(event(1, drive));
        assertThat(audit.records()).containsExactly(archive);
        audit.apply(event(2, archive));
        audit.apply(event(3, null));
        assertThat(audit.records()).isEmpty();
    }

    @Test void actionsWriteEnumNames() {
        var drive = row(1, clock.instant());
        var archive = drive.withArchive(true, "alice", clock.instant(), "checked");
        var undo = archive.withArchive(false, "bob", clock.instant(), null);
        assertThat(List.of(drive, archive, undo)).extracting(r -> r.action().toString())
                .containsExactly("Re-drive", "Archive", "Unarchive");
        for (var record : List.of(drive, archive, undo)) {
            var json = new String(record.json(), UTF_8);
            var name = record.action().name();
            assertThat(json).contains("\"action\":\"" + name + "\"");
            assertThat(AuditRecord.parse(record.json())).isEqualTo(record);
        }
    }

    @Test void latestActionControlsRetention() {
        var old = row(1, clock.instant().minus(config.retention()).minusSeconds(1));
        var archived = old.withArchive(true, "alice", clock.instant(), "checked");
        audit.apply(event(1, archived));
        audit.evict();
        assertThat(audit.records()).containsExactly(archived);
        var expired = AuditRecord.initial(DlqBrowserTest.message(2, 7, 10, null))
                .withArchive(true, "alice", clock.instant().minus(config.retention()).minusSeconds(1), null);
        audit.apply(event(2, expired));
        assertThat(audit.records()).containsExactly(expired);
        audit.evict();
        assertThat(audit.records()).isEmpty();
    }

    @Test void jsonUsesUtcAndPreservesKeys() {
        var first = row(1, clock.instant());
        assertThat(first.id()).isEqualTo("dead:2:7");
        assertThat(new String(first.json(), UTF_8)).contains("\"redrivenAt\":\"" + clock.instant() + "\"");
        assertThat(AuditRecord.parse(first.json())).isEqualTo(first);
        assertThat(AuditRecord.encodeKey("ø".getBytes(UTF_8))).isEqualTo("ø");
        assertThat(AuditRecord.encodeKey(new byte[]{-1})).isEqualTo("base64:/w==");
        assertThat(AuditRecord.encodeKey(null)).isNull();
    }

    @Test @ExtendWith(OutputCaptureExtension.class)
    void malformedRecordsDoNotInterruptSnapshot(CapturedOutput output) {
        consumer.updatePartitions(config.topic(), List.of(new PartitionInfo(config.topic(), 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, 5L));
        var first = row(1, clock.instant());
        var last = new AuditRecord("dead", 2, 8, null, "bad", "input", 1, 9, 1, "user", clock.instant());
        var extended = new String(last.json(), UTF_8).replace("}", ",\"future\":true}").getBytes(UTF_8);
        consumer.schedulePollTask(() -> {
            consumer.addRecord(event(0, first));
            consumer.addRecord(new ConsumerRecord<>(config.topic(), 0, 1, null, first.json()));
            consumer.addRecord(new ConsumerRecord<>(config.topic(), 0, 2, first.id().getBytes(UTF_8),
                    "private-payload".getBytes(UTF_8)));
            consumer.addRecord(event(3, last));
            consumer.addRecord(new ConsumerRecord<>(config.topic(), 0, 4, last.id().getBytes(UTF_8), extended));
        });
        audit.catchUp();
        assertThat(audit.loaded()).isTrue();
        assertThat(audit.records()).containsExactlyInAnyOrder(first, last);
        for (int offset = 1; offset <= 3; offset++)
            assertThat(output.getAll()).containsOnlyOnce("Skipping invalid audit record log-0 offset " + offset);
        assertThat(output.getAll()).doesNotContain("private-payload", "redrivenBy");
    }

    @Test void snapshotThenCatchUpReplacesAndRemoves() {
        consumer.updatePartitions(config.topic(), List.of(new PartitionInfo(config.topic(), 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 4L));
        consumer.updateEndOffsets(Map.of(partition, 5L));
        var first = row(1, clock.instant());
        consumer.schedulePollTask(() -> {
            assertThat(audit.loaded()).isFalse();
            consumer.addRecord(event(4, first));
        });
        audit.catchUp();
        assertThat(audit.loaded()).isTrue();
        assertThat(audit.find("dead", 2, 7)).isEqualTo(first);
        var repeat = row(2, clock.instant());
        consumer.updateEndOffsets(Map.of(partition, 6L));
        consumer.addRecord(event(5, repeat));
        audit.catchUp();
        assertThat(audit.records()).containsExactly(repeat);
        consumer.updateEndOffsets(Map.of(partition, 7L));
        consumer.addRecord(event(6, null));
        audit.catchUp();
        assertThat(audit.records()).isEmpty();
    }

    @Test void backgroundReaderFollowsEmptySnapshotAndStops() throws InterruptedException {
        consumer.updatePartitions(config.topic(), List.of(new PartitionInfo(config.topic(), 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, 0L));
        var nextPoll = new CountDownLatch(1);
        var record = row(1, clock.instant());
        consumer.schedulePollTask(() -> consumer.addRecord(event(0, record)));
        consumer.schedulePollTask(nextPoll::countDown);
        audit.start();
        try {
            assertThat(nextPoll.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(audit.loaded()).isTrue();
            assertThat(audit.records()).containsExactly(record);
        } finally {
            audit.stop();
        }
        assertThat(consumer.closed()).isTrue();
    }

    @Test void evictionUsesRedriveTimeAndKeepsBoundary() {
        var cutoff = clock.instant().minus(config.retention());
        audit.apply(event(0, row(1, cutoff)));
        audit.evict();
        assertThat(audit.records()).hasSize(1);
        audit.apply(event(1, row(1, cutoff.minusMillis(1))));
        audit.evict();
        assertThat(audit.records()).isEmpty();
    }

    @Test void missingAuditTopicNeverReportsLoaded() {
        assertThatThrownBy(audit::catchUp).isInstanceOf(IllegalStateException.class);
        assertThat(audit.loaded()).isFalse();
    }

    private void snapshot(long end) {
        consumer.updatePartitions(config.topic(), List.of(new PartitionInfo(config.topic(), 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, end));
    }

    @Test void invalidActionOrTimestampCannotPoisonEviction() {
        var valid = row(1, clock.instant());
        audit.apply(event(0, valid));
        String base = "{\"dlqTopic\":\"dead\",\"dlqPartition\":2,\"dlqOffset\":7,";
        for (var field : List.of("\"action\":\"ARCHIVE\"", "\"actionAt\":\"" + clock.instant() + "\"")) {
            byte[] bytes = (base + field + "}").getBytes(UTF_8);
            audit.apply(new ConsumerRecord<>(config.topic(), 0, 1, valid.id().getBytes(UTF_8), bytes));
            audit.evict();
            assertThat(audit.records()).containsExactly(valid);
        }
    }

    @Test void failedPollUnloadsAndRecoveryReplaysOnlyCurrentRows() {
        snapshot(1);
        consumer.schedulePollTask(() -> consumer.addRecord(event(0, row(1, clock.instant()))));
        audit.catchUp();
        assertThat(audit.loaded()).isTrue();
        assertThat(audit.records()).hasSize(1);
        snapshot(2);
        consumer.schedulePollTask(() -> { throw new TimeoutException("read failed"); });
        assertThatThrownBy(audit::catchUp).isInstanceOf(TimeoutException.class).hasMessage("read failed");
        assertThat(audit.loaded()).isFalse();

        var replacement = new AuditRecord("dead", 2, 8, "new", "bad", "input", 1, 9, 1, "bob", clock.instant());
        consumer.schedulePollTask(() -> {
            assertThat(consumer.position(partition)).isZero();
            assertThat(audit.records()).isEmpty();
            consumer.addRecord(new ConsumerRecord<>("log", 0, 0, replacement.id().getBytes(UTF_8), replacement.json()));
            consumer.addRecord(event(1, row(2, clock.instant().minus(config.retention()).minusMillis(1))));
        });
        audit.catchUp();
        assertThat(audit.loaded()).isTrue();
        assertThat(audit.records()).containsExactly(replacement);
    }

    @Test void progressRestartsDeadlineAndAnEmptyPollAtTheDeadlineFails() {
        snapshot(2);
        long timeout = KafkaClients.consumerTimeout(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG).toNanos();
        var nanos = new java.util.concurrent.atomic.AtomicLong();
        var reader = new AuditService(config, clock, consumer, nanos::get);
        consumer.schedulePollTask(() -> {
            nanos.set(timeout - 1);
            consumer.addRecord(event(0, row(1, clock.instant())));
        });
        consumer.schedulePollTask(() -> nanos.addAndGet(timeout - 1));
        consumer.schedulePollTask(nanos::incrementAndGet);
        consumer.schedulePollTask(() -> fail("stalled reader did not time out"));
        assertThatThrownBy(reader::catchUp).isInstanceOf(TimeoutException.class).hasMessageContaining("stalled");
        assertThat(nanos.get()).isEqualTo(2 * timeout - 1);
        assertThat(reader.loaded()).isFalse();
    }
}
