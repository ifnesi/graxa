package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.graxa.dlq.RedriveService.Outcome.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class AutoArchiverTest {
    private static final DlqProperties.Dlq DLQ = new DlqProperties.Dlq("dead", "err.", "retry.",
            List.of("bad"), DlqProperties.ValueFormat.TEXT, List.of("input"), 5);
    private final DlqProperties config = DlqBrowserTest.config(2, 100, 2);
    private final DlqBrowser browser = mock(DlqBrowser.class);
    private final AuditService audit = mock(AuditService.class);
    private final AccessService access = mock(AccessService.class);
    private final RedriveService redrive = mock(RedriveService.class);
    private final AutoArchiver archiver = new AutoArchiver(config, browser, audit, access, redrive);
    private final Map<String, AccessService.Permission> topics = new HashMap<>();

    /** A DLQ record whose next attempt is {@code attempt} (re-drive count header = attempt - 1). */
    private static DlqMessage message(long offset, Integer attempt) {
        var headers = new RecordHeaders();
        if (attempt == null) headers.add("retry.count", "x".getBytes(UTF_8));
        else if (attempt > 1) headers.add("retry.count", Integer.toString(attempt - 1).getBytes(UTF_8));
        return new DlqMessage(DLQ, new ConsumerRecord<>("dead", 0, offset, 10L, TimestampType.CREATE_TIME,
                0, 0, new byte[0], new byte[0], headers, Optional.empty()));
    }

    /** A scanFrom answer that applies the sweep's keep function to {@code messages}, like DlqBrowser does. */
    static org.mockito.stubbing.Answer<DlqBrowser.Batch<Object>> scanning(List<DlqMessage> messages, Map<Integer, Long> next) {
        return call -> {
            java.util.function.Function<DlqMessage, Object> keep = call.getArgument(3);
            return new DlqBrowser.Batch<>(messages.stream().map(keep).filter(java.util.Objects::nonNull).toList(), next, true);
        };
    }

    private static DlqMessage.Location at(long offset) { return new DlqMessage.Location(0, offset); }

    @BeforeEach void setup() {
        when(config.dlqs()).thenReturn(List.of(DLQ));
        when(audit.loaded()).thenReturn(true);
        var full = new AccessService.Permission(false, true, true, true);
        topics.put("dead", full);
        topics.put("audit", full);
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(Instant.EPOCH, null, Set.of(), true, topics,
                Map.of(new TopicPartition("dead", 0), 0L)));
        when(redrive.archiveUntouched(eq("dead"), anyList(), eq(AutoArchiver.USER), anyString())).thenAnswer(call -> {
            List<DlqMessage.Location> chosen = call.getArgument(1);
            var results = new HashMap<DlqMessage.Location, RedriveService.Result>();
            chosen.forEach(l -> results.put(l, new RedriveService.Result(OK, null)));
            return results;
        });
    }

    @Test void archivesOnlyUntouchedMessagesAtOrAboveTheLimitInPageSizedBatches() {
        var touched = message(5, 9);
        when(audit.find("dead", 0, 5)).thenReturn(AuditRecord.initial(touched).withArchive(false, "alice", Instant.EPOCH, null));
        when(browser.scanFrom(eq("dead"), eq(Map.of()), eq(100), any())).thenAnswer(scanning(List.of(
                message(1, 1), message(2, 4), message(3, 5), message(4, 7), touched, message(6, null), message(7, 6)), Map.of(0, 8L)));
        assertThat(archiver.sweep(DLQ)).isEqualTo(3);
        // Page size 2: offsets 3, 4 then 7. The note says why.
        verify(redrive).archiveUntouched("dead", List.of(at(3), at(4)), AutoArchiver.USER, "Auto-archived: attempt reached 5");
        verify(redrive).archiveUntouched("dead", List.of(at(7)), AutoArchiver.USER, "Auto-archived: attempt reached 5");
        verifyNoMoreInteractions(redrive);

        // The next pass continues after the last record instead of starting over.
        when(browser.scanFrom(eq("dead"), eq(Map.of(0, 8L)), eq(100), any())).thenAnswer(scanning(List.of(), Map.of(0, 8L)));
        assertThat(archiver.sweep(DLQ)).isZero();
        verify(browser).scanFrom(eq("dead"), eq(Map.of(0, 8L)), eq(100), any());
    }

    @Test void aFailedArchiveKeepsThePositionSoTheNextPassRetries() {
        when(browser.scanFrom(eq("dead"), eq(Map.of()), eq(100), any())).thenAnswer(scanning(List.of(message(3, 5)), Map.of(0, 4L)));
        when(redrive.archiveUntouched(eq("dead"), anyList(), eq(AutoArchiver.USER), anyString()))
                .thenReturn(Map.of(at(3), new RedriveService.Result(FAILED, "Write failed")))
                .thenReturn(Map.of(at(3), new RedriveService.Result(SKIPPED, RedriveService.UNKNOWN_REASON)))
                .thenReturn(Map.of(at(3), new RedriveService.Result(OK, null)));
        archiver.scheduled();   // logs and keeps the position
        archiver.scheduled();   // outcome unknown: also retried
        archiver.scheduled();
        verify(browser, times(3)).scanFrom(eq("dead"), eq(Map.of()), eq(100), any());
        verify(redrive, times(3)).archiveUntouched(eq("dead"), eq(List.of(at(3))), eq(AutoArchiver.USER), anyString());
        archiver.scheduled();
        verify(browser).scanFrom(eq("dead"), eq(Map.of(0, 4L)), eq(100), any());
    }

    @Test void waitsUntilTheAuditIsLoaded() {
        when(audit.loaded()).thenReturn(false);
        assertThat(archiver.sweep(DLQ)).isZero();
        verifyNoInteractions(browser, redrive);
    }

    @Test void theScanHoldsOnlyMessagesAtTheLimit() {
        when(browser.scanFrom(eq("dead"), eq(Map.of()), eq(100), any())).thenAnswer(scanning(List.of(), Map.of(0, 1L)));
        archiver.sweep(DLQ);
        var keep = org.mockito.ArgumentCaptor.<java.util.function.Function<DlqMessage, Object>>captor();
        verify(browser).scanFrom(eq("dead"), eq(Map.of()), eq(100), keep.capture());
        assertThat(keep.getValue().apply(message(1, 4))).isNull();
        assertThat(keep.getValue().apply(message(1, 5))).isEqualTo(at(1));
        assertThat(keep.getValue().apply(message(1, null))).isNull();
        // Already archived (any audit entry): not held either, so a restart cannot fill the heap.
        when(audit.find("dead", 0, 1)).thenReturn(AuditRecord.initial(message(1, 5)).withArchive(true, "x", Instant.EPOCH, null));
        assertThat(keep.getValue().apply(message(1, 5))).isNull();
    }

    @Test void waitsForAccessAndCanBeTurnedOff() {
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(null, null, Set.of(), false, topics, Map.of()));
        assertThat(archiver.sweep(DLQ)).isZero();
        topics.put("audit", new AccessService.Permission(false, true, true, false));
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(Instant.EPOCH, null, Set.of(), true, topics, Map.of()));
        assertThat(archiver.sweep(DLQ)).isZero();
        verifyNoInteractions(browser, redrive);

        var off = new DlqProperties.Dlq("dead", "err.", "retry.", List.of("bad"), DlqProperties.ValueFormat.TEXT, List.of(), 0);
        when(config.dlqs()).thenReturn(List.of(off));
        archiver.scheduled();
        verifyNoInteractions(browser, redrive);
        assertThat(DLQ.autoArchives()).isTrue();
        assertThat(off.autoArchives()).isFalse();
        assertThat(new DlqProperties.Dlq("d", "e.", "r.", List.of("x"), DlqProperties.ValueFormat.TEXT, List.of())
                .autoArchiveAttempts()).as("default").isEqualTo(5);
    }
}
