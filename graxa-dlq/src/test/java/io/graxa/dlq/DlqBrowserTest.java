package io.graxa.dlq;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;

import static io.graxa.dlq.DlqMessage.Location;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class DlqBrowserTest {
    @Test void statusFiltersOverlapAndRespectTheScanBudget() {
        var full = new AccessService.Permission(false, true, true, true);
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(TO, null, Set.of(), true,
                Map.of("input", full, "blocked", new AccessService.Permission(false, true, true, false)), Map.of()));
        when(audit.find("dead", 0, 3)).thenReturn(AuditRecord.initial(message(0, 3, 30, "input"))
                .withArchive(true, "alice", TO, null));
        when(audit.find("dead", 1, 1)).thenReturn(new AuditRecord("dead", 1, 1, "key", "other",
                "input", 0, 7, 1, "bob", TO).withArchive(true, "alice", TO, "done"));
        var reader = new DlqBrowser(config(10, 10), new ConsumerPool(1, this::consumer), audit, access);
        Map.of(DlqBrowser.StatusFilter.ALL, List.of(10L, 20L, 30L, 40L),
                DlqBrowser.StatusFilter.PENDING, List.of(10L),
                DlqBrowser.StatusFilter.BLOCKED, List.of(20L),
                DlqBrowser.StatusFilter.ARCHIVED, List.of(30L, 40L),
                DlqBrowser.StatusFilter.REDRIVEN, List.of(40L)).forEach((status, times) -> {
            var search = new DlqBrowser.Search(FROM, TO, null, null, null, status);
            assertThat(reader.page("dead", search, Map.of()).messages())
                    .extracting(m -> m.record().timestamp()).containsExactlyElementsOf(times);
        });
        var limited = new DlqBrowser(config(10, 2), new ConsumerPool(1, this::consumer), audit, access);
        var query = new DlqBrowser.Search(FROM, TO, null, null, null, DlqBrowser.StatusFilter.ARCHIVED);
        var page = limited.page("dead", query, Map.of());
        assertThat(page.messages()).isEmpty();
        assertThat(page.scanLimitAt()).isNotNull();
        assertThat(limited.page("dead", query, page.next()).messages()).hasSize(2);
    }

    /** An app's own DLQ (an other writer): its records name their source and reason under app.errors. */
    static final DlqProperties.Dlq DLQ = new DlqProperties.Dlq("dead", "app.errors.",
            List.of("bad", "other"), DlqProperties.ValueFormat.TEXT, List.of("input", "blocked"), "app.errors.", null);
    static final Instant FROM = Instant.ofEpochMilli(10);
    static final Instant TO = Instant.ofEpochMilli(40);
    private final DlqBrowser.Search all = new DlqBrowser.Search(FROM, TO, null, null, null);
    private final TopicPartition a = new TopicPartition(DLQ.topic(), 0);
    private final TopicPartition b = new TopicPartition(DLQ.topic(), 1);
    private final DlqProperties config = config(2, 10);
    private final AuditService audit = mock(AuditService.class);
    private final AccessService access = mock(AccessService.class);
    private final DlqBrowser browser = new DlqBrowser(config, new ConsumerPool(3, this::consumer), audit, access);

    static DlqProperties config(int size, int scan) {
        var config = mock(DlqProperties.class);
        var ui = mock(DlqProperties.Ui.class);
        when(ui.pageSize()).thenReturn(size);
        when(ui.scanLimit()).thenReturn(scan);
        when(ui.searchDebounceMs()).thenReturn(1000);
        when(ui.archiveNoteLimit()).thenReturn(500);
        when(config.ui()).thenReturn(ui);
        when(config.dlqs()).thenReturn(List.of(DLQ));
        when(config.audit()).thenReturn(new DlqProperties.Audit("audit", null, null));
        when(config.dlq(anyString())).thenCallRealMethod();
        when(config.identity()).thenReturn(new DlqProperties.Identity(List.of("X-Forwarded-User"), null, null));
        return config;
    }

    static DlqMessage message(int partition, long offset, long time, String source) {
        var headers = new RecordHeaders();
        if (source != null) headers.add("app.errors.topic", source.getBytes(UTF_8));
        headers.add("app.errors.reason", (partition == 0 ? "bad" : "other").getBytes(UTF_8));
        var key = ("key-" + offset).getBytes(UTF_8);
        var value = new byte[]{0, -1, 2};
        return new DlqMessage(DLQ, new ConsumerRecord<>(DLQ.topic(), partition, offset, time,
                TimestampType.CREATE_TIME, key.length, value.length, key, value, headers, Optional.empty()));
    }

    /** A share group DLQ: the broker writes only the source headers (and copies key and value if configured to). */
    static final DlqProperties.Dlq SHARE = new DlqProperties.Dlq("dead", List.of(),
            DlqProperties.ValueFormat.TEXT, List.of("input", "locked"));

    /** A header-only share group DLQ record at dead-0-{@code offset}, naming {@code source}-0-{@code sourceOffset}. */
    static DlqMessage share(long offset, String source, long sourceOffset) {
        var headers = new RecordHeaders().add("__dlq.errors.topic", source.getBytes(UTF_8))
                .add("__dlq.errors.partition", "0".getBytes(UTF_8))
                .add("__dlq.errors.offset", Long.toString(sourceOffset).getBytes(UTF_8));
        return new DlqMessage(SHARE, new ConsumerRecord<>("dead", 0, offset, 10L, TimestampType.CREATE_TIME,
                0, 0, null, null, headers, Optional.empty()));
    }

    static ConsumerRecord<byte[], byte[]> original(long offset) {
        var value = ("order " + offset).getBytes(UTF_8);
        return new ConsumerRecord<>("input", 0, offset, 5L, TimestampType.CREATE_TIME, 1, value.length,
                "k".getBytes(UTF_8), value, new RecordHeaders().add("trace", "t".getBytes(UTF_8)), Optional.empty());
    }

    @Test void originalsReadOnlyRetainedOffsetsOfAllowedSourcesAndNeverTheNextRecord() {
        var input = new TopicPartition("input", 0);
        var c = new MockConsumer<byte[], byte[]>("earliest") {
            @Override public void assign(Collection<TopicPartition> partitions) {
                super.assign(partitions);
                if (partitions.contains(input)) {
                    addRecord(original(3));
                    addRecord(original(5));
                }
            }
        };
        c.updateBeginningOffsets(Map.of(input, 3L));
        c.updateEndOffsets(Map.of(input, 6L));
        when(access.snapshot()).thenReturn(shareCheck());
        var reader = new DlqBrowser(config, new ConsumerPool(1, () -> c), audit, access);
        var found = share(0, "input", 3);
        var duplicate = share(1, "input", 3);    // the broker may write a DLQ record twice
        var gap = share(2, "input", 4);          // compacted or aborted: not the next record
        var expired = share(3, "input", 1);      // below the retained floor: not read
        var other = share(4, "other", 0);        // not an allowed target: not read
        var locked = share(5, "locked", 0);      // retained, but no Read access: not read
        var nowhere = share(6, "input", 3);      // no such partition: not read
        nowhere.record().headers().remove("__dlq.errors.partition").add("__dlq.errors.partition", "9".getBytes(UTF_8));
        var originals = reader.originals(List.of(found, duplicate, gap, expired, other, locked, nowhere), (t, f) -> fail("unreadable " + t, f));
        assertThat(originals.get(found.location()).record().offset()).isEqualTo(3);
        assertThat(originals.get(duplicate.location()).record()).isSameAs(originals.get(found.location()).record());
        // Every other record gets its reason, never a guess.
        assertThat(originals.get(gap.location())).isEqualTo(new DlqBrowser.Original(null, "No original at input · 0 · 4"));
        assertThat(originals.get(expired.location()).unavailable()).isEqualTo("The original is no longer in input (expired by retention)");
        assertThat(originals.get(other.location()).unavailable()).isEqualTo("Not in the allow-list: other");
        assertThat(originals.get(locked.location()).unavailable()).startsWith("No Read access to locked");
        assertThat(originals.get(nowhere.location()).unavailable()).isEqualTo("Invalid source reference: input has no partition 9");
        assertThat(originals).hasSize(7);
    }

    @Test void originalsOfAnUnreadableSourceGoToTheFailureHandler() {
        var c = new MockConsumer<byte[], byte[]>("earliest") {
            @Override public void assign(Collection<TopicPartition> partitions) {
                throw new org.apache.kafka.common.errors.TopicAuthorizationException(Set.of("input"));
            }
        };
        when(access.snapshot()).thenReturn(shareCheck());
        var reader = new DlqBrowser(config, new ConsumerPool(1, () -> c), audit, access);
        var found = share(0, "input", 3);
        var duplicate = share(1, "input", 3);
        var failed = new ArrayList<String>();
        assertThat(reader.originals(List.of(found, duplicate), (topic, failure) -> {
            failed.add(topic);
            return "cannot read " + topic;
        })).containsExactlyInAnyOrderEntriesOf(Map.of(found.location(), new DlqBrowser.Original(null, "cannot read input"),
                duplicate.location(), new DlqBrowser.Original(null, "cannot read input")));
        assertThat(failed).containsExactly("input");
    }

    @Test void anUnreadableSourceTopicLeavesTheOtherTopicsOriginals() {
        var other = new TopicPartition("other", 0);
        // A consumer that failed is closed and replaced: each one is new.
        java.util.function.Supplier<org.apache.kafka.clients.consumer.Consumer<byte[], byte[]>> consumers = () -> {
            var c = new MockConsumer<byte[], byte[]>("earliest") {
                @Override public void assign(Collection<TopicPartition> partitions) {
                    if (partitions.stream().anyMatch(p -> p.topic().equals("input")))
                        throw new org.apache.kafka.common.errors.TopicAuthorizationException(Set.of("input"));
                    super.assign(partitions);
                    addRecord(new ConsumerRecord<>("other", 0, 0, 5L, TimestampType.CREATE_TIME, 0, 1, null,
                            "o".getBytes(UTF_8), new RecordHeaders(), Optional.empty()));
                }
            };
            c.updateBeginningOffsets(Map.of(other, 0L));
            c.updateEndOffsets(Map.of(other, 1L));
            return c;
        };
        when(access.snapshot()).thenReturn(shareCheck());
        var reader = new DlqBrowser(config, new ConsumerPool(1, consumers), audit, access);
        var both = new DlqProperties.Dlq("dead", List.of(), DlqProperties.ValueFormat.TEXT, List.of("input", "other"));
        var a = new DlqMessage(both, share(0, "input", 3).record());
        var b = new DlqMessage(both, share(1, "other", 0).record());
        var originals = reader.originals(List.of(a, b), (topic, failure) -> "cannot read " + topic);
        assertThat(originals.get(a.location())).isEqualTo(new DlqBrowser.Original(null, "cannot read input"));
        assertThat(originals.get(b.location()).unavailable()).isNull();
        assertThat(originals.get(b.location()).record().value()).isEqualTo("o".getBytes(UTF_8));
    }

    /** Whether a search for {@code reason} over all time finds {@code message}. */
    static boolean matches(DlqMessage message, String reason) {
        return new DlqBrowser.Search(Instant.EPOCH, Instant.ofEpochMilli(Long.MAX_VALUE), reason, null, null).matches(message);
    }

    @Test void theReasonFilterMatchesEachWritersReasonExactly() {
        var graxa = message(0, 1, 20, "input");   // reason "bad"
        var queues = share(2, "input", 3);
        queues.record().headers().add("__dlq.errors.message", "Offset rejected by client.".getBytes(UTF_8));
        var connect = new DlqMessage(DLQ, new ConsumerRecord<>("dead", 0, 3, 20L, TimestampType.CREATE_TIME, 0, 0, null, null,
                new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8)), Optional.empty()));
        var byCode = new DlqBrowser.Search(FROM, TO, "bad", null, null);
        var byText = new DlqBrowser.Search(FROM, TO, "Offset rejected by client.", null, null);
        var any = new DlqBrowser.Search(FROM, TO, null, null, null);
        assertThat(List.of(graxa, queues, connect)).filteredOn(byCode::matches).containsExactly(graxa);
        assertThat(List.of(graxa, queues, connect)).filteredOn(byText::matches).containsExactly(queues);
        assertThat(List.of(graxa, queues, connect)).filteredOn(any::matches).hasSize(3);
    }

    /** input: readable from offset 3; locked: Write only; other: readable but not an allowed target. */
    private static AccessService.Snapshot shareCheck() {
        var full = new AccessService.Permission(false, true, true, true);
        return new AccessService.Snapshot(TO, null, Set.of(), true,
                Map.of("input", full, "other", full, "locked", new AccessService.Permission(false, true, false, true)),
                Map.of(new TopicPartition("input", 0), 3L, new TopicPartition("other", 0), 0L,
                        new TopicPartition("locked", 0), 0L));
    }

    @Test void unreadableOriginalsAreBlockedNotPending() {
        var check = shareCheck();
        var nowhere = share(3, "input", 3);
        nowhere.record().headers().remove("__dlq.errors.partition").add("__dlq.errors.partition", "9".getBytes(UTF_8));
        var noTopic = share(4, "input", 3);
        noTopic.record().headers().remove("__dlq.errors.topic");
        for (var message : List.of(share(1, "input", 1), share(2, "locked", 0), nowhere, noTopic)) {
            assertThat(DlqBrowser.StatusFilter.BLOCKED.matches(message, audit, check)).as(message.id()).isTrue();
            assertThat(DlqBrowser.StatusFilter.PENDING.matches(message, audit, check)).as(message.id()).isFalse();
        }
        assertThat(DlqBrowser.StatusFilter.PENDING.matches(share(5, "input", 3), audit, check)).isTrue();
        assertThat(check.status(nowhere, false)).isEqualTo(AccessService.Status.INVALID_SOURCE);
        assertThat(check.originalUnreadable(nowhere)).isEqualTo("Invalid source reference: input has no partition 9");
        assertThat(check.status(noTopic, false)).isEqualTo(AccessService.Status.INVALID_SOURCE);
    }

    @Test void sourceReferenceNeedsExactlyOneValidHeaderEach() {
        assertThat(share(0, "input", 3).sourceRef()).hasToString("input · 0 · 3");
        var duplicated = share(0, "input", 3);
        duplicated.record().headers().add("__dlq.errors.offset", "4".getBytes(UTF_8));
        assertThat(duplicated.sourceRef()).isNull();
        for (String bad : List.of("-1", "x", "")) {
            var invalid = share(0, "input", 3);
            invalid.record().headers().remove("__dlq.errors.partition").add("__dlq.errors.partition", bad.getBytes(UTF_8));
            assertThat(invalid.sourceRef()).as(bad).isNull();
        }
        var missing = share(0, "input", 3);
        missing.record().headers().remove("__dlq.errors.offset");
        assertThat(missing.sourceRef()).isNull();
    }

    private MockConsumer<byte[], byte[]> consumer() {
        var c = new MockConsumer<byte[], byte[]>("earliest") {
            @Override public void assign(Collection<TopicPartition> partitions) {
                super.assign(partitions);
                if (partitions.contains(a)) {
                    addRecord(message(0, 1, 10, "input").record());
                    addRecord(message(0, 3, 30, "input").record());
                    addRecord(message(0, 4, 50, "input").record());
                }
                if (partitions.contains(b)) {
                    addRecord(message(1, 0, 20, "blocked").record());
                    addRecord(message(1, 1, 40, "input").record());
                }
            }

            @Override public Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long> times) {
                assertThat(times).isEqualTo(Map.of(a, 10L, b, 10L));
                return Map.of(a, new OffsetAndTimestamp(1, 10), b, new OffsetAndTimestamp(0, 20));
            }
        };
        c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null),
                new PartitionInfo("dead", 1, null, null, null)));
        c.updateBeginningOffsets(Map.of(a, 1L, b, 0L));
        c.updateEndOffsets(Map.of(a, 5L, b, 2L));
        return c;
    }

    // timestamp-tolerance: partition 0 stamped 10, 44, 38, 40, 45, 46, 30, 50 (offsets 0-7). The range
    // ends at 40; with 5 the scan stops before offset 5, the first record stamped after 45.
    private static final long[] LATE = {10, 44, 38, 40, 45, 46, 30, 50};
    private int cutoffLookups;

    private final List<Long> stamped = new ArrayList<>();
    private long now;
    private Long lookupAt;   // set: the cutoff lookup answers this offset

    private DlqBrowser tolerant(Duration tolerance, long now, int scan, long... timestamps) {
        var dlq = new DlqProperties.Dlq(DLQ.topic(), null, DLQ.reasons(), DLQ.valueFormat(),
                DLQ.allowedTargets(), null, tolerance);
        var settings = config(10, scan);
        when(settings.dlqs()).thenReturn(List.of(dlq));
        stamped.clear();
        for (long t : timestamps) stamped.add(t);
        this.now = now;
        var clock = new Clock() {
            @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(java.time.ZoneId zone) { return this; }
            @Override public Instant instant() { return Instant.ofEpochMilli(DlqBrowserTest.this.now); }
        };
        return new DlqBrowser(settings, new ConsumerPool(1, this::timed), audit, access, clock);
    }

    /**
     * One partition stamped as {@link #stamped}, which a test may append to; offsetsForTimes as Kafka's:
     * the first offset stamped at or after the time, else none.
     */
    private MockConsumer<byte[], byte[]> timed() {
        var c = new MockConsumer<byte[], byte[]>("earliest") {
            @Override public void assign(Collection<TopicPartition> partitions) {
                super.assign(partitions);
                for (int i = 0; i < stamped.size(); i++) addRecord(message(0, i, stamped.get(i), "input").record());
                updateEndOffsets(Map.of(a, (long) stamped.size()));
            }

            @Override public Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long> times) {
                long time = times.get(a);
                if (time != FROM.toEpochMilli()) cutoffLookups++;
                var found = new HashMap<TopicPartition, OffsetAndTimestamp>();
                if (time != FROM.toEpochMilli() && lookupAt != null) found.put(a, new OffsetAndTimestamp(lookupAt, time));
                for (int i = 0; i < stamped.size() && !found.containsKey(a); i++)
                    if (stamped.get(i) >= time) found.put(a, new OffsetAndTimestamp(i, stamped.get(i)));
                if (!found.containsKey(a)) found.put(a, null);
                return found;
            }
        };
        c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null)));
        c.updateBeginningOffsets(Map.of(a, 0L));
        return c;
    }

    private static List<Long> times(DlqBrowser reader, DlqBrowser.Index index) {
        var times = new ArrayList<Long>();
        for (int p = 0; p < index.starts().size() && index.total() > 0; p++)
            reader.page("dead", ALL_TIME, index.bounds(p)).messages().forEach(m -> times.add(m.record().timestamp()));
        return times;
    }

    private static final DlqBrowser.Search ALL_TIME = new DlqBrowser.Search(FROM, TO, null, null, null);

    @Test void withoutAToleranceTheScanReadsToTheEnd() {
        var reader = tolerant(null, 1000, 100, LATE);
        var index = reader.index("dead", ALL_TIME, null);
        assertThat(index.total()).isEqualTo(4);   // 10, 38, 40 and the late 30
        assertThat(index.cutoff()).isNull();
        assertThat(index.cutAfter()).isNull();
        assertThat(cutoffLookups).isZero();
    }

    @Test void aToleranceStopsEachPartitionAtItsFirstRecordStampedAfterTheEndPlusTheTolerance() {
        var reader = tolerant(Duration.ofMillis(5), 1000, 100, LATE);
        var index = reader.index("dead", ALL_TIME, null);
        // 38 (late, within 5) and 40 (= to) count; 45 (= to + 5) is read but out of range; 30, after 46, is missed.
        assertThat(index.complete()).isTrue();
        assertThat(index.total()).isEqualTo(3);
        assertThat(index.cutoff()).isEqualTo(Map.of(0, 5L));
        assertThat(index.ends()).isEqualTo(Map.of(0, 5L));
        assertThat(index.cutAfter()).isEqualTo(Instant.ofEpochMilli(45));
        assertThat(times(reader, index)).containsExactly(10L, 38L, 40L);
        assertThat(reader.page("dead", ALL_TIME, Map.of()).messages()).extracting(m -> m.record().timestamp())
                .as("an uncounted page stops there too").containsExactly(10L, 38L, 40L);

        var zero = tolerant(Duration.ZERO, 1000, 100, LATE).index("dead", ALL_TIME, null);
        assertThat(zero.cutoff()).as("0 is a bound, not unset").isEqualTo(Map.of(0, 1L));
        assertThat(zero.total()).isEqualTo(1);
        assertThat(zero.cutAfter()).isEqualTo(TO);
    }

    @Test void theBoundIsReportedOnlyWhenItCutsAndIsSkippedWhileTheEndIsStillToCome() {
        var none = tolerant(Duration.ofMillis(5), 1000, 100, 10, 20, 40).index("dead", ALL_TIME, null);
        assertThat(none.cutoff()).as("clamped to the end").isEqualTo(Map.of(0, 3L));
        assertThat(none.cutAfter()).isNull();
        assertThat(none.total()).isEqualTo(3);

        cutoffLookups = 0;
        var future = tolerant(Duration.ofMillis(5), 44, 100, LATE).index("dead", ALL_TIME, null);
        assertThat(future.cutoff()).as("to + tolerance is still to come").isNull();
        assertThat(future.total()).isEqualTo(4);
        assertThat(cutoffLookups).isZero();

        var huge = tolerant(Duration.ofSeconds(Long.MAX_VALUE), 1000, 100, LATE).index("dead", ALL_TIME, null);
        assertThat(huge.cutoff()).as("past the longest timestamp: no bound").isNull();
        assertThat(huge.total()).isEqualTo(4);

        var early = new DlqBrowser.Search(Instant.ofEpochMilli(-100), Instant.ofEpochMilli(-50), null, null, null);
        var negative = tolerant(Duration.ofMillis(5), 1000, 100, LATE).index("dead", early, null);
        assertThat(negative.cutoff()).as("a lookup before 0 starts at 0").isEqualTo(Map.of(0, 0L));
        assertThat(negative.total()).isZero();
    }

    @Test void aWindowUpToNowIsNeverBoundedEvenWithZeroTolerance() {
        // The caller took "now" as To a moment before the browser read its clock.
        var upToNow = new DlqBrowser.Search(FROM, TO, null, null, null, DlqBrowser.StatusFilter.ALL, true);
        var index = tolerant(Duration.ZERO, TO.toEpochMilli() + 1, 100, LATE).index("dead", upToNow, null);
        assertThat(index.cutoff()).isNull();
        assertThat(index.total()).isEqualTo(4);
        assertThat(cutoffLookups).isZero();
    }

    @Test void aLookupPastTheCapturedEndIsClampedToIt() {
        lookupAt = 7L;   // records appended between the end offsets and the lookup
        var index = tolerant(Duration.ofMillis(5), 1000, 100, 10, 20, 40).index("dead", ALL_TIME, null);
        assertThat(index.cutoff()).isEqualTo(Map.of(0, 3L));
        assertThat(index.ends()).isEqualTo(Map.of(0, 3L));
        assertThat(index.cutAfter()).as("the bound did not cut").isNull();
        assertThat(index.total()).isEqualTo(3);
    }

    @Test void countMoreKeepsTheFirstCountsBoundWhenAnInRangeRecordIsAppended() {
        // No record stamped after 45 yet: the bound is the captured end, offset 3.
        var reader = tolerant(Duration.ofMillis(5), 1000, 2, 10, 20, 40);
        var index = reader.index("dead", ALL_TIME, null);
        assertThat(index.complete()).isFalse();
        assertThat(index.cutoff()).isEqualTo(Map.of(0, 3L));
        int lookups = cutoffLookups;
        // A record stamped inside the window is appended: a bound computed again would take it.
        stamped.add(39L);
        while (!index.complete()) {
            index = reader.index("dead", ALL_TIME, index);
            assertThat(index.ends()).allSatisfy((p, end) -> assertThat(end).isLessThanOrEqualTo(3L));
        }
        assertThat(cutoffLookups).as("a resumed count reuses the bound").isEqualTo(lookups);
        assertThat(index.cutoff()).isEqualTo(Map.of(0, 3L));
        assertThat(index.total()).isEqualTo(3);
        assertThat(times(reader, index)).containsExactly(10L, 20L, 40L);
    }

    @Test void aCountStartedBeforeTheEndPlusTheToleranceStaysUnboundedAfterIt() {
        var reader = tolerant(Duration.ofMillis(5), 44, 2, LATE);   // 40 + 5 is still to come
        var index = reader.index("dead", ALL_TIME, null);
        assertThat(index.complete()).isFalse();
        assertThat(index.cutoff()).isNull();
        now = 1000;   // the window is now in the past
        stamped.add(39L);
        while (!index.complete()) index = reader.index("dead", ALL_TIME, index);
        assertThat(cutoffLookups).isZero();
        assertThat(index.cutoff()).isNull();
        assertThat(index.cutAfter()).isNull();
        assertThat(index.total()).as("10, 38, 40, the late 30 and the appended 39").isEqualTo(5);
    }

    @Test void sourceChoicesIncludeFilteredOutRecordsInTheScan() {
        var search = new DlqBrowser.Search(FROM, TO, null, "other", null);
        var page = browser.page("dead", search, Map.of());
        assertThat(page.messages()).isEmpty();
        assertThat(page.sources()).containsExactlyInAnyOrder("input", "blocked");
    }

    @Test void mergesPartitionsWithoutLosingPolledRecords() {
        var page = browser.page("dead", all, Map.of());
        assertThat(page.messages()).extracting(m -> m.record().timestamp()).containsExactly(10L, 20L);
        assertThat(page.next()).isEqualTo(Map.of(0, 3L, 1, 1L));
        var next = browser.page("dead", all, page.next());
        assertThat(next.messages()).extracting(m -> m.record().timestamp()).containsExactly(30L, 40L);
        assertThat(next.next()).isEmpty();
        assertThat(next.scanLimitAt()).isNull();
    }

    @Test void indexCountsMatchesAndEachPageOpensAtItsStart() {
        var index = browser.index("dead", all, null);
        assertThat(index.total()).isEqualTo(4);
        assertThat(index.complete()).isTrue();
        assertThat(index.scannedUpTo()).isNull();
        assertThat(index.sources()).containsExactlyInAnyOrder("input", "blocked");
        assertThat(index.starts()).hasSize(2);
        assertThat(index.starts().get(1)).isEqualTo(Map.of(0, 3L, 1, 1L));
        assertThat(browser.page("dead", all, index.starts().get(0)).messages())
                .extracting(m -> m.record().timestamp()).containsExactly(10L, 20L);
        assertThat(browser.page("dead", all, index.starts().get(1)).messages())
                .extracting(m -> m.record().timestamp()).containsExactly(30L, 40L);

        var none = browser.index("dead", new DlqBrowser.Search(FROM, TO, "unmatched", null, null), null);
        assertThat(none.total()).isZero();
        assertThat(none.starts()).containsExactly(Map.of());
        assertThat(none.complete()).isTrue();
    }

    @Test void indexStopsAtTheScanLimitAndContinuesWithTheSamePages() {
        var limited = new DlqBrowser(config(2, 2), new ConsumerPool(2, this::consumer), audit, access);
        var partial = limited.index("dead", all, null);
        assertThat(partial.complete()).isFalse();
        assertThat(partial.total()).isEqualTo(2);
        assertThat(partial.scannedUpTo()).isEqualTo(Instant.ofEpochMilli(20));
        var rest = partial;
        while (!rest.complete()) rest = limited.index("dead", all, rest);
        assertThat(rest.total()).isEqualTo(4);
        assertThat(rest.starts()).isEqualTo(browser.index("dead", all, null).starts());

        // A sparse filter opens its first page at the match, not at the start of the range.
        var query = new DlqBrowser.Search(FROM, TO, "other", "input", "y-1");
        var sparse = limited.index("dead", query, null);
        while (!sparse.complete()) sparse = limited.index("dead", query, sparse);
        assertThat(sparse.total()).isEqualTo(1);
        assertThat(limited.page("dead", query, sparse.starts().get(0)).messages())
                .extracting(DlqMessage::location).containsExactly(new Location(1, 1));
    }

    /** One partition, one record per writer: Other 10, Queues for Kafka 20, Kafka Streams 25, Connect 30, Ambiguous 35, Unknown 40. */
    private MockConsumer<byte[], byte[]> writers() {
        var c = new MockConsumer<byte[], byte[]>("earliest") {
            @Override public void assign(Collection<TopicPartition> partitions) {
                super.assign(partitions);
                addRecord(message(0, 0, 10, "input").record());
                addRecord(written(1, 20, "__dlq.errors."));
                addRecord(written(2, 25, "__streams.errors."));
                addRecord(written(3, 30, "__connect.errors."));
                addRecord(written(4, 35, "__streams.errors.", "app.errors."));
                addRecord(written(5, 40));
            }

            @Override public Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long> times) {
                return Map.of(a, new OffsetAndTimestamp(0, 10));
            }
        };
        c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null)));
        c.updateBeginningOffsets(Map.of(a, 0L));
        c.updateEndOffsets(Map.of(a, 6L));
        return c;
    }

    /** A copy at dead-0-{@code offset} naming input-0-{@code offset} under each prefix. */
    private static ConsumerRecord<byte[], byte[]> written(long offset, long time, String... prefixes) {
        var headers = new RecordHeaders();
        for (var prefix : prefixes)
            headers.add(prefix + "topic", "input".getBytes(UTF_8)).add(prefix + "partition", "0".getBytes(UTF_8))
                    .add(prefix + "offset", Long.toString(offset).getBytes(UTF_8));
        var value = "v".getBytes(UTF_8);
        return new ConsumerRecord<>("dead", 0, offset, time, TimestampType.CREATE_TIME, 0, value.length, null, value,
                headers, Optional.empty());
    }

    private static DlqBrowser.Search byWriter(DlqMessage.Writer writer, String reason, DlqBrowser.StatusFilter status) {
        return new DlqBrowser.Search(FROM, TO, reason, null, null, status, false, writer);
    }

    @Test void theWriterFilterKeepsOnlyThatWritersRecordsInTheCountAndThePages() {
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(TO, null, Set.of(), true,
                Map.of("input", new AccessService.Permission(false, true, true, true)), Map.of()));
        var reader = new DlqBrowser(config(10, 10), new ConsumerPool(1, this::writers), audit, access);
        Map.of(DlqMessage.Writer.OTHER, 10L, DlqMessage.Writer.QUEUES, 20L, DlqMessage.Writer.STREAMS, 25L,
                DlqMessage.Writer.CONNECT, 30L, DlqMessage.Writer.AMBIGUOUS, 35L, DlqMessage.Writer.UNKNOWN, 40L)
                .forEach((writer, time) -> {
                    var query = byWriter(writer, null, DlqBrowser.StatusFilter.ALL);
                    var index = reader.index("dead", query, null);
                    assertThat(index.total()).as(writer.name()).isEqualTo(1);
                    assertThat(reader.page("dead", query, index.bounds(0)).messages())
                            .extracting(m -> m.record().timestamp()).containsExactly(time);
                });
        assertThat(reader.index("dead", byWriter(null, null, DlqBrowser.StatusFilter.ALL), null).total()).isEqualTo(6);
        // AND with Reason and Status: the Other record has reason "bad" and is Pending.
        assertThat(reader.index("dead", byWriter(DlqMessage.Writer.OTHER, "bad", DlqBrowser.StatusFilter.PENDING), null)
                .total()).isEqualTo(1);
        assertThat(reader.index("dead", byWriter(DlqMessage.Writer.OTHER, "other", DlqBrowser.StatusFilter.ALL), null)
                .total()).isZero();
        assertThat(reader.index("dead", byWriter(DlqMessage.Writer.OTHER, null, DlqBrowser.StatusFilter.BLOCKED), null)
                .total()).isZero();
        assertThat(reader.index("dead", byWriter(DlqMessage.Writer.AMBIGUOUS, null, DlqBrowser.StatusFilter.BLOCKED), null)
                .total()).isEqualTo(1);
    }

    @Test void otherWritersRecordsUseTheScanBudgetAndCountMoreFindsLaterMatches() {
        var reader = new DlqBrowser(config(10, 2), new ConsumerPool(1, this::writers), audit, access);
        var query = byWriter(DlqMessage.Writer.UNKNOWN, null, DlqBrowser.StatusFilter.ALL);
        var index = reader.index("dead", query, null);
        assertThat(index.complete()).isFalse();
        assertThat(index.total()).isZero();
        while (!index.complete()) index = reader.index("dead", query, index);
        assertThat(index.total()).isEqualTo(1);
        assertThat(reader.page("dead", query, index.bounds(0)).messages())
                .extracting(m -> m.record().offset()).containsExactly(5L);
    }

    /** One partition: matches (source input) at offsets 0 and 3, non-matching records at 1 and 2. */
    private MockConsumer<byte[], byte[]> sparse() {
        var c = new MockConsumer<byte[], byte[]>("earliest") {
            @Override public void assign(Collection<TopicPartition> partitions) {
                super.assign(partitions);
                addRecord(message(0, 0, 10, "input").record());
                addRecord(message(0, 1, 20, "blocked").record());
                addRecord(message(0, 2, 25, "blocked").record());
                addRecord(message(0, 3, 30, "input").record());
            }

            @Override public Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long> times) {
                return Map.of(a, new OffsetAndTimestamp(0, 10));
            }
        };
        c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null)));
        c.updateBeginningOffsets(Map.of(a, 0L));
        c.updateEndOffsets(Map.of(a, 4L));
        return c;
    }

    @Test void sparseMatchesOfOnePageStayReachableAcrossCountMore() {
        var reader = new DlqBrowser(config(2, 2), new ConsumerPool(1, this::sparse), audit, access);
        var query = new DlqBrowser.Search(FROM, TO, null, "input", null);
        var index = reader.index("dead", query, null);
        assertThat(index.complete()).isFalse();
        while (!index.complete()) index = reader.index("dead", query, index);
        assertThat(index.total()).isEqualTo(2);
        assertThat(index.starts()).hasSize(1);
        assertThat(reader.page("dead", query, index.bounds(0)).messages())
                .extracting(m -> m.record().offset()).containsExactly(0L, 3L);
    }

    @Test void aPageStopsWhereTheCountStopped() {
        var reader = new DlqBrowser(config(2, 3), new ConsumerPool(1, this::sparse), audit, access);
        var query = new DlqBrowser.Search(FROM, TO, null, "input", null);
        var index = reader.index("dead", query, null);
        assertThat(index.complete()).isFalse();
        assertThat(index.total()).isEqualTo(1);
        assertThat(index.bounds(0).end()).isEqualTo(Map.of(0, 3L));
        assertThat(reader.page("dead", query, index.bounds(0)).messages())
                .extracting(m -> m.record().offset()).containsExactly(0L);
        index = reader.index("dead", query, index);
        assertThat(index.complete()).isTrue();
        assertThat(index.bounds(0).end()).isEqualTo(Map.of(0, 4L));
        assertThat(reader.page("dead", query, index.bounds(0)).messages())
                .extracting(m -> m.record().offset()).containsExactly(0L, 3L);
    }

    private boolean appended;

    /**
     * Partition 0: one match at 10, then (once {@code appended}) a late record at 15 in the range.
     * Partition 1: matches at 20, 30 and 40.
     */
    private MockConsumer<byte[], byte[]> growing() {
        var c = new MockConsumer<byte[], byte[]>("earliest") {
            @Override public void assign(Collection<TopicPartition> partitions) {
                super.assign(partitions);
                addRecord(message(0, 0, 10, "input").record());
                if (appended) addRecord(message(0, 1, 15, "input").record());
                addRecord(message(1, 0, 20, "input").record());
                addRecord(message(1, 1, 30, "input").record());
                addRecord(message(1, 2, 40, "input").record());
                updateEndOffsets(Map.of(a, appended ? 2L : 1L, b, 3L));
            }

            @Override public Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long> times) {
                return Map.of(a, new OffsetAndTimestamp(0, 10), b, new OffsetAndTimestamp(0, 20));
            }
        };
        c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null),
                new PartitionInfo("dead", 1, null, null, null)));
        c.updateBeginningOffsets(Map.of(a, 0L, b, 0L));
        return c;
    }

    @Test void recordsAppendedToAFinishedPartitionStayOutOfCountedPages() {
        var reader = new DlqBrowser(config(2, 2), new ConsumerPool(1, this::growing), audit, access);
        var index = reader.index("dead", all, null);
        assertThat(index.complete()).isFalse();
        assertThat(index.resume()).isEqualTo(Map.of(1, 1L));
        appended = true;
        index = reader.index("dead", all, index);
        assertThat(index.complete()).isTrue();
        assertThat(index.total()).isEqualTo(4);
        assertThat(index.ends()).containsEntry(0, 1L);
        assertThat(reader.page("dead", all, index.bounds(0)).messages())
                .extracting(m -> m.record().timestamp()).containsExactly(10L, 20L);
        assertThat(reader.page("dead", all, index.bounds(1)).messages())
                .extracting(m -> m.record().timestamp()).containsExactly(30L, 40L);
    }

    @Test void cursorSurvivesAnAboveRangeTimestampAtTheScanLimit() {
        var c = new MockConsumer<byte[], byte[]>("earliest");
        c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null)));
        c.updateEndOffsets(Map.of(a, 3L));
        c.schedulePollTask(() -> {
            c.addRecord(message(0, 0, 20, "input").record());
            c.addRecord(message(0, 1, 50, "input").record());
            c.addRecord(message(0, 2, 30, "input").record());
        });
        var reader = new DlqBrowser(config(1, 2), new ConsumerPool(1, () -> c), audit, access);
        var page = reader.page("dead", all, Map.of(0, 0L));
        assertThat(page.next()).containsExactlyEntriesOf(Map.of(0, 2L));
        c.schedulePollTask(() -> c.addRecord(message(0, 2, 30, "input").record()));
        assertThat(reader.page("dead", all, page.next()).messages())
                .extracting(m -> m.record().offset()).containsExactly(2L);
    }

    @Test void filteredScanContinuesEvenAfterEmptyPage() {
        var limited = new DlqBrowser(config(2, 2), new ConsumerPool(2, this::consumer), audit, access);
        var query = new DlqBrowser.Search(FROM, TO, "other", "input", "y-1");
        var page = limited.page("dead", query, Map.of());
        assertThat(page.messages()).isEmpty();
        assertThat(page.scanLimitAt()).isEqualTo(Instant.ofEpochMilli(20));
        assertThat(limited.page("dead", query, page.next()).messages())
                .extracting(DlqMessage::location).containsExactly(new Location(1, 1));
    }

    @Test void filtersAndEndOfTopic() {
        for (var query : List.of(new DlqBrowser.Search(FROM, TO, "unmatched", null, null),
                new DlqBrowser.Search(FROM, TO, null, "unknown", null),
                new DlqBrowser.Search(FROM, TO, null, null, "none"))) {
            var page = browser.page("dead", query, Map.of());
            assertThat(page.messages()).isEmpty();
            assertThat(page.next()).isEmpty();
        }
        assertThat(browser.page("dead", all, Map.of(0, 5L, 1, 2L)).messages()).isEmpty();
    }

    @Test void waitsForSlowPartitionBeforeMerging() {
        var c = new MockConsumer<byte[], byte[]>("earliest");
        c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null),
                new PartitionInfo("dead", 1, null, null, null)));
        c.updateEndOffsets(Map.of(a, 2L, b, 1L));
        c.schedulePollTask(() -> c.addRecord(message(0, 1, 30, "input").record()));
        c.scheduleNopPollTask();
        c.schedulePollTask(() -> c.addRecord(message(1, 0, 20, "input").record()));
        var page = new DlqBrowser(config, new ConsumerPool(1, () -> c), audit, access).page("dead", all, Map.of(0, 1L, 1, 0L));
        assertThat(page.messages()).extracting(m -> m.record().timestamp()).containsExactly(20L, 30L);
        assertThat(page.next()).isEmpty();
    }

    @Test void exactReadSeeksAcrossGapsInsteadOfScanningFromTheBeginning() {
        var client = new MockConsumer<byte[], byte[]>("earliest");
        client.updateBeginningOffsets(Map.of(a, 0L));
        client.updateEndOffsets(Map.of(a, 101L));
        for (long offset : List.of(10L, 100L)) {
            client.schedulePollTask(() -> {
                assertThat(client.position(a)).isEqualTo(offset);
                client.addRecord(message(0, offset, 20, "input").record());
            });
        }
        var reader = new DlqBrowser(config, new ConsumerPool(1, () -> client), audit, access);
        var locations = List.of(new Location(0, 10), new Location(0, 100));
        assertThat(reader.read("dead", locations)).containsOnlyKeys(locations);
    }

    @Test void emptyPollDoesNotReseekExactRead() {
        var c = new MockConsumer<byte[], byte[]>("earliest") {
            int seeks;
            @Override public void seek(TopicPartition p, long offset) {
                seeks++;
                super.seek(p, offset);
            }
        };
        c.updateBeginningOffsets(Map.of(a, 0L));
        c.updateEndOffsets(Map.of(a, 2L));
        c.scheduleNopPollTask();
        c.schedulePollTask(() -> c.addRecord(message(0, 1, 10, "input").record()));
        assertThat(new DlqBrowser(config, new ConsumerPool(1, () -> c), audit, access).read("dead", new Location(0, 1))).isPresent();
        assertThat(c.seeks).isOne();
    }

    @Test void reusesOneConsumerAcrossSearchAndExactRead() {
        var client = consumer();
        var pool = new ConsumerPool(1, () -> client);
        var shared = new DlqBrowser(config, pool, audit, access);
        shared.page("dead", all, Map.of());
        assertThat(client.assignment()).isEmpty();
        assertThat(shared.read("dead", new Location(0, 1))).isPresent();
        assertThat(client.closed()).isFalse();
        pool.close();
        assertThat(client.closed()).isTrue();
    }

    @Test void poolCreatesAtStartupAndReplacesBrokenConsumer() {
        var clients = new ArrayList<MockConsumer<byte[], byte[]>>();
        var pool = new ConsumerPool(2, () -> {
            var client = consumer();
            clients.add(client);
            return client;
        });
        assertThat(clients).hasSize(2);
        assertThatThrownBy(() -> pool.use(first -> {
            pool.use(second -> {
                assertThat(first).isNotSameAs(second);
                return null;
            });
            throw new IllegalStateException("read failed");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(clients.getFirst().closed()).isTrue();
        pool.use(first -> pool.use(second -> null));
        assertThat(clients).hasSize(3);
        pool.close();
        assertThat(clients).allMatch(MockConsumer::closed);
        assertThatThrownBy(() -> pool.use(c -> null)).isInstanceOf(IllegalStateException.class);
    }

    @Test void exactReadNeverSubstitutesTheNextRecord() {
        assertThat(browser.read("dead", new Location(0, 0))).isEmpty();
        assertThat(browser.read("dead", new Location(0, 2))).isEmpty();
        assertThat(browser.read("dead", new Location(0, 5))).isEmpty();
        assertThat(browser.read("dead", List.of(new Location(0, 1), new Location(1, 1), new Location(0, 3))))
                .containsOnlyKeys(new Location(0, 1), new Location(1, 1), new Location(0, 3));
        assertThatThrownBy(() -> browser.read("input", new Location(0, 1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test void blockedIncludesMissingSourceAndPendingDoesNot() {
        var unknown = message(0, 1, 10, null);
        var ready = new AccessService.Snapshot(TO, null, Set.of(), true, Map.of(), Map.of());
        assertThat(DlqBrowser.StatusFilter.BLOCKED.toString()).isEqualTo("Blocked");
        assertThat(DlqBrowser.StatusFilter.BLOCKED.matches(unknown, audit, ready)).isTrue();
        assertThat(DlqBrowser.StatusFilter.PENDING.matches(unknown, audit, ready)).isFalse();
    }

    @Test void seeksToEndWhenTimeLookupMissesAndExcludesNewlyAppendedRecord() {
        var seeks = new HashMap<TopicPartition, Long>();
        var c = new MockConsumer<byte[], byte[]>("earliest") {
            @Override public Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long> times) {
                assertThat(times).isEqualTo(Map.of(a, 10L, b, 10L));
                var offsets = new HashMap<TopicPartition, OffsetAndTimestamp>();
                offsets.put(a, new OffsetAndTimestamp(4, 10));
                offsets.put(b, null);
                return offsets;
            }
            @Override public void seek(TopicPartition p, long offset) {
                seeks.put(p, offset);
                super.seek(p, offset);
            }
        };
        c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null),
                new PartitionInfo("dead", 1, null, null, null)));
        c.updateEndOffsets(Map.of(a, 8L, b, 6L));
        c.schedulePollTask(() -> {
            assertThat(c.paused()).containsExactly(b);
            long[] timestamps = {10, 9, 41, 40, 30};
            for (int i = 0; i < timestamps.length; i++)
                c.addRecord(message(0, 4 + i, timestamps[i], "input").record());
        });
        var reader = new DlqBrowser(config(10, 10), new ConsumerPool(1, () -> c), audit, access);
        var page = reader.page("dead", all, Map.of());
        assertThat(seeks).isEqualTo(Map.of(a, 4L, b, 6L));
        assertThat(page.messages()).extracting(m -> m.record().offset()).containsExactly(4L, 7L);
        assertThat(page.next()).isEmpty();
    }

    @Test void cursorAtOutOfRangeRecordStillReachesLaterOffsets() {
        var c = new MockConsumer<byte[], byte[]>("earliest");
        c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null)));
        c.updateEndOffsets(Map.of(a, 3L));
        var reader = new DlqBrowser(config(1, 1), new ConsumerPool(1, () -> c), audit, access);
        for (int start = 0; start < 3; start++) {
            int first = start;
            c.schedulePollTask(() -> {
                for (int i = first; i < 3; i++) c.addRecord(message(0, i, i == 1 ? 41 : 20, "input").record());
            });
            var page = reader.page("dead", all, Map.of(0, (long) start));
            assertThat(page.next()).isEqualTo(start == 2 ? Map.of() : Map.of(0, start + 1L));
            if (start == 1) assertThat(page.messages()).isEmpty();
            else assertThat(page.messages()).extracting(m -> m.record().offset()).containsExactly((long) start);
        }
    }

    @Test void poolClosesPartiallyConstructedAndOutstandingConsumers() {
        var first = consumer();
        var clients = new ArrayDeque<>(List.of(first));
        assertThatThrownBy(() -> new ConsumerPool(2, clients::remove)).isInstanceOf(NoSuchElementException.class);
        assertThat(first.closed()).isTrue();
        var borrowed = consumer();
        var pool = new ConsumerPool(1, () -> borrowed);
        pool.use(client -> {
            pool.close();
            assertThat(borrowed.closed()).isFalse();
            return null;
        });
        assertThat(borrowed.closed()).isTrue();
        assertThatThrownBy(() -> pool.use(client -> null)).isInstanceOf(IllegalStateException.class);
    }
}
