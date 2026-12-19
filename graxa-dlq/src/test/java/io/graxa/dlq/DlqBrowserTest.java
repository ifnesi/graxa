package io.graxa.dlq;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.time.Instant;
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
        var reader = new DlqBrowser(config(10, 10, 5), new ConsumerPool(1, this::consumer), audit, access);
        Map.of(DlqBrowser.StatusFilter.ALL, List.of(10L, 20L, 30L, 40L),
                DlqBrowser.StatusFilter.PENDING, List.of(10L),
                DlqBrowser.StatusFilter.BLOCKED, List.of(20L),
                DlqBrowser.StatusFilter.ARCHIVED, List.of(30L, 40L),
                DlqBrowser.StatusFilter.REDRIVEN, List.of(40L)).forEach((status, times) -> {
            var search = new DlqBrowser.Search(FROM, TO, null, null, null, status);
            assertThat(reader.page("dead", search, Map.of()).messages())
                    .extracting(m -> m.record().timestamp()).containsExactlyElementsOf(times);
        });
        var limited = new DlqBrowser(config(10, 2, 5), new ConsumerPool(1, this::consumer), audit, access);
        var query = new DlqBrowser.Search(FROM, TO, null, null, null, DlqBrowser.StatusFilter.ARCHIVED);
        var page = limited.page("dead", query, Map.of());
        assertThat(page.messages()).isEmpty();
        assertThat(page.scanLimitAt()).isNotNull();
        assertThat(limited.page("dead", query, page.next()).messages()).hasSize(2);
    }

    static final DlqProperties.Dlq DLQ = new DlqProperties.Dlq("dead", "err.", "retry.",
            List.of("bad", "other"), DlqProperties.ValueFormat.TEXT, List.of("input", "blocked"));
    static final Instant FROM = Instant.ofEpochMilli(10);
    static final Instant TO = Instant.ofEpochMilli(40);
    private final DlqBrowser.Search all = new DlqBrowser.Search(FROM, TO, null, null, null);
    private final TopicPartition a = new TopicPartition(DLQ.topic(), 0);
    private final TopicPartition b = new TopicPartition(DLQ.topic(), 1);
    private final DlqProperties config = config(2, 10, 2);
    private final AuditService audit = mock(AuditService.class);
    private final AccessService access = mock(AccessService.class);
    private final DlqBrowser browser = new DlqBrowser(config, new ConsumerPool(3, this::consumer), audit, access);

    static DlqProperties config(int size, int scan, int max) {
        var config = mock(DlqProperties.class);
        var ui = mock(DlqProperties.Ui.class);
        when(ui.pageSize()).thenReturn(size);
        when(ui.scanLimit()).thenReturn(scan);
        when(ui.maxRedrive()).thenReturn(max);
        when(ui.searchDebounceMs()).thenReturn(1000);
        when(ui.archiveNoteLimit()).thenReturn(500);
        when(config.ui()).thenReturn(ui);
        when(config.dlqs()).thenReturn(List.of(DLQ));
        when(config.audit()).thenReturn(new DlqProperties.Audit("audit", null, null));
        when(config.identity()).thenReturn(new DlqProperties.Identity(List.of("X-Forwarded-User"), null, null));
        return config;
    }

    static DlqMessage message(int partition, long offset, long time, String source) {
        var headers = new RecordHeaders();
        if (source != null) headers.add("__dlq.errors.topic", source.getBytes(UTF_8));
        headers.add("err.reason", (partition == 0 ? "bad" : "other").getBytes(UTF_8));
        var key = ("key-" + offset).getBytes(UTF_8);
        var value = new byte[]{0, -1, 2};
        return new DlqMessage(DLQ, new ConsumerRecord<>(DLQ.topic(), partition, offset, time,
                TimestampType.CREATE_TIME, key.length, value.length, key, value, headers, Optional.empty()));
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

    @Test void scanFromReadsForwardInBatchesAndResumes() {
        var all = browser.scanFrom("dead", Map.of(), 100);
        assertThat(all.messages()).extracting(m -> m.record().partition() + ":" + m.record().offset())
                .containsExactlyInAnyOrder("0:1", "0:3", "0:4", "1:0", "1:1");
        assertThat(all.next()).isEqualTo(Map.of(0, 5L, 1, 2L));
        assertThat(all.complete()).isTrue();

        var first = browser.scanFrom("dead", Map.of(), 2);
        assertThat(first.messages()).hasSize(2);
        assertThat(first.complete()).isFalse();
        var rest = browser.scanFrom("dead", first.next(), 100);
        assertThat(rest.complete()).isTrue();
        assertThat(java.util.stream.Stream.concat(first.messages().stream(), rest.messages().stream())
                .map(m -> m.record().partition() + ":" + m.record().offset()))
                .containsExactlyInAnyOrder("0:1", "0:3", "0:4", "1:0", "1:1");

        var nothingNew = browser.scanFrom("dead", Map.of(0, 5L, 1, 2L), 100);
        assertThat(nothingNew.messages()).isEmpty();
        assertThat(nothingNew.complete()).isTrue();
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
        var limited = new DlqBrowser(config(2, 2, 2), new ConsumerPool(2, this::consumer), audit, access);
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
        var reader = new DlqBrowser(config(2, 2, 2), new ConsumerPool(1, this::sparse), audit, access);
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
        var reader = new DlqBrowser(config(2, 3, 2), new ConsumerPool(1, this::sparse), audit, access);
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
        var reader = new DlqBrowser(config(2, 2, 2), new ConsumerPool(1, this::growing), audit, access);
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
        var reader = new DlqBrowser(config(1, 2, 1), new ConsumerPool(1, () -> c), audit, access);
        var page = reader.page("dead", all, Map.of(0, 0L));
        assertThat(page.next()).containsExactlyEntriesOf(Map.of(0, 2L));
        c.schedulePollTask(() -> c.addRecord(message(0, 2, 30, "input").record()));
        assertThat(reader.page("dead", all, page.next()).messages())
                .extracting(m -> m.record().offset()).containsExactly(2L);
    }

    @Test void filteredScanContinuesEvenAfterEmptyPage() {
        var limited = new DlqBrowser(config(2, 2, 2), new ConsumerPool(2, this::consumer), audit, access);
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
        var reader = new DlqBrowser(config(10, 10, 5), new ConsumerPool(1, () -> c), audit, access);
        var page = reader.page("dead", all, Map.of());
        assertThat(seeks).isEqualTo(Map.of(a, 4L, b, 6L));
        assertThat(page.messages()).extracting(m -> m.record().offset()).containsExactly(4L, 7L);
        assertThat(page.next()).isEmpty();
    }

    @Test void cursorAtOutOfRangeRecordStillReachesLaterOffsets() {
        var c = new MockConsumer<byte[], byte[]>("earliest");
        c.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null)));
        c.updateEndOffsets(Map.of(a, 3L));
        var reader = new DlqBrowser(config(1, 1, 1), new ConsumerPool(1, () -> c), audit, access);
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
