package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;

import static io.graxa.dlq.AccessService.Permission;
import static io.graxa.dlq.AccessService.Status.*;
import static io.graxa.dlq.DlqMessage.Location;
import static io.graxa.dlq.RedriveService.Kind;
import static io.graxa.dlq.RedriveService.Outcome.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

/** graxa-convert's DLQ records: copies, or headers only (dlqCopyRecord false: no key, no value). */
class GraxaDlqTest {
    /** A graxa DLQ configured without error-header-prefix: graxa's headers are still read by their names. */
    static final DlqProperties.Dlq GRAXA = new DlqProperties.Dlq("dead", null, List.of(),
            DlqProperties.ValueFormat.TEXT, List.of("input", "locked"));
    private static final DlqProperties.Dlq CONNECT = new DlqProperties.Dlq("dead", "__connect.errors.", List.of(),
            DlqProperties.ValueFormat.TEXT, List.of("input"), "__connect.errors.", false);
    private static final Permission FULL = new Permission(false, true, true, true);
    private final Instant now = Instant.parse("2026-12-16T12:00:00Z");
    private final Map<String, Permission> permissions = new HashMap<>(Map.of("input", FULL, "dead", FULL, "audit", FULL,
            "locked", new Permission(false, true, false, true)));
    private final AccessService.Snapshot check = new AccessService.Snapshot(now, null, Set.of(), true, permissions,
            Map.of(new TopicPartition("input", 0), 3L, new TopicPartition("locked", 0), 0L, new TopicPartition("dead", 0), 0L));

    /** A graxa DLQ record of headers only at dead-0-{@code offset} naming {@code source}-0-{@code sourceOffset}, with these extra headers. */
    static DlqMessage graxa(long offset, String source, long sourceOffset, String... headers) {
        return record(offset, source, sourceOffset, null, null, headers);
    }

    /** A graxa DLQ record that copies the input: its key and value. */
    static DlqMessage copy(long offset, String source, long sourceOffset, String... headers) {
        return record(offset, source, sourceOffset, "ck", "copy", headers);
    }

    private static DlqMessage record(long offset, String source, long sourceOffset, String key, String value, String... headers) {
        var h = new RecordHeaders().add("__dlq.errors.topic", source.getBytes(UTF_8))
                .add("__dlq.errors.partition", "0".getBytes(UTF_8))
                .add("__dlq.errors.offset", Long.toString(sourceOffset).getBytes(UTF_8))
                .add("__dlq.graxa.errors.reason", "FIELD_MISSING".getBytes(UTF_8));
        for (int i = 0; i < headers.length; i += 2) h.add(headers[i], headers[i + 1] == null ? null : headers[i + 1].getBytes(UTF_8));
        return new DlqMessage(GRAXA, new ConsumerRecord<>("dead", 0, offset, 10L, TimestampType.CREATE_TIME,
                0, 0, key == null ? null : key.getBytes(UTF_8), value == null ? null : value.getBytes(UTF_8), h, Optional.empty()));
    }

    static DlqMessage headersOnly(long offset, long sourceOffset, long originalTimestamp) {
        return graxa(offset, "input", sourceOffset, DlqMessage.ORIGINAL_TIMESTAMP, Long.toString(originalTimestamp));
    }

    @Test void noKeyAndNoValueMeansHeadersOnlyAndItsTimestampIsRequired() {
        assertThat(copy(1, "input", 3).requiresOriginal()).isFalse();
        assertThat(copy(1, "input", 3).invalidHeaders()).as("a copy needs no timestamp").isNull();
        var headerOnly = headersOnly(1, 3, 5);
        assertThat(headerOnly.requiresOriginal()).isTrue();
        assertThat(headerOnly.invalidHeaders()).isNull();
        assertThat(headerOnly.originalTimestamp()).isEqualTo(5L);
        assertThat(headerOnly.reason()).as("read without error-header-prefix").isEqualTo("FIELD_MISSING");
        for (var timestamps : List.of(new String[]{}, new String[]{"5", "5"}, new String[]{"soon"})) {
            var headers = new ArrayList<String>();
            for (String value : timestamps) headers.addAll(List.of(DlqMessage.ORIGINAL_TIMESTAMP, value));
            assertThat(graxa(1, "input", 3, headers.toArray(String[]::new)).invalidHeaders()).as(Arrays.toString(timestamps))
                    .contains("needs exactly one __dlq.graxa.errors.original.timestamp header");
        }
        assertThat(check.status(graxa(1, "input", 3), false)).isEqualTo(INVALID_HEADERS);
        assertThat(new Statuses("p", String::valueOf).status(graxa(1, "input", 3), check, null))
                .extracting(Statuses.Status::label, Statuses.Status::selectable).containsExactly("Invalid DLQ headers", false);
    }

    @Test void aCopyOfAnInputWithNoKeyAndNoValueLooksLikeHeadersOnly() {
        // With no marker (as a share group's DLQ), such a copy is read from its input like a record
        // of headers only: the same bytes, but it needs Read on the input and the input retained.
        var copyOfEmpty = graxa(1, "input", 3, DlqMessage.ORIGINAL_TIMESTAMP, "5");
        assertThat(copyOfEmpty.requiresOriginal()).isTrue();
        assertThat(check.status(copyOfEmpty, false)).isEqualTo(READY);
        assertThat(check.status(graxa(1, "locked", 3, DlqMessage.ORIGINAL_TIMESTAMP, "5"), false)).isEqualTo(NO_READ_ACCESS);
    }

    @Test void graxasFieldsAreReadByTheirNamesWhateverTheErrorPrefix() {
        var other = new DlqProperties.Dlq("dead", "err.", List.of(), DlqProperties.ValueFormat.TEXT, List.of("input"));
        var record = headersOnly(1, 3, 5).record();
        record.headers().add("err.reason", "OTHER".getBytes(UTF_8)).add("err.original.timestamp", "9".getBytes(UTF_8))
                .add("err.exception.stacktrace", "trace".getBytes(UTF_8));
        var message = new DlqMessage(other, record);
        assertThat(message.reason()).isEqualTo("FIELD_MISSING");
        assertThat(message.error("original.timestamp")).as("the one the original is checked against").isEqualTo("5");
        assertThat(message.error("exception.stacktrace")).isEqualTo("trace");
    }

    @Test void connectRecordsAreAlwaysCopies() {
        // A tombstone on a Connect DLQ is a copy: it never reads a source topic.
        var headers = new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8))
                .add(DlqMessage.ORIGINAL_TIMESTAMP, "x".getBytes(UTF_8));
        var message = new DlqMessage(CONNECT, new ConsumerRecord<>("dead", 0, 1, 10L, TimestampType.CREATE_TIME,
                0, 0, null, null, headers, Optional.empty()));
        assertThat(message.requiresOriginal()).isFalse();
        assertThat(message.invalidHeaders()).isNull();
        assertThat(check.status(message, false)).isEqualTo(READY);
        assertThat(RedriveService.copy(message, message.record(), now).headers()).extracting(Header::key)
                .as("not a graxa header on a Connect DLQ").containsExactly(DlqMessage.ORIGINAL_TIMESTAMP);
        assertThat(CONNECT.keyless()).isFalse();
        assertThat(GRAXA.keyless()).isTrue();
    }

    @Test void headerOnlyRecordsNeedAValidReferenceAndReadOnTheirSourceCopiesDoNot() {
        assertThat(check.status(headersOnly(1, 3, 5), false)).isEqualTo(READY);
        var noOffset = graxa(1, "input", 3, DlqMessage.ORIGINAL_TIMESTAMP, "5");
        noOffset.record().headers().add("__dlq.errors.offset", "4".getBytes(UTF_8));
        assertThat(check.status(noOffset, false)).as("two offsets: fail closed").isEqualTo(INVALID_SOURCE);
        assertThat(check.status(headersOnly(1, 1, 5), false)).isEqualTo(ORIGINAL_EXPIRED);
        var locked = graxa(1, "locked", 3, DlqMessage.ORIGINAL_TIMESTAMP, "5");
        assertThat(check.status(locked, false)).isEqualTo(NO_READ_ACCESS);
        assertThat(check.originalUnreadable(locked))
                .isEqualTo("No Read access to locked: a re-drive of this record reads its original there");
        assertThat(check.status(copy(1, "locked", 3), false))
                .as("a copy is re-driven as it is: Write is enough").isEqualTo(READY);
    }

    @Test void originalsMustCarryTheInputTimestampOfEachDlqRecord() {
        var input = new TopicPartition("input", 0);
        var consumer = new MockConsumer<byte[], byte[]>("earliest") {
            @Override public void assign(Collection<TopicPartition> partitions) {
                super.assign(partitions);
                if (partitions.contains(input)) addRecord(DlqBrowserTest.original(3));   // stamped 5
            }
        };
        consumer.updateBeginningOffsets(Map.of(input, 3L));
        consumer.updateEndOffsets(Map.of(input, 4L));
        var access = mock(AccessService.class);
        when(access.snapshot()).thenReturn(check);
        var config = DlqBrowserTest.config(2, 10);
        when(config.dlqs()).thenReturn(List.of(GRAXA));
        var reader = new DlqBrowser(config, new ConsumerPool(1, () -> consumer), mock(AuditService.class), access);
        var same = headersOnly(1, 3, 5);
        var recreated = headersOnly(2, 3, 6);   // the same location, an older topic of that name
        var copy = copy(4, "input", 3);
        var originals = reader.originals(List.of(same, recreated, copy));
        assertThat(originals).containsOnlyKeys(same.location(), recreated.location());
        assertThat(originals.get(same.location()).record().value()).isEqualTo("order 3".getBytes(UTF_8));
        assertThat(originals.get(recreated.location())).isEqualTo(new DlqBrowser.Original(null,
                "Not the original: input · 0 · 3 is stamped 1970-01-01T00:00:00.005Z, the DLQ record names "
                        + "1970-01-01T00:00:00.006Z (was the topic recreated?)"));
    }

    @Test void aMixedReDriveKeepsTheOrderSkipsOnlyWhatIsGoneAndStripsGraxaHeaders() {
        var config = DlqBrowserTest.config(6, 20);
        when(config.dlqs()).thenReturn(List.of(GRAXA));
        var access = mock(AccessService.class);
        when(access.refresh()).thenReturn(check);
        var browser = mock(DlqBrowser.class);
        var found = headersOnly(1, 3, 5);
        var copy = copy(2, "input", 9, DlqMessage.ORIGINAL_TIMESTAMP, "7", "trace", "t");
        var gone = headersOnly(3, 4, 5);
        var locations = List.of(found.location(), copy.location(), gone.location());
        when(browser.read(eq("dead"), anyCollection())).thenReturn(Map.of(found.location(), found,
                copy.location(), copy, gone.location(), gone));
        when(browser.originals(List.of(found, gone))).thenReturn(Map.of(
                found.location(), new DlqBrowser.Original(DlqBrowserTest.original(3), null),
                gone.location(), new DlqBrowser.Original(null, "No original at input · 0 · 4")));
        var producer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        var service = new RedriveService(config, mock(AuditService.class), access, browser, Clock.fixed(now, ZoneOffset.UTC),
                () -> producer);
        var results = service.redrive("dead", locations, false, "alice");
        assertThat(results.get(found.location()).outcome()).isEqualTo(OK);
        assertThat(results.get(copy.location()).outcome()).isEqualTo(OK);
        assertThat(results.get(gone.location())).isEqualTo(new RedriveService.Result(SKIPPED, "No original at input · 0 · 4",
                Kind.UNAVAILABLE));
        var sent = producer.history().stream().filter(r -> r.topic().equals("input")).toList();
        assertThat(sent).extracting(ProducerRecord::value).containsExactly("order 3".getBytes(UTF_8), "copy".getBytes(UTF_8));
        assertThat(sent.get(0).headers()).extracting(Header::key).containsExactly("trace");
        assertThat(sent.get(1).headers()).extracting(Header::key).as("no marker, no graxa metadata").containsExactly("trace");

        // A source that cannot be read fails the whole transaction, copies included.
        when(browser.originals(List.of(found, gone))).thenThrow(new org.apache.kafka.common.errors.TimeoutException("stalled"));
        producer.clear();
        assertThat(service.redrive("dead", locations, false, "alice").values())
                .allSatisfy(r -> assertThat(r.outcome()).isEqualTo(FAILED));
        assertThat(producer.history()).isEmpty();
    }

    @Test void invalidHeadersBlockReDriveButNotArchive() {
        var config = DlqBrowserTest.config(6, 20);
        when(config.dlqs()).thenReturn(List.of(GRAXA));
        var access = mock(AccessService.class);
        when(access.refresh()).thenReturn(check);
        var browser = mock(DlqBrowser.class);
        var invalid = graxa(1, "input", 3);   // no original.timestamp
        when(browser.read(eq("dead"), anyCollection())).thenReturn(Map.of(invalid.location(), invalid));
        var producer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        var service = new RedriveService(config, mock(AuditService.class), access, browser, Clock.fixed(now, ZoneOffset.UTC),
                () -> producer);
        var location = List.of(new Location(0, 1));
        assertThat(service.redrive("dead", location, false, "alice").get(location.getFirst()))
                .extracting(RedriveService.Result::outcome, RedriveService.Result::kind).containsExactly(SKIPPED, Kind.INELIGIBLE);
        verify(browser, never()).originals(anyCollection());
        assertThat(service.archive("dead", location, true, "alice", null).get(location.getFirst()).outcome()).isEqualTo(OK);
    }
}
