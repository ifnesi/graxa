package io.graxa.dlq;

import io.graxa.dlq.DlqMessage.Writer;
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
    /** A DLQ entry with no prefixes: graxa's, the broker's and Connect's records are told apart by their headers. */
    static final DlqProperties.Dlq GRAXA = new DlqProperties.Dlq("dead", List.of(),
            DlqProperties.ValueFormat.TEXT, List.of("input", "locked"));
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
        var h = new RecordHeaders().add("__graxa.errors.topic", source.getBytes(UTF_8))
                .add("__graxa.errors.partition", "0".getBytes(UTF_8))
                .add("__graxa.errors.offset", Long.toString(sourceOffset).getBytes(UTF_8))
                .add("__graxa.errors.reason", "FIELD_MISSING".getBytes(UTF_8));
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
                    .contains("needs exactly one __graxa.errors.original.timestamp header");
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

    @Test void eachWriterIsReadByItsOwnPrefix() {
        var graxa = headersOnly(1, 3, 5);
        assertThat(graxa.writer()).isEqualTo(Writer.GRAXA);
        assertThat(graxa.reason()).isEqualTo("FIELD_MISSING");
        graxa.record().headers().add("__graxa.errors.message", "boom".getBytes(UTF_8))
                .add("__graxa.errors.target.topic", "out".getBytes(UTF_8));
        assertThat(graxa.errorMessage()).isEqualTo("boom");
        assertThat(graxa.destination()).isEqualTo("out");
        assertThat(graxa.originalTimeText()).isEqualTo("5");

        var queues = DlqBrowserTest.share(2, "input", 3);
        queues.record().headers().add("__dlq.errors.message", "Offset rejected by client.".getBytes(UTF_8));
        assertThat(queues.writer()).isEqualTo(Writer.QUEUES);
        assertThat(queues.reason()).isEqualTo("Offset rejected by client.");
        assertThat(queues.errorMessage()).isEqualTo("Offset rejected by client.");
        assertThat(queues.requiresOriginal()).as("always: the broker drops the producer's headers").isTrue();
        assertThat(queues.originalTimeText()).isNull();

        var connect = connect(new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8))
                .add("__connect.errors.exception.message", "bad".getBytes(UTF_8))
                .add("__connect.errors.exception.stacktrace", "trace".getBytes(UTF_8)));
        assertThat(connect.writer()).isEqualTo(Writer.CONNECT);
        assertThat(connect.reason()).as("no reason until graxa-smt's are read").isNull();
        assertThat(connect.errorMessage()).isEqualTo("bad");
        assertThat(connect.stackTrace()).isEqualTo("trace");

        // Kafka Streams' own DLQ (KIP-1034): a copy, with its exception's message and stack trace.
        var streams = connect(new RecordHeaders().add("__streams.errors.topic", "input".getBytes(UTF_8))
                .add("__streams.errors.partition", "0".getBytes(UTF_8)).add("__streams.errors.offset", "3".getBytes(UTF_8))
                .add("__streams.errors.exception", "org.example.BadRecord".getBytes(UTF_8))
                .add("__streams.errors.message", "bad record".getBytes(UTF_8))
                .add("__streams.errors.stacktrace", "at Processor.process".getBytes(UTF_8)).add("p", "1".getBytes(UTF_8)));
        assertThat(streams.writer()).isEqualTo(Writer.STREAMS);
        assertThat(streams.writer()).hasToString("Kafka Streams");
        assertThat(streams.sourceRef()).hasToString("input · 0 · 3");
        assertThat(streams.reason()).isNull();
        assertThat(streams.errorMessage()).isEqualTo("bad record");
        assertThat(streams.stackTrace()).isEqualTo("at Processor.process");
        assertThat(streams.requiresOriginal()).isFalse();
        assertThat(check.status(streams, false)).isEqualTo(READY);
        assertThat(RedriveService.copy(streams, streams.record(), now).headers()).extracting(Header::key).containsExactly("p");
    }

    @Test void anOtherWriterIsReadByTheEntrysPrefixes() {
        var app = new DlqProperties.Dlq("dead", "app.errors.", List.of(), DlqProperties.ValueFormat.TEXT,
                List.of("input"), "app.errors.", null);
        var headers = new RecordHeaders().add("app.errors.topic", "input".getBytes(UTF_8))
                .add("app.errors.partition", "0".getBytes(UTF_8)).add("app.errors.offset", "3".getBytes(UTF_8))
                .add("app.errors.message", "msg".getBytes(UTF_8))
                .add("app.errors.stacktrace", "trace".getBytes(UTF_8)).add("p", "1".getBytes(UTF_8));
        var message = new DlqMessage(app, new ConsumerRecord<>("dead", 0, 1, 10L, TimestampType.CREATE_TIME,
                0, 0, null, null, headers, Optional.empty()));
        assertThat(message.writer()).isEqualTo(Writer.OTHER);
        assertThat(message.sourceRef()).hasToString("input · 0 · 3");
        assertThat(message.errorMessage()).isEqualTo("msg");
        assertThat(message.stackTrace()).isEqualTo("trace");
        assertThat(message.reason()).isNull();
        message.record().headers().add("app.errors.reason", "R".getBytes(UTF_8))
                .add("app.errors.exception.message", "exception".getBytes(UTF_8));
        assertThat(message.reason()).isEqualTo("R");
        assertThat(message.errorMessage()).as("exception.message first").isEqualTo("exception");
        assertThat(message.requiresOriginal()).isFalse();
        assertThat(check.status(message, false)).isEqualTo(READY);
        assertThat(RedriveService.copy(message, message.record(), now).headers()).extracting(Header::key).containsExactly("p");
        assertThat(new DlqMessage(GRAXA, message.record()).writer()).as("the prefix is the entry's").isEqualTo(Writer.UNKNOWN);
    }

    /** A Connect record as Connect writes it for a failed transform (the frames as in a real connect.dlq). */
    private static DlqMessage smt(String stage, String exception, String message, String trace) {
        var headers = new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8));
        if (stage != null) headers.add("__connect.errors.stage", stage.getBytes(UTF_8))
                .add("__connect.errors.class.name", "org.apache.kafka.connect.runtime.TransformationStage".getBytes(UTF_8));
        if (exception != null) headers.add("__connect.errors.exception.class.name", exception.getBytes(UTF_8));
        if (message != null) headers.add("__connect.errors.exception.message", message.getBytes(UTF_8));
        if (trace != null) headers.add("__connect.errors.exception.stacktrace", trace.getBytes(UTF_8));
        return connect(headers);
    }

    private static final String DATA = "org.apache.kafka.connect.errors.DataException";
    private static final String STAGE = "\tat org.apache.kafka.connect.runtime.TransformationStage.apply(TransformationStage.java:57)\n";

    private static String trace(String message, String firstFrame) {
        return DATA + ": " + message + "\n" + firstFrame + STAGE
                + "Caused by: io.graxa.convert.ConversionException: x\n\tat io.graxa.convert.Converter.convert(Converter.java:1)\n";
    }

    @Test void graxaSmtsCodeIsAConnectRecordsReason() {
        String smt = "\tat io.graxa.convert.ConvertXml.apply(ConvertXml.java:139)\n";
        String missing = "FIELD_MISSING: ShipmentEvent.eventType: missing (element/attribute 'eventType')";
        var record = smt("TRANSFORMATION", DATA, missing, trace(missing, smt));
        assertThat(record.reason()).isEqualTo("FIELD_MISSING");
        assertThat(DlqBrowserTest.matches(record, "FIELD_MISSING")).isTrue();
        // The XML parser's own "at [row,col]" lines (a space, not a tab) are no frames.
        String malformed = "XML_MALFORMED: XML parsing failed: Unexpected EOF\n at [row,col {unknown-source}]: [1,335]";
        assertThat(smt("TRANSFORMATION", DATA, malformed, trace(malformed, smt)).reason()).isEqualTo("XML_MALFORMED");
        assertThat(smt("TRANSFORMATION", DATA, missing,
                trace(missing, "\tat plugin-loader//io.graxa.convert.ConvertXml.apply(ConvertXml.java:139)\n")).reason())
                .as("a class loader's name before the class").isEqualTo("FIELD_MISSING");

        // graxa-smt README, "Errors": spelled out, so a code dropped from the app's list fails here.
        var codes = List.of("XML_MALFORMED", "RECORD_PATH_NOT_FOUND", "FIELD_MISSING", "VALUE_INVALID",
                "SHAPE_INVALID", "UNKNOWN_FIELDS", "OUTPUT_TOO_LARGE");
        assertThat(DlqMessage.SMT_REASONS).containsExactlyInAnyOrderElementsOf(codes);
        for (String code : codes) {
            String text = code + ": x";
            assertThat(smt("TRANSFORMATION", DATA, text, trace(text, smt)).reason()).as(code).isEqualTo(code);
        }
        // The message is the heading, whatever it holds: "Caused by: " in an invalid value...
        String value = "VALUE_INVALID: x: not a boolean (true/false/1/0): \"Caused by: x\"";
        assertThat(smt("TRANSFORMATION", DATA, value, trace(value, smt)).reason()).isEqualTo("VALUE_INVALID");

        String other = "\tat org.apache.kafka.connect.transforms.Cast.apply(Cast.java:1)\n";
        // ...or a line that looks like graxa-smt's frame, before another transform's real one.
        String framed = "VALUE_INVALID: x\n\tat io.graxa.convert.ConvertXml.apply(ConvertXml.java:139)";
        assertThat(smt("TRANSFORMATION", DATA, framed, trace(framed, other)).reason()).isNull();
        for (var none : List.of(
                smt("TRANSFORMATION", DATA, missing, trace(missing, other)),                  // another transform
                smt("TRANSFORMATION", DATA, missing, trace(missing, other + smt)),            // graxa-smt deeper down
                smt("TRANSFORMATION", DATA, missing, trace(missing, "\tat example.\u0394.apply(X.java:1)\n" + smt)),
                smt("TRANSFORMATION", DATA, missing, DATA + ": " + missing + "\n\tSuppressed: x\n\t" + smt),
                smt("TRANSFORMATION", DATA, missing, DATA + ": " + missing + "\nCaused by: x\n" + smt),   // a cause's frame
                smt("TRANSFORMATION", DATA, missing, null),                                   // no stack trace
                smt("VALUE_CONVERTER", DATA, missing, trace(missing, smt)),                   // not a transform
                smt(null, DATA, missing, trace(missing, smt)),                                // no stage
                smt("TRANSFORMATION", "java.lang.IllegalStateException", missing, trace(missing, smt)),
                smt("TRANSFORMATION", DATA, "SELECTOR_MISSING: x", trace("SELECTOR_MISSING: x", smt)),   // not graxa-smt's
                smt("TRANSFORMATION", DATA, "FIELD_MISSING without a colon", trace("x", smt)),
                smt("TRANSFORMATION", DATA, null, trace(missing, smt))))
            assertThat(none.reason()).as(none.record().headers().toString()).isNull();
    }

    @Test void connectRecordsAreAlwaysCopies() {
        // A tombstone from Connect is a copy: it never reads a source topic.
        var message = connect(new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8))
                .add("p", "x".getBytes(UTF_8)));
        assertThat(message.requiresOriginal()).isFalse();
        assertThat(message.invalidHeaders()).isNull();
        assertThat(check.status(message, false)).isEqualTo(READY);
        assertThat(RedriveService.copy(message, message.record(), now).headers()).extracting(Header::key).containsExactly("p");
    }

    @Test void severalOrNoWritersBlockReDriveWithTheirReason() {
        // graxa's record, sunk by Connect: whose source is it?
        var both = connect(new RecordHeaders().add("__graxa.errors.topic", "orders".getBytes(UTF_8))
                .add("__connect.errors.topic", "shipments".getBytes(UTF_8)));
        assertThat(both.writer()).isEqualTo(Writer.AMBIGUOUS);
        assertThat(both.source()).isNull();
        assertThat(both.sourceRef()).isNull();
        assertThat(both.requiresOriginal()).isFalse();
        assertThat(check.status(both, false)).isEqualTo(NO_WRITER);
        assertThat(both.noSourceReason()).startsWith("Several DLQ writers' headers (__graxa.errors., __connect.errors.), so");
        var none = connect(new RecordHeaders().add("p", "x".getBytes(UTF_8)));
        assertThat(none.writer()).isEqualTo(Writer.UNKNOWN);
        assertThat(check.status(none, false)).isEqualTo(NO_WRITER);
        assertThat(none.noSourceReason()).startsWith("No DLQ source headers");
        assertThat(none.reason()).isNull();
        assertThat(none.errorMessage()).isNull();
        assertThat(none.sourceLocation()).isEqualTo("- · - · -");
    }

    @Test void aCopyNeedsExactlyOneSourceTopicHeader() {
        var repeated = connect(new RecordHeaders().add("__connect.errors.topic", "orders".getBytes(UTF_8))
                .add("__connect.errors.topic", "input".getBytes(UTF_8)));
        assertThat(repeated.writer()).isEqualTo(Writer.CONNECT);
        assertThat(repeated.source()).as("never the last one, a guess").isNull();
        assertThat(repeated.sourceLocation()).as("shown as unknown too").isEqualTo("- · - · -");
        assertThat(check.status(repeated, false)).isEqualTo(NO_SOURCE);
        assertThat(repeated.noSourceReason()).startsWith("No single __connect.errors.topic header (missing or repeated)");
        var same = connect(new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8))
                .add("__connect.errors.topic", "input".getBytes(UTF_8)));
        assertThat(same.source()).as("repeated, even with one value").isNull();
    }

    private static DlqMessage connect(org.apache.kafka.common.header.Headers headers) {
        return new DlqMessage(GRAXA, new ConsumerRecord<>("dead", 0, 1, 10L, TimestampType.CREATE_TIME,
                0, 0, null, null, headers, Optional.empty()));
    }

    @Test void headerOnlyRecordsNeedAValidReferenceAndReadOnTheirSourceCopiesDoNot() {
        assertThat(check.status(headersOnly(1, 3, 5), false)).isEqualTo(READY);
        var noOffset = graxa(1, "input", 3, DlqMessage.ORIGINAL_TIMESTAMP, "5");
        noOffset.record().headers().add("__graxa.errors.offset", "4".getBytes(UTF_8));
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
        var originals = reader.originals(List.of(same, recreated, copy), (t, f) -> fail("unreadable " + t, f));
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
        when(browser.originals(eq(List.of(found, gone)), any())).thenReturn(Map.of(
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

        // A source that cannot be read fails only the records that needed it: the copy still goes.
        when(browser.originals(eq(List.of(found, gone)), any())).thenAnswer(call -> {
            DlqBrowser.ReadFailure failed = call.getArgument(1);
            var why = new DlqBrowser.Original(null, failed.failed("input", new org.apache.kafka.common.errors.TimeoutException("stalled")));
            return Map.of(found.location(), why, gone.location(), why);
        });
        producer.clear();
        results = service.redrive("dead", locations, false, "alice");
        assertThat(results.get(copy.location()).outcome()).isEqualTo(OK);
        for (var skipped : List.of(found, gone))
            assertThat(results.get(skipped.location())).isEqualTo(new RedriveService.Result(FAILED,
                    "Cannot read the original from input: Re-drive failed (TimeoutException)", Kind.UNREACHABLE));
        assertThat(producer.history().stream().filter(r -> r.topic().equals("input")).map(ProducerRecord::value))
                .containsExactly("copy".getBytes(UTF_8));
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
        verify(browser, never()).originals(anyCollection(), any());
        assertThat(service.archive("dead", location, true, "alice", null).get(location.getFirst()).outcome()).isEqualTo(OK);
    }
}
