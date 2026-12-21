package io.graxa.dlq;

import io.graxa.dlq.DlqMessage.Writer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.*;

import static io.graxa.dlq.AccessService.Permission;
import static io.graxa.dlq.AccessService.Status.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;

/** Each writer's DLQ records, graxa-convert's (Kafka Streams') and graxa-smt's (Connect's) reasons. */
class GraxaDlqTest {
    /** A DLQ entry with no prefixes: Kafka Streams', the broker's and Connect's records are told apart by their headers. */
    static final DlqProperties.Dlq NO_PREFIX = new DlqProperties.Dlq("dead", List.of(),
            DlqProperties.ValueFormat.TEXT, List.of("input", "locked"));
    private static final Permission FULL = new Permission(false, true, true, true);
    private final Instant now = Instant.parse("2026-12-16T12:00:00Z");
    private final Map<String, Permission> permissions = new HashMap<>(Map.of("input", FULL, "dead", FULL, "audit", FULL,
            "locked", new Permission(false, true, false, true)));
    private final AccessService.Snapshot check = new AccessService.Snapshot(now, null, Set.of(), true, permissions,
            Map.of(new TopicPartition("input", 0), 3L, new TopicPartition("locked", 0), 0L, new TopicPartition("dead", 0), 0L));

    /** graxa-convert's DLQ record (Kafka Streams' own, KIP-1034): a copy of the input, its key and value. */
    static DlqMessage copy(long offset, String source, long sourceOffset, String... headers) {
        var h = new RecordHeaders().add("__streams.errors.topic", source.getBytes(UTF_8))
                .add("__streams.errors.partition", "0".getBytes(UTF_8))
                .add("__streams.errors.offset", Long.toString(sourceOffset).getBytes(UTF_8))
                .add("__streams.errors.exception", "io.graxa.convert.ConversionException".getBytes(UTF_8))
                .add("__streams.errors.message", "FIELD_MISSING: Order.id: missing".getBytes(UTF_8))
                .add("__streams.errors.stacktrace", "io.graxa.convert.ConversionException: FIELD_MISSING".getBytes(UTF_8));
        for (int i = 0; i < headers.length; i += 2) h.add(headers[i], headers[i + 1] == null ? null : headers[i + 1].getBytes(UTF_8));
        return new DlqMessage(NO_PREFIX, new ConsumerRecord<>("dead", 0, offset, 10L, TimestampType.CREATE_TIME,
                0, 0, "ck".getBytes(UTF_8), "copy".getBytes(UTF_8), h, Optional.empty()));
    }

    @Test void eachWriterIsReadByItsOwnPrefix() {
        var graxa = copy(1, "input", 3, "trace", "t");
        assertThat(graxa.writer()).isEqualTo(Writer.STREAMS);
        assertThat(graxa.reason()).isEqualTo("FIELD_MISSING");
        assertThat(graxa.errorMessage()).isEqualTo("FIELD_MISSING: Order.id: missing");
        assertThat(graxa.requiresOriginal()).isFalse();
        assertThat(check.status(graxa, false)).isEqualTo(READY);
        assertThat(check.status(copy(1, "locked", 3), false)).as("a copy is re-driven as it is: Write is enough").isEqualTo(READY);
        assertThat(RedriveService.copy(graxa, graxa.record(), now).headers()).extracting(Header::key).containsExactly("trace");

        var queues = DlqBrowserTest.share(2, "input", 3);
        queues.record().headers().add("__dlq.errors.message", "Offset rejected by client.".getBytes(UTF_8));
        assertThat(queues.writer()).isEqualTo(Writer.QUEUES);
        assertThat(queues.reason()).isEqualTo("Offset rejected by client.");
        assertThat(queues.errorMessage()).isEqualTo("Offset rejected by client.");
        assertThat(queues.requiresOriginal()).as("always: the broker drops the producer's headers").isTrue();

        var connect = dead(new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8))
                .add("__connect.errors.exception.message", "bad".getBytes(UTF_8))
                .add("__connect.errors.exception.stacktrace", "trace".getBytes(UTF_8)));
        assertThat(connect.writer()).isEqualTo(Writer.CONNECT);
        assertThat(connect.reason()).as("no reason until graxa-smt's are read").isNull();
        assertThat(connect.errorMessage()).isEqualTo("bad");
        assertThat(connect.stackTrace()).isEqualTo("trace");

        // Kafka Streams' own DLQ (KIP-1034): a copy, with its exception's message and stack trace.
        var streams = dead(new RecordHeaders().add("__streams.errors.topic", "input".getBytes(UTF_8))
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
        assertThat(new DlqMessage(NO_PREFIX, message.record()).writer()).as("the prefix is the entry's").isEqualTo(Writer.UNKNOWN);
    }

    /** A Connect record as Connect writes it for a failed transform (the frames as in a real connect.dlq). */
    private static DlqMessage smt(String stage, String exception, String message, String trace) {
        var headers = new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8));
        if (stage != null) headers.add("__connect.errors.stage", stage.getBytes(UTF_8))
                .add("__connect.errors.class.name", "org.apache.kafka.connect.runtime.TransformationStage".getBytes(UTF_8));
        if (exception != null) headers.add("__connect.errors.exception.class.name", exception.getBytes(UTF_8));
        if (message != null) headers.add("__connect.errors.exception.message", message.getBytes(UTF_8));
        if (trace != null) headers.add("__connect.errors.exception.stacktrace", trace.getBytes(UTF_8));
        return dead(headers);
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

    @Test void graxaConvertsCodeIsAKafkaStreamsRecordsReason() {
        // graxa-convert README: spelled out, so a code dropped from the app's list fails here.
        var codes = List.of("XML_MALFORMED", "RECORD_PATH_NOT_FOUND", "FIELD_MISSING", "VALUE_INVALID", "SHAPE_INVALID",
                "SELECTOR_MISSING", "SELECTOR_UNKNOWN", "SELECTOR_REPEATED", "UNKNOWN_FIELDS", "KEY_MISSING", "KEY_REPEATED",
                "OUTPUT_TOO_LARGE");
        assertThat(DlqMessage.CONVERT_REASONS).containsExactlyInAnyOrderElementsOf(codes);
        for (String code : codes) {
            var record = streams("io.graxa.convert.ConversionException", code + ": x");
            assertThat(record.reason()).as(code).isEqualTo(code);
            assertThat(record.errorMessage()).isEqualTo(code + ": x");
        }
        assertThat(DlqBrowserTest.matches(copy(1, "input", 3), "FIELD_MISSING")).isTrue();
        for (var none : List.of(
                streams("org.example.Other", "FIELD_MISSING: x"),                      // another exception
                streams(null, "FIELD_MISSING: x"),                                     // no exception header
                streams("io.graxa.convert.ConversionException", "FIELD_MISSING without a colon"),
                streams("io.graxa.convert.ConversionException", "NOT_A_CODE: x"),
                streams("io.graxa.convert.ConversionException", null)))
            assertThat(none.reason()).as(none.record().headers().toString()).isNull();
    }

    private static DlqMessage streams(String exception, String message) {
        var headers = new RecordHeaders().add("__streams.errors.topic", "input".getBytes(UTF_8));
        if (exception != null) headers.add("__streams.errors.exception", exception.getBytes(UTF_8));
        if (message != null) headers.add("__streams.errors.message", message.getBytes(UTF_8));
        return dead(headers);
    }

    @Test void aStreamsRecordWithNoKeyAndNoValueIsStillACopy() {
        var empty = streams("io.graxa.convert.ConversionException", "FIELD_MISSING: x");
        assertThat(empty.record().key()).isNull();
        assertThat(empty.record().value()).isNull();
        assertThat(empty.requiresOriginal()).isFalse();
        assertThat(check.status(empty, false)).isEqualTo(READY);
        var target = RedriveService.copy(empty, empty.record(), now);
        assertThat(target.key()).isNull();
        assertThat(target.value()).isNull();
    }

    @Test void connectRecordsAreAlwaysCopies() {
        // A tombstone from Connect is a copy: it never reads a source topic.
        var message = dead(new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8))
                .add("p", "x".getBytes(UTF_8)));
        assertThat(message.requiresOriginal()).isFalse();
        assertThat(check.status(message, false)).isEqualTo(READY);
        assertThat(RedriveService.copy(message, message.record(), now).headers()).extracting(Header::key).containsExactly("p");
    }

    @Test void severalOrNoWritersBlockReDriveWithTheirReason() {
        // graxa-convert's record, sunk by Connect: whose source is it?
        var both = dead(new RecordHeaders().add("__streams.errors.topic", "orders".getBytes(UTF_8))
                .add("__connect.errors.topic", "shipments".getBytes(UTF_8)));
        assertThat(both.writer()).isEqualTo(Writer.AMBIGUOUS);
        assertThat(both.source()).isNull();
        assertThat(both.sourceRef()).isNull();
        assertThat(both.requiresOriginal()).isFalse();
        assertThat(check.status(both, false)).isEqualTo(NO_WRITER);
        assertThat(both.noSourceReason()).startsWith("Several DLQ writers' headers (__connect.errors., __streams.errors.), so");
        var none = dead(new RecordHeaders().add("p", "x".getBytes(UTF_8)));
        assertThat(none.writer()).isEqualTo(Writer.UNKNOWN);
        assertThat(check.status(none, false)).isEqualTo(NO_WRITER);
        assertThat(none.noSourceReason()).startsWith("No DLQ source headers");
        assertThat(none.reason()).isNull();
        assertThat(none.errorMessage()).isNull();
        assertThat(none.sourceLocation()).isEqualTo("- · - · -");
    }

    @Test void aCopyNeedsExactlyOneSourceTopicHeader() {
        var repeated = dead(new RecordHeaders().add("__connect.errors.topic", "orders".getBytes(UTF_8))
                .add("__connect.errors.topic", "input".getBytes(UTF_8)));
        assertThat(repeated.writer()).isEqualTo(Writer.CONNECT);
        assertThat(repeated.source()).as("never the last one, a guess").isNull();
        assertThat(repeated.sourceLocation()).as("shown as unknown too").isEqualTo("- · - · -");
        assertThat(check.status(repeated, false)).isEqualTo(NO_SOURCE);
        assertThat(repeated.noSourceReason()).startsWith("No single __connect.errors.topic header (missing or repeated)");
        var same = dead(new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8))
                .add("__connect.errors.topic", "input".getBytes(UTF_8)));
        assertThat(same.source()).as("repeated, even with one value").isNull();
    }

    private static DlqMessage dead(org.apache.kafka.common.header.Headers headers) {
        return new DlqMessage(NO_PREFIX, new ConsumerRecord<>("dead", 0, 1, 10L, TimestampType.CREATE_TIME,
                0, 0, null, null, headers, Optional.empty()));
    }
}
