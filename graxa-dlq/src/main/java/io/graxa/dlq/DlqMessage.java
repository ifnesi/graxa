package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;

/** A DLQ record, and who wrote it, read from its own headers: one topic may hold records of every writer. */
record DlqMessage(DlqProperties.Dlq dlq, ConsumerRecord<byte[], byte[]> record) {
    /** Who wrote a DLQ record, from the prefix of its source headers. */
    enum Writer {
        GRAXA("graxa", "__graxa.errors."),
        QUEUES("Queues for Kafka", "__dlq.errors."),
        CONNECT("Connect", "__connect.errors."),
        /** Kafka Streams' own DLQ (KIP-1034): a copy of the record. */
        STREAMS("Kafka Streams", "__streams.errors."),
        /** The DLQ entry's own source-header-prefix. */
        OTHER("Other", null),
        /** Headers of two or more writers: no re-drive, its source can't be told. */
        AMBIGUOUS("Ambiguous", null),
        /** No source headers of any writer: no re-drive. */
        UNKNOWN("Unknown", null);

        final String label;
        final String prefix;

        Writer(String label, String prefix) {
            this.label = label;
            this.prefix = prefix;
        }

        @Override public String toString() { return label; }
    }

    /** The built-in writers' prefixes: a re-drive drops every header under them, whatever the record's writer. */
    static final List<String> RESERVED = Stream.of(Writer.values()).map(w -> w.prefix).filter(Objects::nonNull).toList();
    static final String ORIGINAL_TIMESTAMP = Writer.GRAXA.prefix + "original.timestamp";
    /** graxa-smt's reasons, which start its DataException's message: "FIELD_MISSING: ...". */
    static final Set<String> SMT_REASONS = Set.of("XML_MALFORMED", "RECORD_PATH_NOT_FOUND", "FIELD_MISSING",
            "VALUE_INVALID", "SHAPE_INVALID", "UNKNOWN_FIELDS", "OUTPUT_TOO_LARGE");
    private static final String DATA_EXCEPTION = "org.apache.kafka.connect.errors.DataException";

    record Location(int partition, long offset) {
        Location {
            if (partition < 0 || offset < 0) throw new IllegalArgumentException("Invalid DLQ location");
        }
    }

    /** Where the record that failed is: its source topic, partition and offset. */
    record SourceRef(String topic, Location location) {
        @Override public String toString() { return topic + " · " + location.partition() + " · " + location.offset(); }
    }

    /** The one writer whose source headers the record has; AMBIGUOUS for several, UNKNOWN for none. */
    Writer writer() {
        var found = found();
        return found.isEmpty() ? Writer.UNKNOWN : found.size() > 1 ? Writer.AMBIGUOUS : found.getFirst();
    }

    /** The writers with at least one header under their source prefix, in Writer order. */
    private List<Writer> found() {
        var found = new ArrayList<Writer>();
        for (var writer : List.of(Writer.GRAXA, Writer.QUEUES, Writer.CONNECT, Writer.STREAMS, Writer.OTHER)) {
            String prefix = prefix(writer);
            if (prefix == null) continue;
            for (Header h : record.headers()) {
                if (h.key().startsWith(prefix)) {
                    found.add(writer);
                    break;
                }
            }
        }
        return found;
    }

    private String prefix(Writer writer) { return writer == Writer.OTHER ? dlq.sourceHeaderPrefix() : writer.prefix; }

    /** The prefix of this record's source headers; null for an ambiguous or unknown writer. */
    String sourcePrefix() { return prefix(writer()); }

    Location location() { return new Location(record.partition(), record.offset()); }
    String id() { return AuditRecord.id(record.topic(), record.partition(), record.offset()); }
    /** Source topic, from the writer's one {@code topic} header: where a re-drive goes; null when missing or repeated. */
    String source() {
        String prefix = sourcePrefix();
        return prefix == null ? null : single(prefix + "topic");
    }
    /** Why a message has no re-drive destination. */
    String noSourceReason() {
        return switch (writer()) {
            case AMBIGUOUS -> "Several DLQ writers' headers (" + String.join(", ", found().stream().map(this::prefix).toList())
                    + "), so the topic it came from (where a re-drive goes) can't be told";
            case UNKNOWN -> "No DLQ source headers (" + String.join(", ", prefixes())
                    + "topic), so the topic it came from (where a re-drive goes) is unknown";
            default -> "No single " + sourcePrefix() + "topic header (missing or repeated), so the topic it came from"
                    + " (where a re-drive goes) is unknown";
        };
    }
    /** The source prefixes this record is checked for: the built-in ones and the entry's own. */
    private List<String> prefixes() {
        var all = new ArrayList<>(RESERVED);
        if (dlq.sourceHeaderPrefix() != null) all.add(dlq.sourceHeaderPrefix());
        return all;
    }
    String sourceHeader(String name) {
        String prefix = sourcePrefix();
        return prefix == null ? null : header(prefix + name);
    }

    /** "topic · partition · offset" from the source headers, "-" for each one missing; the topic only when it is the one {@link #source}. */
    String sourceLocation() {
        return String.join(" · ", Stream.of(source(), sourceHeader("partition"), sourceHeader("offset"))
                .map(v -> Objects.requireNonNullElse(v, "-")).toList());
    }
    /** Exactly one topic, partition and offset header, with non-negative numbers; otherwise null, never a guess. */
    SourceRef sourceRef() {
        String prefix = sourcePrefix();
        if (prefix == null) return null;
        String topic = single(prefix + "topic");
        String partition = single(prefix + "partition");
        String offset = single(prefix + "offset");
        if (topic == null || partition == null || offset == null) return null;
        try {
            return new SourceRef(topic, new Location(Integer.parseInt(partition), Long.parseLong(offset)));
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }
    /** The value of the one header {@code name}; null when it is missing or repeated. */
    private String single(String name) {
        var all = record.headers().headers(name).iterator();
        if (!all.hasNext()) return null;
        var value = all.next().value();
        return all.hasNext() ? null : text(value);
    }
    /**
     * Whether a re-drive needs the original from the source topic: always for Queues for Kafka (the
     * broker drops the producer's headers); for graxa with no key and no value, a record of headers
     * only (dlqCopyRecord false). Connect, Kafka Streams and other writers: never. Whether the reference is usable
     * is {@link #sourceRef}'s question.
     */
    boolean requiresOriginal() {
        var writer = writer();
        return writer == Writer.QUEUES || writer == Writer.GRAXA && record.key() == null && record.value() == null;
    }

    /** Why a graxa record of headers only can't be checked against its original (it is then blocked), or null. */
    String invalidHeaders() {
        if (writer() != Writer.GRAXA || !requiresOriginal() || originalTimestamp() != null) return null;
        return "Invalid DLQ headers: a record of headers only needs exactly one " + ORIGINAL_TIMESTAMP
                + " header, in epoch milliseconds";
    }

    /** For graxa, the input's timestamp from exactly one valid header; otherwise null. */
    Long originalTimestamp() {
        String value = writer() == Writer.GRAXA ? single(ORIGINAL_TIMESTAMP) : null;
        if (value == null) return null;
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException invalid) {
            return null;
        }
    }

    /** graxa's reason code, the broker's text, graxa-smt's code on a Connect record, or an other writer's {@code reason}. */
    String reason() {
        return switch (writer()) {
            case GRAXA -> sourceHeader("reason");
            case QUEUES -> sourceHeader("message");
            case OTHER -> error("reason");
            case CONNECT -> smtReason();
            case STREAMS, AMBIGUOUS, UNKNOWN -> null;
        };
    }
    /**
     * graxa-smt's code on a Connect record, or null. Connect writes no reason, so the code is read
     * from the exception message only when graxa-smt raised it: a transformation's DataException,
     * whose message starts with one of its codes and ": ", thrown by ConvertXml.apply. The stack
     * trace must start with the exception's own heading ("DataException: " and the whole message,
     * which may span lines), and the very next line is its first frame: never a line of the
     * message, a cause's or a suppressed exception's. (Connect names TransformationStage in
     * class.name for every transform.)
     */
    private String smtReason() {
        if (!"TRANSFORMATION".equals(sourceHeader("stage")) || !DATA_EXCEPTION.equals(sourceHeader("exception.class.name")))
            return null;
        String message = sourceHeader("exception.message");
        int colon = message == null ? -1 : message.indexOf(": ");
        if (colon < 0 || !SMT_REASONS.contains(message.substring(0, colon))) return null;
        String trace = sourceHeader("exception.stacktrace");
        String heading = DATA_EXCEPTION + ": " + message;
        if (trace == null || !trace.startsWith(heading)) return null;
        String rest = trace.substring(heading.length());
        rest = rest.startsWith("\r\n") ? rest.substring(2) : rest.startsWith("\n") ? rest.substring(1) : null;
        if (rest == null || !rest.startsWith("\tat ")) return null;
        int paren = rest.indexOf('(');
        int end = rest.indexOf('\n');
        if (paren < 0 || end >= 0 && end < paren) return null;
        // "[loader/][module@version/]class.method": the class and method after the last "/".
        String method = rest.substring(4, paren);
        return method.substring(method.lastIndexOf('/') + 1).equals("io.graxa.convert.ConvertXml.apply")
                ? message.substring(0, colon) : null;
    }

    /** The error text: the writer's message, or Connect's exception message. */
    String errorMessage() {
        return switch (writer()) {
            case GRAXA, QUEUES, STREAMS -> sourceHeader("message");
            case CONNECT -> sourceHeader("exception.message");
            case OTHER -> first(error("exception.message"), error("message"));
            case AMBIGUOUS, UNKNOWN -> null;
        };
    }
    /** The stack trace: Connect's, Kafka Streams', or an other writer's. */
    String stackTrace() {
        return switch (writer()) {
            case CONNECT -> sourceHeader("exception.stacktrace");
            case STREAMS -> sourceHeader("stacktrace");
            case OTHER -> first(error("exception.stacktrace"), error("stacktrace"));
            case GRAXA, QUEUES, AMBIGUOUS, UNKNOWN -> null;
        };
    }
    /** graxa's chosen destination topic, its {@code target.topic} header. */
    String destination() { return writer() == Writer.GRAXA ? sourceHeader("target.topic") : null; }
    /** graxa's {@code original.timestamp} as written, for display. */
    String originalTimeText() { return writer() == Writer.GRAXA ? sourceHeader("original.timestamp") : null; }

    /**
     * A DLQ header: under a built-in writer's prefix or the entry's own. Shown under Error, and
     * dropped by every re-drive, from a copy and a fetched original alike.
     */
    boolean errorHeader(String key) {
        if (RESERVED.stream().anyMatch(key::startsWith)) return true;
        String source = dlq.sourceHeaderPrefix();
        String errors = dlq.errorHeaderPrefix();
        return source != null && key.startsWith(source) || errors != null && key.startsWith(errors);
    }
    /** An other writer's detail header under the entry's error-header-prefix. */
    private String error(String name) {
        return dlq.errorHeaderPrefix() == null ? null : header(dlq.errorHeaderPrefix() + name);
    }
    private static String first(String value, String fallback) { return value != null ? value : fallback; }
    private String header(String name) {
        Header h = record.headers().lastHeader(name);
        return h == null ? null : text(h.value());
    }

    static String text(byte[] bytes) {
        if (bytes == null) return null;
        try {
            return UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException invalid) {
            return HexFormat.of().withPrefix("\\x").formatHex(bytes);
        }
    }
}
