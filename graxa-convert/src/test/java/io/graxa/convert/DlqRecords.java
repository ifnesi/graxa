package io.graxa.convert;

import org.apache.kafka.common.header.Headers;

import java.util.TreeSet;

import static java.nio.charset.StandardCharsets.UTF_8;

/** Reads Kafka Streams' DLQ headers (KIP-1034) in tests. */
public final class DlqRecords {
    public static final String PREFIX = "__streams.errors.";

    private DlqRecords() { }

    /** The last {@code __streams.errors.<name>} header as text, or null. */
    public static String header(Headers headers, String name) {
        var h = headers.lastHeader(PREFIX + name);
        return h == null || h.value() == null ? null : new String(h.value(), UTF_8);
    }

    /** The reason code at the start of the message. */
    public static String reason(Headers headers) {
        String message = header(headers, "message");
        return message.substring(0, message.indexOf(": "));
    }

    /** The message without its reason code. */
    public static String detail(Headers headers) {
        String message = header(headers, "message");
        return message.substring(message.indexOf(": ") + 2);
    }

    /** The names under the prefix, sorted. */
    public static TreeSet<String> names(Headers headers) {
        var names = new TreeSet<String>();
        headers.forEach(h -> { if (h.key().startsWith(PREFIX)) names.add(h.key().substring(PREFIX.length())); });
        return names;
    }
}
