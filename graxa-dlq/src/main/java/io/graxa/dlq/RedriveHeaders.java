package io.graxa.dlq;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.time.Instant;

import static java.nio.charset.StandardCharsets.UTF_8;

record RedriveHeaders(ProducerRecord<byte[], byte[]> target, int count) {
    static int nextCount(DlqMessage message) {
        int fromHeader = message.record().headers().lastHeader(message.dlq().redriveHeaderPrefix() + "count") == null ? 1
                : Math.incrementExact(count(message.redrive("count")));
        // The audit knows which re-drive wrote the source record, even if its headers were lost on the way back.
        Integer audited = message.redriveAttempt();
        return audited == null ? fromHeader : Math.max(fromHeader, Math.incrementExact(audited));
    }

    /** graxa writes 1, 2, 3…: anything else (0, negative, not a number) is an invalid count. */
    private static int count(String value) {
        int count = Integer.parseInt(value);
        if (count < 1) throw new NumberFormatException("count below 1: " + value);
        return count;
    }

    static RedriveHeaders build(DlqMessage message, String user, Instant now) {
        var input = message.record();
        String errors = message.dlq().errorHeaderPrefix();
        String source = message.dlq().sourceHeaderPrefix();
        String prefix = message.dlq().redriveHeaderPrefix();
        var headers = new RecordHeaders();
        input.headers().forEach(h -> {
            boolean detail = errors != null && h.key().startsWith(errors);
            if (!detail && !h.key().startsWith(source) && !h.key().startsWith(prefix)) headers.add(h);
        });
        int count = nextCount(message);
        String original = message.redrive("original.timestamp");
        if (original == null) original = message.error("original.timestamp");
        if (original == null) original = Long.toString(input.timestamp());
        headers.add(prefix + "count", Integer.toString(count).getBytes(UTF_8));
        headers.add(prefix + "from", message.id().getBytes(UTF_8));
        headers.add(prefix + "by", user.getBytes(UTF_8));
        headers.add(prefix + "at", now.toString().getBytes(UTF_8));
        headers.add(prefix + "original.timestamp", original.getBytes(UTF_8));
        return new RedriveHeaders(new ProducerRecord<>(message.source(), null, now.toEpochMilli(),
                input.key(), input.value(), headers), count);
    }
}
