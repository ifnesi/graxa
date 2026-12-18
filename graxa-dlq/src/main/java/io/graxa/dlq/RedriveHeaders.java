package io.graxa.dlq;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.time.Instant;

import static java.nio.charset.StandardCharsets.UTF_8;

record RedriveHeaders(ProducerRecord<byte[], byte[]> target, int count) {
    static int nextCount(DlqMessage message) {
        if (message.record().headers().lastHeader(message.dlq().redriveHeaderPrefix() + "count") == null) return 1;
        return Math.incrementExact(Integer.parseInt(message.redrive("count")));
    }

    static RedriveHeaders build(DlqMessage message, String user, Instant now) {
        var input = message.record();
        String errors = message.dlq().errorHeaderPrefix();
        String prefix = message.dlq().redriveHeaderPrefix();
        var headers = new RecordHeaders();
        input.headers().forEach(h -> {
            if (!h.key().startsWith(errors) && !h.key().startsWith(prefix)) headers.add(h);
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
