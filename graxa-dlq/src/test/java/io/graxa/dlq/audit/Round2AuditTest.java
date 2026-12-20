package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.util.*;

import static io.graxa.dlq.DlqBrowserTest.DLQ;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

/** Audit round 2 (December 2026). */
class Round2AuditTest {
    private static ConsumerRecord<byte[], byte[]> record(int partition, long offset, String count, byte[] value) {
        var headers = new RecordHeaders();
        headers.add("__dlq.errors.topic", "input".getBytes(UTF_8));
        if (count != null) headers.add("retry.count", count.getBytes(UTF_8));
        return new ConsumerRecord<>("dead", partition, offset, 10L, TimestampType.CREATE_TIME,
                1, value.length, "k".getBytes(UTF_8), value, headers, Optional.empty());
    }

    private static DlqMessage withCount(long offset, String count) {
        return new DlqMessage(DLQ, record(0, offset, count, "v".getBytes(UTF_8)));
    }

    /** D4 and edge cases of the count header. */
    @Test void countHeaderEdgeCases() {
        assertThat(withCount(1, "0").attempt()).isNull();
        assertThat(withCount(1, "-1").attempt()).isNull();
        assertThat(withCount(1, " 3").attempt()).isNull();
        assertThat(withCount(1, "3 ").attempt()).isNull();
        assertThat(withCount(1, "").attempt()).isNull();
        assertThat(withCount(1, "2147483647").attempt()).isNull();
        assertThat(withCount(1, "99999999999").attempt()).isNull();
        assertThat(withCount(1, "2147483646").attempt()).isEqualTo(Integer.MAX_VALUE);
        assertThat(withCount(1, "1").attempt()).isEqualTo(2);
        // Accepted although graxa never writes them:
        assertThat(withCount(1, "+3").attempt()).isEqualTo(4);
        assertThat(withCount(1, "0003").attempt()).isEqualTo(4);
        assertThat(withCount(1, "\u0663").attempt()).as("Arabic-Indic digit three").isEqualTo(4);
    }
}
