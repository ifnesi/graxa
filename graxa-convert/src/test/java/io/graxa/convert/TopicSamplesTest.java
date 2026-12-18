package io.graxa.convert;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class TopicSamplesTest {
    private final TopicPartition a = new TopicPartition("events", 0);
    private final TopicPartition b = new TopicPartition("events", 1);

    private MockConsumer<String, String> mock(long endA, long endB) {
        var consumer = new MockConsumer<String, String>("none");
        consumer.updatePartitions("events", List.of(new PartitionInfo("events", 0, null, null, null),
                new PartitionInfo("events", 1, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(a, 0L, b, 0L));
        consumer.updateEndOffsets(Map.of(a, endA, b, endB));
        return consumer;
    }

    private ConsumerRecord<String, String> sample(int partition, long offset, long timestamp) {
        return new ConsumerRecord<>("events", partition, offset, timestamp, TimestampType.CREATE_TIME,
                0, 0, "", partition + "/" + offset, new RecordHeaders(), Optional.empty());
    }

    @Test void readsBoundedPartitionTailsWithoutGroupOrCommits() {
        var settings = TopicSamples.settings();
        assertFalse(settings.containsKey("group.id"));
        assertEquals(false, settings.get("enable.auto.commit"));
        assertEquals(false, settings.get("allow.auto.create.topics"));
        assertEquals("read_committed", settings.get("isolation.level"));
        try (var consumer = mock(100, 2)) {
            consumer.schedulePollTask(() -> {
                assertEquals(98, consumer.position(a));
                consumer.addRecord(sample(0, 98, 1));
                consumer.addRecord(sample(0, 99, 5));
                consumer.addRecord(sample(0, 100, 20)); // after snapshot
            });
            consumer.schedulePollTask(() -> {
                consumer.addRecord(sample(1, 0, 2));
                consumer.addRecord(sample(1, 1, 4));
            });
            assertEquals(List.of("1/1", "0/99"), TopicSamples.newest(consumer, "events", 2));
            assertTrue(consumer.subscription().isEmpty());
        }
    }

    @Test void widensAcrossGapsWithoutDuplicatingRecords() {
        try (var consumer = mock(4, 0)) {
            consumer.schedulePollTask(() -> consumer.addRecord(sample(0, 3, 4)));
            consumer.schedulePollTask(() -> {
                assertEquals(0, consumer.position(a));
                consumer.addRecord(sample(0, 1, 2));
                consumer.addRecord(sample(0, 3, 4));
            });
            assertEquals(List.of("0/1", "0/3"), TopicSamples.newest(consumer, "events", 2));
        }
    }
}
