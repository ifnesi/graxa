package io.graxa.convert;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;

/** Sample a fixed read-committed snapshot with manual assignment and no consumer group. */
final class TopicSamples {
    static Properties settings() {
        Properties config = new Properties();
        config.put("enable.auto.commit", false);
        config.put("allow.auto.create.topics", false);
        config.put("auto.offset.reset", "none");
        config.put("isolation.level", "read_committed");
        return config;
    }

    static List<String> read(String topic, int count) {
        var config = settings();
        App.kafkaConnection(config);
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), (name, bytes) -> sample(bytes))) {
            return newest(consumer, topic, count);
        }
    }

    /** Not UTF-8 → null, so suggest-schema skips and counts it like any broken sample instead of stopping. */
    static String sample(byte[] bytes) {
        try {
            return XmlToAvro.decode(bytes);
        } catch (ConversionException notUtf8) {
            return null;
        }
    }

    static List<String> newest(Consumer<String, String> consumer, String topic, int count) {
        var partitions = consumer.partitionsFor(topic).stream()
                .map(p -> new TopicPartition(topic, p.partition())).toList();
        if (partitions.isEmpty()) throw new IllegalArgumentException("no partitions for " + topic);
        consumer.assign(partitions);
        var starts = consumer.beginningOffsets(partitions);
        var ends = consumer.endOffsets(partitions);
        var order = Comparator.comparingLong(ConsumerRecord<String, String>::timestamp)
                .thenComparingInt(ConsumerRecord::partition).thenComparingLong(ConsumerRecord::offset);
        var records = new PriorityQueue<>(order);
        // Read the last N records per partition. Widen backwards for compaction and transaction gaps.
        // Poll initializes even paused partitions. Never fall back to group offsets or automatic resets.
        ends.forEach(consumer::seek);
        consumer.pause(partitions);
        for (var partition : partitions) {
            consumer.resume(List.of(partition));
            long upper = ends.get(partition);
            long width = count;
            int found = 0;
            while (found < count && upper > starts.get(partition)) {
                long lower = Math.max(starts.get(partition), upper - width);
                consumer.seek(partition, lower);
                // Keep only the tail of this window, including when the previous window was sparse.
                var window = new ArrayDeque<ConsumerRecord<String, String>>();
                long position = lower;
                int stalled = 0;
                while (position < upper) {
                    var batch = consumer.poll(Duration.ofSeconds(1));
                    for (var record : batch.records(partition)) {
                        if (record.offset() >= upper || record.offset() < lower) continue;
                        window.addLast(record);
                        if (window.size() > count - found) window.removeFirst();
                    }
                    long next = consumer.position(partition);
                    stalled = next == position ? stalled + 1 : 0;
                    if (stalled >= 30) throw new IllegalStateException("timed out sampling " + partition);
                    position = next;
                }
                found += window.size();
                for (var record : window) {
                    records.add(record);
                    if (records.size() > count) records.remove();
                }
                upper = lower;
                width = Math.min(width * 2, Integer.MAX_VALUE);
            }
            consumer.pause(List.of(partition));
        }
        return records.stream().sorted(order).map(ConsumerRecord::value).toList();
    }
}
