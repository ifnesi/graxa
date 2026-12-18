package io.graxa.dlq;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationStartedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

import static java.nio.charset.StandardCharsets.UTF_8;

@Service
class AuditService {
    private static final Logger log = LoggerFactory.getLogger(AuditService.class);
    private final ConcurrentHashMap<String, AuditRecord> entries = new ConcurrentHashMap<>();
    /** Re-drives by where their copy landed (topic:partition:offset), kept even after a later action on the entry. */
    private final ConcurrentHashMap<String, AuditRecord> copies = new ConcurrentHashMap<>();
    // A delayed consumer can replay an older action for the same key after a local commit.
    private record Pending(int partition, long offset) {}
    private final HashMap<String, Pending> pending = new HashMap<>();
    private final ReentrantLock reader = new ReentrantLock(true);
    private final Consumer<byte[], byte[]> consumer;
    private final DlqProperties.Audit audit;
    private final Clock clock;
    private final LongSupplier nanoTime;
    private final Duration pollWait = KafkaClients.consumerTimeout(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG);
    private volatile boolean loaded;
    private volatile boolean stopping;
    private Thread thread;

    @Autowired AuditService(DlqProperties properties, Clock clock) {
        this(properties.audit(), clock, KafkaClients.consumer());
    }

    AuditService(DlqProperties.Audit audit, Clock clock, Consumer<byte[], byte[]> consumer) {
        this(audit, clock, consumer, System::nanoTime);
    }

    AuditService(DlqProperties.Audit audit, Clock clock, Consumer<byte[], byte[]> consumer, LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        this.audit = audit;
        this.clock = clock;
        this.consumer = consumer;
    }

    boolean loaded() { return loaded; }
    Collection<AuditRecord> records() { return Collections.unmodifiableCollection(entries.values()); }
    AuditRecord find(String topic, int partition, long offset) {
        return entries.get(AuditRecord.id(topic, partition, offset));
    }

    /**
     * The attempt of the re-drive whose copy is at this location (a DLQ record's source headers), or null.
     * A record that fails again after a re-drive is the same message on its next attempt.
     */
    Integer redriveAttempt(String topic, String partition, String offset) {
        if (topic == null || partition == null || offset == null) return null;
        try {
            var row = copies.get(AuditRecord.id(topic, Integer.parseInt(partition), Long.parseLong(offset)));
            return row == null ? null : row.attempt();
        } catch (NumberFormatException invalid) {
            return null;
        }
    }

    // Archive and unarchive rows keep the re-drive's target and attempt: after compaction they may be all that is left.
    private void index(AuditRecord row) {
        if (row.targetTopic() != null
                && row.targetPartition() != null && row.targetOffset() != null)
            copies.put(AuditRecord.id(row.targetTopic(), row.targetPartition(), row.targetOffset()), row);
    }

    @EventListener(ApplicationStartedEvent.class)
    void start() {
        thread = Thread.ofPlatform().daemon().start(() -> {
            boolean failed = false;
            while (!stopping) {
                try {
                    if (!loaded) catchUp();
                    reader.lock();
                    try {
                        if (!stopping && loaded) poll();
                        failed = false;
                    } finally {
                        reader.unlock();
                    }
                } catch (RuntimeException failure) {
                    if (stopping) break;
                    if (!failed) log.error("Audit read failed for {} ({})", audit.topic(), failure.getClass().getSimpleName());
                    failed = true;
                    try {
                        Thread.sleep(pollWait);
                    } catch (InterruptedException interrupted) {
                        return;
                    }
                }
            }
        });
    }

    // Only one thread may touch the consumer. A fair lock lets a re-drive take
    // the next turn between background polls and establish its own snapshot.
    void catchUp() {
        reader.lock();
        try {
            if (!loaded) {
                var partitions = consumer.partitionsFor(audit.topic()).stream()
                        .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
                if (partitions.isEmpty()) throw new IllegalStateException("No partitions for " + audit.topic());
                consumer.assign(partitions);
                consumer.seekToBeginning(partitions);
                resetSnapshot();
            }
            var ends = consumer.endOffsets(consumer.assignment());
            var timeout = KafkaClients.consumerTimeout(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG);
            long lastProgress = nanoTime.getAsLong();
            for (var end : ends.entrySet()) {
                long position = consumer.position(end.getKey());
                while (position < end.getValue()) {
                    if (stopping) throw new IllegalStateException("Audit reader stopping");
                    poll();
                    long next = consumer.position(end.getKey());
                    if (next > position) lastProgress = nanoTime.getAsLong();
                    else if (nanoTime.getAsLong() - lastProgress >= timeout.toNanos())
                        throw new TimeoutException("Audit catch-up stalled for " + audit.topic());
                    position = next;
                }
            }
            evict();
            loaded = true;
        } catch (RuntimeException failure) {
            loaded = false;
            throw failure;
        } finally {
            reader.unlock();
        }
    }

    private void poll() {
        try {
            consumer.poll(pollWait).forEach(this::apply);
        } catch (RuntimeException failure) {
            loaded = false;
            throw failure;
        }
    }

    synchronized void committed(AuditRecord row, int partition, long offset) {
        pending.put(row.id(), new Pending(partition, offset));
        entries.put(row.id(), row);
        index(row);
    }

    /** Changes on every reload: work based on the audit before the change may have missed entries. */
    private volatile long generation;
    long generation() { return generation; }

    private synchronized void resetSnapshot() {
        generation++;
        entries.keySet().removeIf(id -> !pending.containsKey(id));
        copies.values().removeIf(row -> !pending.containsKey(row.id()));
    }

    synchronized void apply(ConsumerRecord<byte[], byte[]> record) {
        if (record.key() != null) {
            String id = new String(record.key(), UTF_8);
            var local = pending.get(id);
            if (local != null && local.partition() == record.partition()) {
                if (record.offset() < local.offset()) return;
                pending.remove(id);
            }
            if (record.value() == null) {
                entries.remove(id);
                copies.values().removeIf(row -> id.equals(row.id()));   // as after a restart
                return;
            }
            try {
                var row = AuditRecord.parse(record.value());
                if (row != null && row.action() != null && row.actionAt() != null && id.equals(row.id())) {
                    entries.put(id, row);
                    index(row);
                    return;
                }
            } catch (tools.jackson.core.JacksonException invalid) {
                // Parser diagnostics may contain the payload. Log only coordinates below.
            }
        }
        log.warn("Skipping invalid audit record {}-{} offset {}", record.topic(), record.partition(), record.offset());
    }

    @Scheduled(fixedDelayString = "${graxa-dlq.audit.eviction-interval}")
    synchronized void evict() {
        var cutoff = clock.instant().minus(audit.retention());
        entries.values().removeIf(row -> row.actionAt().isBefore(cutoff));
        copies.values().removeIf(row -> row.actionAt().isBefore(cutoff));
        pending.keySet().removeIf(id -> !entries.containsKey(id));
    }

    @PreDestroy void stop() throws InterruptedException {
        stopping = true;
        consumer.wakeup();
        if (thread != null) thread.join();
        reader.lock();
        try {
            consumer.close();
        } finally {
            reader.unlock();
        }
    }
}
