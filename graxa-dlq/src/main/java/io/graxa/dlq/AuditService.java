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
import java.time.Instant;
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
    // The audit position of each held entry, and of each tombstone (a position without an entry), so an
    // older write never replaces a newer one, whichever arrives last: a delayed replay or a late local commit.
    private record Position(int partition, long offset, Instant seen) {}
    private final HashMap<String, Position> positions = new HashMap<>();
    private long generation;    // counts snapshot resets: a local commit from before one is ignored
    private int publishing;     // local commits between commitTransaction() and committed()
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

    /** The snapshot generation a writer reads after its catch-up and passes to {@link #committed}. */
    synchronized long generation() { return generation; }

    /** Around a commit and its {@link #committed} calls: eviction then keeps every tombstone position. */
    synchronized void beginPublication() { publishing++; }
    synchronized void endPublication() { publishing--; }

    synchronized void committed(AuditRecord row, int partition, long offset, long generation) {
        // After a reset the reload reads the entry from Kafka instead.
        if (generation != this.generation || !newer(row.id(), partition, offset)) return;
        positions.put(row.id(), new Position(partition, offset, clock.instant()));
        entries.put(row.id(), row);
    }

    private boolean newer(String id, int partition, long offset) {
        var held = positions.get(id);
        return held == null || held.partition() != partition || offset > held.offset();
    }

    private synchronized void resetSnapshot() {
        generation++;
        entries.clear();
        positions.clear();
    }

    synchronized void apply(ConsumerRecord<byte[], byte[]> record) {
        if (record.key() != null) {
            String id = new String(record.key(), UTF_8);
            if (!newer(id, record.partition(), record.offset())) return;
            var position = new Position(record.partition(), record.offset(), clock.instant());
            if (record.value() == null) {
                entries.remove(id);
                positions.put(id, position);
                return;
            }
            try {
                var row = AuditRecord.parse(record.value());
                if (row != null && row.action() != null && row.actionAt() != null && id.equals(row.id())) {
                    entries.put(id, row);
                    positions.put(id, position);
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
        // A late committed() may still need a tombstone's position: keep them all until it is applied.
        if (publishing == 0) positions.entrySet().removeIf(p -> !entries.containsKey(p.getKey())
                && p.getValue().seen().isBefore(cutoff));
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
