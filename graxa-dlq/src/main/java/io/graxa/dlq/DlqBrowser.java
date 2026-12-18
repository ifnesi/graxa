package io.graxa.dlq;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.*;

import static io.graxa.dlq.DlqMessage.Location;

@Service
class DlqBrowser {
    enum StatusFilter {
        ALL("All"), PENDING("Pending"), ARCHIVED("Archived"), REDRIVEN("Re-driven"), BLOCKED("Blocked");
        private final String label;
        StatusFilter(String label) { this.label = label; }
        @Override public String toString() { return label; }

        boolean matches(DlqMessage message, AuditService audit, AccessService.Snapshot check) {
            if (this == ALL) return true;
            var record = message.record();
            var previous = audit.find(record.topic(), record.partition(), record.offset());
            boolean archived = previous != null && previous.archived();
            boolean redriven = previous != null && previous.redriven();
            if (message.dlq().allowedTargets().isEmpty()) {
                if (this == PENDING) return !archived && !redriven;
                if (this == BLOCKED) return false;
            }
            var state = check.status(message.dlq(), message.source(), redriven);
            return switch (this) {
                case ALL -> true;
                case ARCHIVED -> archived;
                case REDRIVEN -> redriven;
                case PENDING -> !archived && state == AccessService.Status.READY;
                case BLOCKED -> switch (state) {
                    case NO_SOURCE, NOT_ALLOWED, TOPIC_MISSING, NO_WRITE_ACCESS -> true;
                    default -> false;
                };
            };
        }
    }

    record Search(Instant from, Instant to, String reason, String source, String keyContains, StatusFilter status) {
        Search(Instant from, Instant to, String reason, String source, String keyContains) {
            this(from, to, reason, source, keyContains, StatusFilter.ALL);
        }

        boolean inRange(long timestamp) {
            return timestamp >= from.toEpochMilli() && timestamp <= to.toEpochMilli();
        }

        boolean matches(DlqMessage message) {
            if (!inRange(message.record().timestamp())) return false;
            if (reason != null && !reason.equals(message.reason())) return false;
            if (source != null && !source.equals(message.source())) return false;
            if (keyContains == null || keyContains.isEmpty()) return true;
            String key = DlqMessage.text(message.record().key());
            return key != null && key.contains(keyContains);
        }
    }

    record Page(List<DlqMessage> messages, Map<Integer, Long> next, Instant scanLimitAt, Set<String> sources) {
        Page(List<DlqMessage> messages, Map<Integer, Long> next, Instant scanLimitAt) {
            this(messages, next, scanLimitAt, messages.stream().map(DlqMessage::source)
                    .filter(s -> s != null && !s.isBlank()).collect(java.util.stream.Collectors.toSet()));
        }
    }

    private final DlqProperties config;
    private final ConsumerPool consumers;

    private final AuditService audit;
    private final AccessService access;

    /** A DLQ record with the attempt of the audited re-drive that produced its source record, if any. */
    private DlqMessage message(DlqProperties.Dlq dlq, ConsumerRecord<byte[], byte[]> record) {
        var plain = new DlqMessage(dlq, record);
        Integer attempt = audit.redriveAttempt(plain.source(), plain.sourceHeader("partition"), plain.sourceHeader("offset"));
        return attempt == null ? plain : new DlqMessage(dlq, record, attempt);
    }

    DlqBrowser(DlqProperties config, ConsumerPool consumers, AuditService audit, AccessService access) {
        this.audit = audit;
        this.access = access;
        this.config = config;
        this.consumers = consumers;
    }

    private DlqProperties.Dlq configured(String topic) {
        return config.dlqs().stream().filter(d -> d.topic().equals(topic)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unconfigured DLQ"));
    }

    Page page(String topic, Search search, Map<Integer, Long> cursor) {
        var dlq = configured(topic);
        if (search.from().isAfter(search.to())) throw new IllegalArgumentException("Invalid time range");
        return consumers.use(consumer -> {
            var partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition())).toList();
            consumer.assign(partitions);
            var ends = consumer.endOffsets(partitions);
            Map<TopicPartition, Long> starts = new HashMap<>();
            if (cursor.isEmpty()) {
                partitions.forEach(p -> starts.put(p, Math.max(0, search.from().toEpochMilli())));
                var times = consumer.offsetsForTimes(starts);
                starts.replaceAll((p, time) -> times.get(p) == null ? ends.get(p) : times.get(p).offset());
            } else {
                partitions.forEach(p -> starts.put(p, cursor.getOrDefault(p.partition(), ends.get(p))));
            }
            starts.forEach(consumer::seek);
            return scan(dlq, search, consumer, ends);
        });
    }

    // Keep a head for every unfinished partition before selecting the next timestamp.
    // A poll can advance beyond the page, so resume at the first unconsumed offset.
    private Page scan(DlqProperties.Dlq dlq, Search search, Consumer<byte[], byte[]> consumer,
                      Map<TopicPartition, Long> ends) {
        var queues = new HashMap<TopicPartition, Queue<ConsumerRecord<byte[], byte[]>>>();
        ends.keySet().forEach(p -> queues.put(p, new ArrayDeque<>()));
        var messages = new ArrayList<DlqMessage>();
        var check = access.snapshot();
        var sources = new TreeSet<String>();
        int scanned = 0;
        Instant limit = null;
        var deadline = new PollDeadline();
        while (!queues.isEmpty()) {
            queues.entrySet().removeIf(e -> e.getValue().isEmpty()
                    && consumer.position(e.getKey()) >= ends.get(e.getKey()));
            if (queues.isEmpty()) break;
            var waiting = new HashSet<TopicPartition>();
            queues.forEach((p, q) -> { if (q.isEmpty()) waiting.add(p); });
            if (!waiting.isEmpty()) {
                consumer.pause(ends.keySet());
                consumer.resume(waiting);
                for (var r : deadline.poll(consumer)) {
                    var p = new TopicPartition(r.topic(), r.partition());
                    if (r.offset() < ends.get(p)) queues.get(p).add(r);
                }
                continue;
            }
            var queue = Collections.min(queues.values(), Comparator
                    .comparingLong((Queue<ConsumerRecord<byte[], byte[]>> q) -> q.element().timestamp())
                    .thenComparingInt(q -> q.element().partition()));
            var message = message(dlq, queue.remove());
            if (search.inRange(message.record().timestamp())) {
                String source = message.source();
                if (source != null && !source.isBlank()) sources.add(source);
            }
            if (search.matches(message) && search.status().matches(message, audit, check)) messages.add(message);
            if (++scanned >= config.ui().scanLimit()) limit = Instant.ofEpochMilli(message.record().timestamp());
            if (limit != null || messages.size() == config.ui().pageSize()) break;
        }
        // After a full page, skip only buffered out-of-range records within the scan budget.
        for (var queue : queues.values()) {
            while (limit == null && !queue.isEmpty() && !search.inRange(queue.element().timestamp())) {
                var skipped = queue.remove();
                if (++scanned >= config.ui().scanLimit()) limit = Instant.ofEpochMilli(skipped.timestamp());
            }
        }
        var next = new HashMap<Integer, Long>();
        queues.forEach((p, q) -> {
            long offset = q.isEmpty() ? consumer.position(p) : q.element().offset();
            if (offset < ends.get(p))
                next.put(p.partition(), offset);
        });
        return new Page(List.copyOf(messages), Map.copyOf(next), next.isEmpty() ? null : limit, Set.copyOf(sources));
    }

    Optional<DlqMessage> read(String topic, Location location) {
        return Optional.ofNullable(read(topic, List.of(location)).get(location));
    }

    Map<Location, DlqMessage> read(String topic, Collection<Location> locations) {
        var dlq = configured(topic);
        var found = new HashMap<Location, DlqMessage>();
        var pending = new HashMap<TopicPartition, TreeSet<Long>>();
        for (var location : locations)
            pending.computeIfAbsent(new TopicPartition(topic, location.partition()), p -> new TreeSet<>())
                    .add(location.offset());
        return consumers.use(consumer -> {
            consumer.assign(Set.copyOf(pending.keySet()));
            var starts = consumer.beginningOffsets(pending.keySet());
            var ends = consumer.endOffsets(pending.keySet());
            var deadline = new PollDeadline();
            var positions = new HashMap<TopicPartition, Long>();
            while (!pending.isEmpty()) {
                for (var p : List.copyOf(pending.keySet())) {
                    var offsets = pending.get(p);
                    offsets.headSet(positions.getOrDefault(p, starts.get(p))).clear();
                    offsets.tailSet(ends.get(p)).clear();
                    if (offsets.isEmpty()) {
                        consumer.pause(List.of(p));
                        pending.remove(p);
                    } else if (!offsets.first().equals(positions.get(p))) {
                        consumer.seek(p, offsets.first());
                    }
                }
                if (pending.isEmpty()) break;
                for (var r : deadline.poll(consumer)) {
                    var offsets = pending.get(new TopicPartition(topic, r.partition()));
                    if (offsets.remove(r.offset()))
                        found.put(new Location(r.partition(), r.offset()), message(dlq, r));
                }
                pending.keySet().forEach(p -> positions.put(p, consumer.position(p)));
            }
            return found;
        });
    }

    /** Records read in offset order from a position, and where the next read starts. */
    record Batch<T>(List<T> messages, Map<Integer, Long> next, boolean complete) {}

    /**
     * Read forward from {@code from} (partition -> offset; absent: the earliest retained offset)
     * up to the current end or {@code limit} records, for background work such as auto-archive.
     */
    Batch<DlqMessage> scanFrom(String topic, Map<Integer, Long> from, int limit) {
        return scanFrom(topic, from, limit, message -> message);
    }

    /**
     * As above, but each record is reduced by {@code keep} as it is read: only the non-null results are
     * held, so a scan can keep, say, just the locations it needs instead of whole records.
     */
    <T> Batch<T> scanFrom(String topic, Map<Integer, Long> from, int limit,
                          java.util.function.Function<DlqMessage, T> keep) {
        var dlq = configured(topic);
        return consumers.use(consumer -> {
            var partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition())).toList();
            consumer.assign(partitions);
            var starts = consumer.beginningOffsets(partitions);
            var ends = consumer.endOffsets(partitions);
            for (var p : partitions)
                consumer.seek(p, Math.max(starts.get(p), from.getOrDefault(p.partition(), 0L)));
            var messages = new ArrayList<T>();
            var deadline = new PollDeadline();
            var open = new HashSet<TopicPartition>();
            for (var p : partitions) if (consumer.position(p) < ends.get(p)) open.add(p);
            var next = new HashMap<Integer, Long>();
            partitions.forEach(p -> next.put(p.partition(), consumer.position(p)));
            int scanned = 0;
            while (!open.isEmpty() && scanned < limit) {
                consumer.pause(partitions);
                consumer.resume(open);
                for (var r : deadline.poll(consumer)) {
                    var p = new TopicPartition(r.topic(), r.partition());
                    if (r.offset() >= ends.get(p) || scanned >= limit) continue;
                    if (r.offset() < next.get(r.partition())) continue;
                    scanned++;
                    T kept = keep.apply(message(dlq, r));
                    if (kept != null) messages.add(kept);
                    next.put(r.partition(), r.offset() + 1);
                }
                // Transaction markers and compacted gaps advance the position without records.
                for (var p : List.copyOf(open)) {
                    if (scanned < limit) next.put(p.partition(), Math.max(next.get(p.partition()),
                            Math.min(consumer.position(p), ends.get(p))));
                    if (next.get(p.partition()) >= ends.get(p)) open.remove(p);
                }
            }
            return new Batch<>(List.copyOf(messages), Map.copyOf(next), open.isEmpty());
        });
    }

    private static class PollDeadline {
        private final long timeout = KafkaClients.consumerTimeout(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG).toNanos();
        private long lastRecord = System.nanoTime();

        Iterable<ConsumerRecord<byte[], byte[]>> poll(Consumer<byte[], byte[]> consumer) {
            var records = consumer.poll(KafkaClients.consumerTimeout(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
            if (!records.isEmpty()) lastRecord = System.nanoTime();
            else if (System.nanoTime() - lastRecord >= timeout) throw new TimeoutException("DLQ read stalled");
            return records;
        }
    }
}
