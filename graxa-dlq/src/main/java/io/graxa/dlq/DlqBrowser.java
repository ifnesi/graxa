package io.graxa.dlq;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.DateTimeException;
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
            var state = check.status(message, redriven);
            return switch (this) {
                case ALL -> true;
                case ARCHIVED -> archived;
                case REDRIVEN -> redriven;
                case PENDING -> !archived && state == AccessService.Status.READY;
                case BLOCKED -> switch (state) {
                    case INVALID_HEADERS, NO_SOURCE, INVALID_SOURCE, NOT_ALLOWED, TOPIC_MISSING, NO_WRITE_ACCESS, NO_READ_ACCESS,
                         ORIGINAL_EXPIRED -> true;
                    default -> false;
                };
            };
        }
    }

    /** untilNow: {@code to} is the current time (an untouched To, --last, no --to), so no tolerance bounds the scan. */
    record Search(Instant from, Instant to, String reason, String source, String keyContains, StatusFilter status,
                  boolean untilNow) {
        Search(Instant from, Instant to, String reason, String source, String keyContains, StatusFilter status) {
            this(from, to, reason, source, keyContains, status, false);
        }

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

    /**
     * The pages of a search: where each one starts (just before its first match), how many records
     * match, and where counting stopped. An empty {@code resume} means the count reached the end of
     * the range; otherwise {@code scannedUpTo} is the last record time it examined.
     * {@code cutoff}: with a DLQ's {@code timestamp-tolerance}, the offset each partition is read to,
     * fixed by the first count so that "Count more" never reads past it (null: no bound).
     * {@code cutAfter}: when that bound stopped a partition before its end, the time it is based on.
     */
    record Index(List<Map<Integer, Long>> starts, int total, Map<Integer, Long> resume, Instant scannedUpTo,
                 Set<String> sources, Map<Integer, Long> ends, Map<Integer, Long> cutoff, Instant cutAfter) {
        Index(List<Map<Integer, Long>> starts, int total, Map<Integer, Long> resume, Instant scannedUpTo,
              Set<String> sources, Map<Integer, Long> ends) {
            this(starts, total, resume, scannedUpTo, sources, ends, null, null);
        }

        boolean complete() { return resume.isEmpty(); }

        /**
         * The records of page {@code page}: from its start to the next page's start or, on the last page
         * counted so far, to where counting stopped. Records that arrived after the count are left to
         * the next count, so a page never shows more than the count found.
         */
        Bounds bounds(int page) {
            var end = page + 1 < starts.size() ? starts.get(page + 1) : complete() ? ends : resume;
            // A partition missing from a cursor had been read to the end of the count.
            var full = new HashMap<Integer, Long>(ends);
            full.putAll(end);
            return new Bounds(starts.get(page), Map.copyOf(full));
        }
    }

    /** Where a page starts, and the offsets it stops before (null: the current end of each partition). */
    record Bounds(Map<Integer, Long> start, Map<Integer, Long> end) {}

    private final DlqProperties config;
    private final ConsumerPool consumers;

    private final AuditService audit;
    private final AccessService access;
    private final Clock clock;

    DlqBrowser(DlqProperties config, ConsumerPool consumers, AuditService audit, AccessService access) {
        this(config, consumers, audit, access, Clock.systemUTC());
    }

    @Autowired DlqBrowser(DlqProperties config, ConsumerPool consumers, AuditService audit, AccessService access,
                          Clock clock) {
        this.audit = audit;
        this.access = access;
        this.config = config;
        this.consumers = consumers;
        this.clock = clock;
    }

    Page page(String topic, Search search, Map<Integer, Long> cursor) {
        var dlq = config.dlq(topic);
        if (search.from().isAfter(search.to())) throw new IllegalArgumentException("Invalid time range");
        return consumers.use(consumer -> {
            var ends = seek(consumer, topic, search, cursor);
            bound(ends, cutoff(consumer, dlq, search, ends));
            var messages = new ArrayList<DlqMessage>();
            var walk = walk(dlq, search, consumer, ends, config.ui().scanLimit(), (message, before) -> {
                messages.add(message);
                return messages.size() == config.ui().pageSize();
            });
            return new Page(List.copyOf(messages), walk.next(), walk.limit(), walk.sources());
        });
    }

    /**
     * One counted page. The count already read these records within its budget, so the page reads all
     * of them without a budget of its own, stopping at {@code bounds.end()}: every counted match stays
     * reachable, and a page never shows more than the count found.
     */
    Page page(String topic, Search search, Bounds bounds) {
        var dlq = config.dlq(topic);
        if (search.from().isAfter(search.to())) throw new IllegalArgumentException("Invalid time range");
        return consumers.use(consumer -> {
            var ends = seek(consumer, topic, search, bounds.start());
            bound(ends, bounds.end());
            var messages = new ArrayList<DlqMessage>();
            var walk = walk(dlq, search, consumer, ends, Integer.MAX_VALUE, (message, before) -> {
                messages.add(message);
                return messages.size() == config.ui().pageSize();
            });
            return new Page(List.copyOf(messages), walk.next(), null, walk.sources());
        });
    }

    /**
     * Counts the records that match {@code search} and notes where each page starts, reading at most
     * {@code ui.scan-limit} records. With {@code previous}, counting continues where it stopped.
     */
    Index index(String topic, Search search, Index previous) {
        var dlq = config.dlq(topic);
        if (search.from().isAfter(search.to())) throw new IllegalArgumentException("Invalid time range");
        int size = config.ui().pageSize();
        var starts = new ArrayList<Map<Integer, Long>>();
        var sources = new TreeSet<String>();
        int[] total = {0};
        var counted = new HashMap<Integer, Long>();
        if (previous != null) {
            counted.putAll(previous.ends());
            if (previous.total() > 0) starts.addAll(previous.starts());
            sources.addAll(previous.sources());
            total[0] = previous.total();
        }
        return consumers.use(consumer -> {
            var ends = seek(consumer, topic, search, previous == null ? Map.of() : previous.resume());
            // The bound is fixed by the first count: a later one would move with the clock and the end offsets.
            var cutoff = previous != null ? previous.cutoff() : cutoff(consumer, dlq, search, ends);
            var cutAfter = previous != null ? previous.cutAfter() : cutoff != null && ends.entrySet().stream()
                    .anyMatch(e -> cutoff.getOrDefault(e.getKey().partition(), e.getValue()) < e.getValue())
                    ? cutAfter(dlq, search) : null;
            bound(ends, cutoff);
            var walk = walk(dlq, search, consumer, ends, config.ui().scanLimit(), (message, before) -> {
                if (total[0]++ % size == 0) starts.add(before.get());
                return false;
            });
            sources.addAll(walk.sources());
            // A partition the previous count finished keeps its end: what was appended to it since
            // belongs to no counted page, and must not slip into an earlier one.
            ends.forEach((p, end) -> {
                if (previous == null || previous.resume().containsKey(p.partition()))
                    counted.merge(p.partition(), end, Math::max);
            });
            if (starts.isEmpty()) starts.add(Map.of());
            return new Index(List.copyOf(starts), total[0], walk.next(), walk.limit(), Set.copyOf(sources), Map.copyOf(counted),
                    cutoff, cutAfter);
        });
    }

    /** Assigns every partition and seeks to {@code cursor}, or to the start of the range when it is empty. */
    private Map<TopicPartition, Long> seek(Consumer<byte[], byte[]> consumer, String topic, Search search,
                                           Map<Integer, Long> cursor) {
        var partitions = consumer.partitionsFor(topic).stream()
                .map(p -> new TopicPartition(topic, p.partition())).toList();
        consumer.assign(partitions);
        var ends = new HashMap<>(consumer.endOffsets(partitions));
        Map<TopicPartition, Long> starts = new HashMap<>();
        if (cursor.isEmpty()) {
            partitions.forEach(p -> starts.put(p, Math.max(0, search.from().toEpochMilli())));
            var times = consumer.offsetsForTimes(starts);
            starts.replaceAll((p, time) -> times.get(p) == null ? ends.get(p) : times.get(p).offset());
        } else {
            partitions.forEach(p -> starts.put(p, cursor.getOrDefault(p.partition(), ends.get(p))));
        }
        starts.forEach(consumer::seek);
        return ends;
    }

    /**
     * With the DLQ's {@code timestamp-tolerance}, the offset each partition is read to: its first
     * record stamped after {@code to} + tolerance, else its end. Null, read to the end as without a
     * tolerance: no tolerance, a window up to now, a time past the longest {@code Instant}, or one
     * still to come.
     */
    private Map<Integer, Long> cutoff(Consumer<byte[], byte[]> consumer, DlqProperties.Dlq dlq, Search search,
                                      Map<TopicPartition, Long> ends) {
        var after = cutAfter(dlq, search);
        if (after == null || search.untilNow() || after.toEpochMilli() >= clock.millis()) return null;
        long first = Math.max(0, after.toEpochMilli() + 1);   // inRange includes to: the first record stamped after it
        var times = new HashMap<TopicPartition, Long>();
        ends.keySet().forEach(p -> times.put(p, first));
        var found = consumer.offsetsForTimes(times);
        var cutoff = new HashMap<Integer, Long>();
        ends.forEach((p, end) -> {
            var at = found.get(p);
            cutoff.put(p.partition(), at == null ? end : Math.min(end, at.offset()));
        });
        return Map.copyOf(cutoff);
    }

    /** Said under a count that {@code timestamp-tolerance} cut short: what it read, and what it may have missed. */
    static String cutNote(Instant cutAfter, java.util.function.Function<Instant, String> time) {
        return "Read each partition up to its first record stamped after " + time.apply(cutAfter)
                + " (the end of the range plus timestamp-tolerance): a record written after that one is not counted,"
                + " even if stamped earlier.";
    }

    /** {@code to} + the DLQ's tolerance, or null: no tolerance, or past the longest timestamp. */
    private static Instant cutAfter(DlqProperties.Dlq dlq, Search search) {
        if (dlq.timestampTolerance() == null) return null;
        try {
            return Instant.ofEpochMilli(Math.addExact(search.to().toEpochMilli(), dlq.timestampTolerance().toMillis()));
        } catch (ArithmeticException | DateTimeException tooFar) {
            return null;
        }
    }

    /** Lowers each partition's end to {@code cutoff}'s, if any. */
    private static void bound(Map<TopicPartition, Long> ends, Map<Integer, Long> cutoff) {
        if (cutoff != null) ends.replaceAll((p, end) -> Math.min(end, cutoff.getOrDefault(p.partition(), end)));
    }

    /** Called for each matching record, with the cursor just before it; returns true to stop. */
    private interface Visitor {
        boolean visit(DlqMessage message, java.util.function.Supplier<Map<Integer, Long>> before);
    }

    private record Walk(Map<Integer, Long> next, Instant limit, Set<String> sources) {}

    // Keep a head for every unfinished partition before selecting the next timestamp.
    // A poll can advance beyond the page, so resume at the first unconsumed offset.
    private Walk walk(DlqProperties.Dlq dlq, Search search, Consumer<byte[], byte[]> consumer,
                      Map<TopicPartition, Long> ends, int budget, Visitor visitor) {
        var queues = new HashMap<TopicPartition, Queue<ConsumerRecord<byte[], byte[]>>>();
        ends.keySet().forEach(p -> queues.put(p, new ArrayDeque<>()));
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
            var record = queue.remove();
            var message = new DlqMessage(dlq, record);
            if (search.inRange(message.record().timestamp())) {
                String source = message.source();
                if (source != null && !source.isBlank()) sources.add(source);
            }
            boolean stop = search.matches(message) && search.status().matches(message, audit, check)
                    && visitor.visit(message, () -> cursor(queues, consumer, record));
            if (++scanned >= budget) limit = Instant.ofEpochMilli(message.record().timestamp());
            if (limit != null || stop) break;
        }
        // After a full page, skip only buffered out-of-range records within the scan budget.
        for (var queue : queues.values()) {
            while (limit == null && !queue.isEmpty() && !search.inRange(queue.element().timestamp())) {
                var skipped = queue.remove();
                if (++scanned >= budget) limit = Instant.ofEpochMilli(skipped.timestamp());
            }
        }
        var next = new HashMap<Integer, Long>();
        queues.forEach((p, q) -> {
            long offset = q.isEmpty() ? consumer.position(p) : q.element().offset();
            if (offset < ends.get(p))
                next.put(p.partition(), offset);
        });
        return new Walk(Map.copyOf(next), next.isEmpty() ? null : limit, Set.copyOf(sources));
    }

    /** The position of every unfinished partition just before {@code record} was taken. */
    private static Map<Integer, Long> cursor(Map<TopicPartition, Queue<ConsumerRecord<byte[], byte[]>>> queues,
                                             Consumer<byte[], byte[]> consumer, ConsumerRecord<byte[], byte[]> record) {
        var cursor = new HashMap<Integer, Long>();
        queues.forEach((p, q) -> cursor.put(p.partition(), q.isEmpty() ? consumer.position(p) : q.element().offset()));
        cursor.put(record.partition(), record.offset());
        return Map.copyOf(cursor);
    }

    Optional<DlqMessage> read(String topic, Location location) {
        return Optional.ofNullable(read(topic, List.of(location)).get(location));
    }

    Map<Location, DlqMessage> read(String topic, Collection<Location> locations) {
        var dlq = config.dlq(topic);
        var found = new HashMap<Location, DlqMessage>();
        exact(topic, locations).forEach((location, r) -> found.put(location, new DlqMessage(dlq, r)));
        return found;
    }

    /** The original of a DLQ record of headers only: read from its source, or why it can't be used. */
    record Original(ConsumerRecord<byte[], byte[]> record, String unavailable) {}

    /**
     * The originals of the DLQ records that {@linkplain DlqMessage#requiresOriginal need one}, by DLQ
     * location; the others are absent. Only allowed targets with Read access are read, and only
     * offsets the last access check saw as retained. A source topic that cannot be read fails the
     * whole call.
     */
    Map<Location, Original> originals(Collection<DlqMessage> messages) {
        return originals(messages, null);
    }

    /** Why a source topic could not give its originals, for every record that needed one from it. */
    interface ReadFailure {
        String failed(String topic, RuntimeException failure);
    }

    /** {@link #originals(Collection)}; with {@code failed}, a topic that cannot be read gives its records that reason and the others are still read. */
    Map<Location, Original> originals(Collection<DlqMessage> messages, ReadFailure failed) {
        var check = access.snapshot();
        var result = new HashMap<Location, Original>();
        // Source topic -> source location -> DLQ records (the broker may write a duplicate DLQ record).
        var wanted = new HashMap<String, Map<Location, List<DlqMessage>>>();
        for (var message : messages) {
            if (!message.requiresOriginal()) continue;
            String problem = message.invalidHeaders();
            var ref = message.sourceRef();
            if (problem == null && (ref == null || !message.dlq().allowedTargets().contains(ref.topic())
                    || check.originalProblem(ref) != null)) problem = check.originalUnreadable(message);
            if (problem != null) result.put(message.location(), new Original(null, problem));
            else wanted.computeIfAbsent(ref.topic(), t -> new HashMap<>())
                    .computeIfAbsent(ref.location(), l -> new ArrayList<>()).add(message);
        }
        wanted.forEach((topic, locations) -> {
            try {
                var found = exact(topic, locations.keySet());
                locations.forEach((location, dlqRecords) -> dlqRecords.forEach(message -> result.put(message.location(),
                        verified(message, found.get(location), check))));
            } catch (RuntimeException failure) {
                if (failed == null) throw failure;
                String why = failed.failed(topic, failure);
                locations.values().forEach(dlqRecords -> dlqRecords.forEach(m -> result.put(m.location(), new Original(null, why))));
            }
        });
        return result;
    }

    /**
     * {@code original} if it is the record {@code message} stands for. A recreated topic can reuse
     * an offset, so a graxa record's input timestamp must match (a share group's has none).
     */
    private static Original verified(DlqMessage message, ConsumerRecord<byte[], byte[]> original, AccessService.Snapshot check) {
        if (original == null) return new Original(null, check.originalUnreadable(message));
        Long expected = message.originalTimestamp();
        if (expected != null && expected != original.timestamp())
            return new Original(null, "Not the original: " + message.sourceRef() + " is stamped "
                    + Instant.ofEpochMilli(original.timestamp()) + ", the DLQ record names " + Instant.ofEpochMilli(expected)
                    + " (was the topic recreated?)");
        return new Original(original, null);
    }

    /** The records at exactly these offsets of {@code topic}: never the next record after a gap. */
    private Map<Location, ConsumerRecord<byte[], byte[]>> exact(String topic, Collection<Location> locations) {
        var found = new HashMap<Location, ConsumerRecord<byte[], byte[]>>();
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
                        found.put(new Location(r.partition(), r.offset()), r);
                }
                pending.keySet().forEach(p -> positions.put(p, consumer.position(p)));
            }
            return found;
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
