package io.graxa.dlq;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.springframework.boot.context.event.ApplicationStartedEvent;
import org.springframework.context.event.EventListener;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;

import static org.apache.kafka.common.acl.AclOperation.*;

@Service
class AccessService {
    enum Status { CHECKING, NO_WRITER, INVALID_HEADERS, NO_SOURCE, INVALID_SOURCE, NOT_ALLOWED, TOPIC_MISSING, NO_WRITE_ACCESS, NO_READ_ACCESS,
        ORIGINAL_EXPIRED, REDRIVEN, READY }
    enum Availability { AVAILABLE, EXPIRED, NO_ACCESS }
    record Permission(boolean missing, boolean describe, boolean read, boolean write) {
        boolean allows(AclOperation operation) {
            return switch (operation) {
                case READ -> read;
                case WRITE -> write;
                case DESCRIBE -> describe;
                default -> false;
            };
        }
    }

    record Snapshot(Instant checkedAt, Instant failedAt, Set<String> failedTopics, boolean ready,
                    Map<String, Permission> topics, Map<TopicPartition, Long> floors) {
        String incompleteReason() { return incompleteReason(String.valueOf(failedAt)); }

        String incompleteReason(String time) {
            if (failedAt == null) return "Access check incomplete";
            return "Access check incomplete for " + String.join(", ", new TreeSet<>(failedTopics))
                    + " at " + time;
        }

        Permission permission(String topic) {
            return topics.getOrDefault(topic, new Permission(false, false, false, false));
        }

        boolean auditUsable(String topic) {
            return permission(topic).read() && permission(topic).write();
        }

        Status status(DlqMessage message, boolean redriven) {
            if (message.sourcePrefix() == null) return Status.NO_WRITER;
            if (message.invalidHeaders() != null) return Status.INVALID_HEADERS;
            // Deciding whether the original is needed comes first; a needed one with a bad reference fails closed.
            boolean needsOriginal = message.requiresOriginal();
            var ref = needsOriginal ? message.sourceRef() : null;
            if (needsOriginal && ref == null) return Status.INVALID_SOURCE;
            String source = message.source();
            if (source == null) return Status.NO_SOURCE;
            if (!message.dlq().allowedTargets().contains(source)) return Status.NOT_ALLOWED;
            if (!ready || !topics.containsKey(source)) return Status.CHECKING;
            if (permission(source).missing()) return Status.TOPIC_MISSING;
            if (!permission(source).write()) return Status.NO_WRITE_ACCESS;
            var problem = ref != null ? originalProblem(ref) : null;
            if (problem != null) return problem;
            return redriven ? Status.REDRIVEN : Status.READY;
        }

        /** What stops reading the original a (valid) source reference names, or null when it can be read. */
        Status originalProblem(DlqMessage.SourceRef ref) {
            if (!permission(ref.topic()).read()) return Status.NO_READ_ACCESS;
            return switch (availability(ref.topic(), ref.location().partition(), ref.location().offset())) {
                case AVAILABLE -> null;
                case EXPIRED -> Status.ORIGINAL_EXPIRED;
                case NO_ACCESS -> Status.INVALID_SOURCE;   // readable topic, but no such partition
            };
        }

        /** Why the original of a DLQ record of headers only can't be read from its source topic. */
        String originalUnreadable(DlqMessage message) {
            var ref = message.sourceRef();
            if (message.sourcePrefix() == null) return message.noSourceReason();
            if (ref == null) return "Invalid source reference: needs exactly one " + message.sourcePrefix()
                    + "topic, partition and offset header";
            String topic = ref.topic();
            if (!message.dlq().allowedTargets().contains(topic)) return "Not in the allow-list: " + topic;
            if (!ready || !topics.containsKey(topic)) return incompleteReason();
            if (permission(topic).missing()) return "Topic " + topic + " doesn't exist";
            var problem = originalProblem(ref);
            if (problem == null) return "No original at " + ref;
            return switch (problem) {
                case NO_READ_ACCESS -> "No Read access to " + topic + ": a re-drive of this record reads its original there";
                case ORIGINAL_EXPIRED -> "The original is no longer in " + topic + " (expired by retention)";
                default -> "Invalid source reference: " + topic + " has no partition " + ref.location().partition();
            };
        }

        Availability availability(String topic, int partition, long offset) {
            Long floor = floors.get(new TopicPartition(topic, partition));
            if (floor == null) return Availability.NO_ACCESS;
            return offset < floor ? Availability.EXPIRED : Availability.AVAILABLE;
        }
    }

    private static final Logger log = LoggerFactory.getLogger(AccessService.class);
    private final Admin admin;
    private final Clock clock;
    private final String audit;
    private final Map<String, Set<AclOperation>> required = new LinkedHashMap<>();
    private final AuditService auditReader;
    private volatile Snapshot current = new Snapshot(null, null, Set.of(), false, Map.of(), Map.of());

    AccessService(Admin admin, DlqProperties config, Clock clock, AuditService auditReader) {
        this.auditReader = auditReader;
        this.admin = admin;
        this.clock = clock;
        audit = config.audit().topic();
        required.put(audit, Set.of(DESCRIBE, READ, WRITE));
        for (var dlq : config.dlqs()) {
            required.put(dlq.topic(), Set.of(DESCRIBE, READ));
            // Read: any record may need its original from the source topic (Queues for Kafka, graxa headers only).
            for (String topic : dlq.allowedTargets()) required.merge(topic, Set.of(DESCRIBE, READ, WRITE), AccessService::union);
        }
    }

    private static Set<AclOperation> union(Set<AclOperation> a, Set<AclOperation> b) {
        var all = EnumSet.copyOf(a);
        all.addAll(b);
        return Set.copyOf(all);
    }

    boolean ready() { return snapshot().ready(); }

    Snapshot snapshot() {
        var cached = current;
        boolean ready = cached.checkedAt() != null && auditReader.loaded();
        if (ready == cached.ready()) return cached;
        return new Snapshot(cached.checkedAt(), cached.failedAt(), cached.failedTopics(), ready,
                cached.topics(), cached.floors());
    }

    @EventListener(ApplicationStartedEvent.class)
    void start() { refresh(); }

    @Scheduled(initialDelayString = "${graxa-dlq.access.refresh-interval}",
               fixedDelayString = "${graxa-dlq.access.refresh-interval}")
    synchronized Snapshot refresh() {
        var check = new Check();
        check.describe();
        check.readFloors();
        return check.publish();
    }

    // Publish permissions and floors together. A transient error rolls back only
    // the affected topic, including any partitions already read in this check.
    private class Check {
        final Map<String, Permission> topics = new HashMap<>();
        final Map<TopicPartition, Long> floors = new HashMap<>();
        final Map<TopicPartition, OffsetSpec> earliest = new HashMap<>();
        final Set<String> failed = new HashSet<>();

        void describe() {
            Map<String, KafkaFuture<TopicDescription>> descriptions;
            try {
                descriptions = admin.describeTopics(required.keySet(),
                        new DescribeTopicsOptions().includeAuthorizedOperations(true)).topicNameValues();
            } catch (KafkaException e) {
                required.keySet().forEach(topic -> failure(topic, e));
                return;
            }
            for (String topic : required.keySet()) {
                try {
                    var description = await(descriptions.get(topic));
                    var ops = description.authorizedOperations();
                    if (ops == null) throw new KafkaException("Authorized operations unavailable");
                    topics.put(topic, new Permission(false, true, ops.contains(READ), ops.contains(WRITE)));
                    if (!topic.equals(audit)) {
                        for (var p : description.partitions())
                            earliest.put(new TopicPartition(topic, p.partition()), OffsetSpec.earliest());
                    }
                } catch (ExecutionException | KafkaException | CancellationException e) {
                    failure(topic, e);
                }
            }
        }

        void readFloors() {
            if (earliest.isEmpty()) return;
            ListOffsetsResult offsets;
            try {
                offsets = admin.listOffsets(earliest);
            } catch (KafkaException e) {
                earliest.keySet().forEach(p -> failure(p.topic(), e));
                return;
            }
            for (var partition : earliest.keySet()) {
                try {
                    long offset = await(offsets.partitionResult(partition)).offset();
                    if (offset < 0) throw new KafkaException("Earliest offset unavailable");
                    floors.put(partition, offset);
                } catch (ExecutionException | KafkaException | CancellationException e) {
                    failure(partition.topic(), e);
                }
            }
        }

        void failure(String topic, Exception error) {
            Throwable cause = error instanceof ExecutionException ? error.getCause() : error;
            if (cause instanceof TopicAuthorizationException || cause instanceof UnknownTopicOrPartitionException) {
                topics.put(topic, new Permission(cause instanceof UnknownTopicOrPartitionException, false, false, false));
                failed.remove(topic);
            } else if ((!topics.containsKey(topic) || topics.get(topic).describe())
                    && failed.add(topic) && !current.failedTopics().contains(topic)) {
                log.warn("Access check failed for {} ({})", topic, cause.getClass().getSimpleName());
            }
        }

        Snapshot publish() {
            floors.keySet().removeIf(p -> failed.contains(p.topic()) || !topics.get(p.topic()).describe());
            for (String topic : failed) {
                topics.remove(topic);
                if (current.topics().containsKey(topic)) topics.put(topic, current.permission(topic));
            }
            current.floors().forEach((p, offset) -> {
                if (failed.contains(p.topic())) floors.put(p, offset);
            });
            topics.forEach((topic, result) -> {
                var previous = current.topics().get(topic);
                for (var op : required.get(topic)) {
                    if (previous == null || previous.allows(op) != result.allows(op))
                        log.info("Access {} {} {}", topic, op, result.allows(op) ? "allowed" : "denied");
                }
            });
            Instant now = clock.instant();
            Instant checked = failed.isEmpty() ? now : current.checkedAt();
            current = new Snapshot(checked, failed.isEmpty() ? null : now, Set.copyOf(failed),
                    checked != null && auditReader.loaded(),
                    Map.copyOf(topics), Map.copyOf(floors));
            return current;
        }
    }

    private static <T> T await(KafkaFuture<T> future) throws ExecutionException {
        try {
            return future.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Access check interrupted", interrupted);
        }
    }
}
