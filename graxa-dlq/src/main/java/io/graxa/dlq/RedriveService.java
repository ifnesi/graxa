package io.graxa.dlq;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TransactionalIdAuthorizationException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.Supplier;

import static io.graxa.dlq.AuditRecord.Action;
import static io.graxa.dlq.AuditRecord.Action.*;
import static io.graxa.dlq.DlqMessage.Location;
import static java.nio.charset.StandardCharsets.UTF_8;

@Service
class RedriveService {
    enum Outcome { OK, SKIPPED, FAILED, UNKNOWN }
    /**
     * Why a record was skipped or failed. INELIGIBLE: not as it is; REPEAT: re-driven before, eligible
     * again on request; PERMISSION: an ACL is missing; UNAVAILABLE: not now (expired, gone, unsettled,
     * reloading); UNREACHABLE: Kafka timed out or the access check is incomplete; CONFIGURATION: a
     * Kafka client setting is invalid; ERROR: anything else.
     */
    enum Kind { INELIGIBLE, REPEAT, PERMISSION, UNAVAILABLE, UNREACHABLE, CONFIGURATION, ERROR }
    /** {@code kind}: null for OK. */
    record Result(Outcome outcome, String reason, Kind kind) {}
    /** {@code body}: what a re-drive sends, the DLQ record or, for a share group DLQ, the original. */
    private record Selected(DlqMessage message, AuditRecord previous, ConsumerRecord<byte[], byte[]> body) {}
    private record Preparation(Map<Location, Result> skipped, List<Selected> eligible, long generation) {}
    /** The action can't run now: no record is attempted. */
    private static final class Refused extends IllegalStateException {
        private final Kind kind;
        Refused(String reason, Kind kind) {
            super(reason);
            this.kind = kind;
        }
    }

    private static final Logger log = LoggerFactory.getLogger(RedriveService.class);
    private final DlqProperties config;
    private final AuditService audit;
    private final AccessService access;
    private final DlqBrowser browser;
    private final Clock clock;
    private final Supplier<Producer<byte[], byte[]>> producers;
    private final Statuses statuses;
    private Producer<byte[], byte[]> producer;
    private boolean initialized;
    static final String UNKNOWN_REASON = "Outcome unknown, check History";
    private static final Result UNCERTAIN = new Result(Outcome.SKIPPED, UNKNOWN_REASON, Kind.UNAVAILABLE);
    private final Map<String, Instant> uncertainUntil = new HashMap<>();

    @Autowired RedriveService(DlqProperties config, AuditService audit, AccessService access,
                              DlqBrowser browser, Clock clock) {
        this(config, audit, access, browser, clock, () -> KafkaClients.producer(config));
    }

    RedriveService(DlqProperties config, AuditService audit, AccessService access, DlqBrowser browser,
                   Clock clock, Supplier<Producer<byte[], byte[]>> producers) {
        this(config, audit, access, browser, clock, producers, new Statuses(Statuses.APP, String::valueOf));
    }

    /** {@code statuses} words the skip reasons: the CLI's name its caller, not the app. */
    RedriveService(DlqProperties config, AuditService audit, AccessService access, DlqBrowser browser,
                   Clock clock, Supplier<Producer<byte[], byte[]>> producers, Statuses statuses) {
        this.config = config;
        this.audit = audit;
        this.access = access;
        this.browser = browser;
        this.clock = clock;
        this.producers = producers;   // the producer is created by the first action that writes
        this.statuses = statuses;
    }

    Map<Location, Result> redrive(String topic, List<Location> selected, boolean again, String user) {
        return execute(REDRIVE, topic, selected, again, user, null);
    }

    Map<Location, Result> archive(String topic, List<Location> selected, boolean archive, String user, String note) {
        checkNote(note);
        return execute(archive ? ARCHIVE : UNARCHIVE, topic, selected, false, user, note);
    }

    /**
     * What {@link #redrive} or {@link #archive} would do now: OK for each record it would act on. Writes
     * nothing and fences no one, so it needs neither Write on the audit topic nor the transactional ID.
     */
    synchronized Map<Location, Result> preview(Action action, String topic, List<Location> selected, boolean again,
                                               String note) {
        if (action != REDRIVE) checkNote(note);
        var dlq = dlq(topic, selected);
        var results = new LinkedHashMap<Location, Result>();
        try {
            var prepared = prepare(action, dlq, selected, again, false);
            prepared.eligible().forEach(s -> results.put(s.message().location(), new Result(Outcome.OK, null, null)));
            results.putAll(prepared.skipped());
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            var result = failed(failure, "Read", action);
            selected.forEach(location -> results.put(location, result));
        }
        return results;
    }

    private void checkNote(String note) {
        if (note != null && note.length() > config.ui().archiveNoteLimit())
            throw new IllegalArgumentException("Archive note exceeds " + config.ui().archiveNoteLimit() + " characters");
    }

    /** True when the UI may offer re-drive on {@code topic}. */
    static boolean canRedrive(DlqProperties config, AccessService.Snapshot check, String topic) {
        return refusal(REDRIVE, check, config.audit().topic(), topic, true) == null;
    }

    /** True when the UI may offer archive and unarchive on {@code topic}. */
    static boolean canArchive(DlqProperties config, AccessService.Snapshot check, String topic) {
        return refusal(ARCHIVE, check, config.audit().topic(), topic, true) == null;
    }

    private synchronized Map<Location, Result> execute(Action action, String topic, List<Location> selected,
                                                        boolean again, String user, String note) {
        if (user == null || user.isBlank()) throw new IllegalArgumentException("Missing user");
        var dlq = dlq(topic, selected);
        var results = attempt(action, dlq, selected, again, user, note, true);
        return results != null ? results : attempt(action, dlq, selected, again, user, note, false);
    }

    private DlqProperties.Dlq dlq(String topic, List<Location> selected) {
        if (selected.size() > config.ui().pageSize())
            throw new IllegalArgumentException("Selection exceeds the page size");
        if (selected.isEmpty() || new HashSet<>(selected).size() != selected.size())
            throw new IllegalArgumentException("Select distinct DLQ records");
        return config.dlq(topic);
    }

    /** One pass: fence, catch up, check, write. Null when fenced before commit and {@code retry}: run it again. */
    private Map<Location, Result> attempt(Action action, DlqProperties.Dlq dlq, List<Location> selected,
                                          boolean again, String user, String note, boolean retry) {
        String topic = dlq.topic();
        var results = new LinkedHashMap<Location, Result>();
        List<Selected> eligible = List.of();
        String operation = "Read";
        boolean retrying = false;
        try {
            // Fence every other writer with this transactional ID before reading the audit, so the
            // catch-up in prepare() sees each committed write and a stale writer can no longer commit.
            initializeProducer();
            var prepared = prepare(action, dlq, selected, again, true);
            results.putAll(prepared.skipped());
            eligible = prepared.eligible();
            if (!eligible.isEmpty()) {
                operation = "Write";
                var result = transact(action, eligible, user, note, prepared.generation());
                prepared.eligible().forEach(m -> results.put(m.message().location(), result));
            }
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            // Fenced before commit: nothing was written. Start over once with a fresh producer.
            if (retry && fenced(failure)) {
                retrying = true;
                log.info("{} producer fenced by another writer; retrying once", action);
                return null;
            }
            var failed = failed(failure, operation, action);
            for (var location : selected)
                // Any entry still held, expired or not: without a successful catch-up nothing released it.
                results.putIfAbsent(location, uncertain(topic, location, Instant.MIN) ? UNCERTAIN : failed);
        } finally {
            if (!retrying) {
                if (operation.equals("Write")) {
                    try {
                        audit.catchUp();
                    } catch (RuntimeException unavailable) {
                        // The reader marks itself unloaded. Preserve the actual transaction result.
                        log.warn("Audit refresh unavailable for {}", config.audit().topic());
                    }
                }
                var targets = action == REDRIVE ? eligible.stream().map(s -> s.message().source()).distinct().toList() : List.of();
                log.info("{} user={} count={} targets={} dlq={} offsets={} succeeded={}", action, user, selected.size(),
                        targets, topic, selected, results.values().stream().filter(r -> r.outcome() == Outcome.OK).count());
            }
        }
        return results;
    }

    /** Another producer with this transactional ID took over: directly, or wrapped by a send's future. */
    static boolean fenced(Throwable failure) {
        for (var cause = failure; cause != null; cause = cause.getCause())
            if (cause instanceof ProducerFencedException || cause instanceof InvalidProducerEpochException) return true;
        return false;
    }

    /**
     * The checks an action runs, shared by {@link #preview} and the action itself: the audit catch-up,
     * the access check, the exact read, each record's skip reason and, for a re-drive of records of
     * headers only, their originals. {@code write}: also require what writing needs.
     */
    private Preparation prepare(Action action, DlqProperties.Dlq dlq, List<Location> selected, boolean again,
                                boolean write) {
        String topic = dlq.topic();
        var cutoff = clock.instant();
        audit.catchUp();
        long generation = audit.generation();
        // A deadline that passed before this catch-up no longer blocks the record; only an action,
        // fenced and caught up, removes it.
        if (write) uncertainUntil.values().removeIf(deadline -> !deadline.isAfter(cutoff));
        var check = access.refresh();
        var refused = refusal(action, check, config.audit().topic(), topic, write);
        if (refused != null) throw refused;
        var records = browser.read(topic, selected);
        var skipped = new LinkedHashMap<Location, Result>();
        List<Selected> eligible = new ArrayList<>();
        var repeats = new ArrayList<Selected>();
        boolean checkRepeats = !write && action == REDRIVE;   // a preview reports repeats' originals
        for (var location : selected) {
            var message = records.get(location);
            var previous = audit.find(topic, location.partition(), location.offset());
            var skip = uncertain(topic, location, cutoff) ? UNCERTAIN : skip(action, check, topic, location, message, previous, again);
            if (skip != null) skipped.put(location, skip);
            if (skip == null || checkRepeats && skip.kind() == Kind.REPEAT && message.requiresOriginal()) {
                var chosen = new Selected(message, previous == null ? AuditRecord.initial(message) : previous, message.record());
                (skip == null ? eligible : repeats).add(chosen);
            }
        }
        // A record of headers only is re-driven from its original: without it, that record (a repeat
        // too) can't go; copies go as they are, in the selection order. A source topic that cannot be
        // read fails only its records.
        var needed = new ArrayList<DlqMessage>();
        for (var s : eligible) if (s.message().requiresOriginal()) needed.add(s.message());
        repeats.forEach(s -> needed.add(s.message()));
        if (action == REDRIVE && !needed.isEmpty()) {
            // A source topic that cannot be read keeps its failure's kind (permission, unreachable...):
            // the command line's exit code reports it.
            var unread = new HashMap<String, Kind>();
            var originals = browser.originals(needed, (source, failure) -> {
                log.warn("Cannot read originals from {} ({})", source, failure.getClass().getSimpleName());
                var cause = failed(failure, "Read", action);
                unread.put(source, cause.kind());
                return "Cannot read the original from " + source + ": " + cause.reason();
            });
            var kept = new ArrayList<Selected>();
            for (var s : eligible) {
                if (!s.message().requiresOriginal()) {
                    kept.add(s);
                    continue;
                }
                var original = originals.get(s.message().location());
                if (original.record() != null) kept.add(new Selected(s.message(), s.previous(), original.record()));
                else skipped.put(s.message().location(), unavailable(s.message(), original, unread));
            }
            for (var s : repeats) {
                var original = originals.get(s.message().location());
                if (original.record() == null) skipped.put(s.message().location(), unavailable(s.message(), original, unread));
            }
            eligible = kept;
        }
        // A background reload cleared the snapshot while these checks read it: they may have missed
        // an archive or a re-drive. Decide nothing on them.
        if (audit.generation() != generation)
            throw new Refused("The audit was reloaded during this action; retry", Kind.UNAVAILABLE);
        return new Preparation(skipped, eligible, generation);
    }

    /** Why {@code action} can't run on {@code topic} now, or null. */
    private static Refused refusal(Action action, AccessService.Snapshot check, String auditTopic, String topic,
                                   boolean write) {
        if (!check.ready() || check.failedAt() != null && (action == REDRIVE ||
                check.failedTopics().contains(auditTopic) || check.failedTopics().contains(topic)))
            return new Refused(check.incompleteReason(), Kind.UNREACHABLE);
        if (!check.permission(auditTopic).read()) return new Refused("No Read access to " + auditTopic, Kind.PERMISSION);
        if (write && !check.permission(auditTopic).write())
            return new Refused("No Write access to " + auditTopic, Kind.PERMISSION);
        if (!check.permission(topic).read()) return new Refused("No Read access to " + topic, Kind.PERMISSION);
        return null;
    }

    /** An earlier commit of this record had an unknown outcome that may still settle after {@code at}. */
    private boolean uncertain(String topic, Location location, Instant at) {
        var deadline = uncertainUntil.get(AuditRecord.id(topic, location.partition(), location.offset()));
        return deadline != null && deadline.isAfter(at);
    }

    private Result skip(Action action, AccessService.Snapshot check, String topic, Location location,
                        DlqMessage message, AuditRecord previous, boolean again) {
        if (message == null) {
            return skipped(Kind.UNAVAILABLE, check.availability(topic, location.partition(), location.offset())
                    == AccessService.Availability.EXPIRED ? "Expired from " + topic : "Record no longer available at requested offset");
        }
        boolean archived = previous != null && previous.archived();
        if (action == ARCHIVE) return archived ? skipped(Kind.INELIGIBLE, "Already archived") : null;
        if (action == UNARCHIVE) return archived ? null : skipped(Kind.INELIGIBLE, "Not archived");
        if (archived) return skipped(Kind.INELIGIBLE, Statuses.ARCHIVED_BLOCK);
        if (message.dlq().allowedTargets().isEmpty()) return skipped(Kind.INELIGIBLE, Statuses.REDRIVE_OFF);
        var state = check.status(message, previous != null && previous.redriven());
        if (state == AccessService.Status.READY || state == AccessService.Status.REDRIVEN && again) return null;
        // The UI's explanation of the status, so the page and the command line give the same reasons.
        return skipped(switch (state) {
            case REDRIVEN -> Kind.REPEAT;
            case NO_WRITE_ACCESS, NO_READ_ACCESS -> Kind.PERMISSION;
            case ORIGINAL_EXPIRED -> Kind.UNAVAILABLE;
            case CHECKING -> Kind.UNREACHABLE;
            case NO_WRITER, INVALID_HEADERS, NO_SOURCE, NOT_ALLOWED, TOPIC_MISSING, INVALID_SOURCE, READY -> Kind.INELIGIBLE;
        }, statuses.status(message, check, previous, state).detail());
    }

    private static Result skipped(Kind kind, String reason) { return new Result(Outcome.SKIPPED, reason, kind); }

    /**
     * A record whose original can't be used: skipped when it is gone or invalid, failed with the read
     * failure's kind when its source topic could not be read (the other topics' records still go).
     */
    private static Result unavailable(DlqMessage message, DlqBrowser.Original original, Map<String, Kind> unread) {
        var ref = message.sourceRef();
        var kind = ref == null ? null : unread.get(ref.topic());
        return kind == null ? skipped(Kind.UNAVAILABLE, original.unavailable())
                : new Result(Outcome.FAILED, original.unavailable(), kind);
    }

    private List<AuditRecord> sendCopies(List<Selected> eligible, String user, Instant now)
            throws ExecutionException, InterruptedException {
        var sends = eligible.stream().map(m -> producer.send(copy(m.message(), m.body(), now))).toList();
        var rows = new ArrayList<AuditRecord>();
        for (int i = 0; i < sends.size(); i++)
            rows.add(eligible.get(i).previous().withRedrive(sends.get(i).get(), eligible.get(i).body().key(), user, now));
        return rows;
    }

    /** {@code body}'s key, value and headers, without any DLQ header (every writer's), back to the source topic. */
    static ProducerRecord<byte[], byte[]> copy(DlqMessage message, ConsumerRecord<byte[], byte[]> body, Instant now) {
        var headers = new RecordHeaders();
        body.headers().forEach(h -> {
            if (!message.errorHeader(h.key())) headers.add(h);
        });
        return new ProducerRecord<>(message.source(), null, now.toEpochMilli(), body.key(), body.value(), headers);
    }

    private void initializeProducer() {
        if (initialized) return;
        if (producer == null) producer = producers.get();
        try {
            producer.initTransactions();
            initialized = true;
        } catch (RuntimeException failure) {
            close();
            throw failure;
        }
    }

    private Result transact(Action action, List<Selected> eligible, String user, String note, long generation)
            throws ExecutionException, InterruptedException {
        try {
            producer.beginTransaction();
            List<AuditRecord> rows;
            var offsets = new ArrayList<RecordMetadata>();
            try {
                var now = clock.instant();
                rows = action == REDRIVE ? sendCopies(eligible, user, now)
                        : eligible.stream().map(s -> s.previous().withArchive(action == ARCHIVE, user, now, note)).toList();
                var audits = new ArrayList<Future<RecordMetadata>>();
                for (var row : rows)
                    audits.add(producer.send(new ProducerRecord<>(config.audit().topic(), row.id().getBytes(UTF_8), row.json())));
                for (var sent : audits) offsets.add(sent.get());
            } catch (RuntimeException | ExecutionException | InterruptedException failure) {
                try {
                    producer.abortTransaction();
                } catch (RuntimeException abortFailure) {
                    failure.addSuppressed(abortFailure);
                }
                throw failure;
            }
            // Once commit starts, even a lost response (or a fencing) can mean the writes succeeded.
            audit.beginPublication();
            try {
                try {
                    producer.commitTransaction();
                } catch (Exception uncertain) {
                    close();
                    Instant deadline = clock.instant().plus(KafkaClients.transactionTimeout());
                    rows.forEach(row -> uncertainUntil.put(row.id(), deadline));
                    return new Result(Outcome.UNKNOWN, UNKNOWN_REASON, Kind.ERROR);
                }
                for (int i = 0; i < rows.size(); i++) {
                    var metadata = offsets.get(i);
                    audit.committed(rows.get(i), metadata.partition(), metadata.offset(), generation);
                }
            } finally {
                audit.endPublication();
            }
            return new Result(Outcome.OK, null, null);
        } catch (RuntimeException | ExecutionException | InterruptedException failure) {
            close();
            throw failure;
        }
    }

    @PreDestroy synchronized void close() {
        var old = producer;
        producer = null;
        initialized = false;
        if (old != null) {
            try {
                old.close(Duration.ofSeconds(1));
            } catch (RuntimeException failure) {
                log.warn("Could not close re-drive producer ({})", failure.getClass().getSimpleName());
            }
        }
    }

    /** The failure as the result of every record it stopped: what went wrong and its kind. */
    private Result failed(Exception failure, String operation, Action action) {
        if (fenced(failure)) return new Result(Outcome.FAILED, "Another graxa-dlq writer is active; retry", Kind.ERROR);
        Throwable root = failure;
        boolean timeout = false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            root = cause;
            timeout |= cause instanceof org.apache.kafka.common.errors.TimeoutException;
            if (cause instanceof Refused refused) return new Result(Outcome.FAILED, refused.getMessage(), refused.kind);
            if (cause instanceof TopicAuthorizationException denied) return new Result(Outcome.FAILED,
                    "No " + operation + " access to " + String.join(", ", denied.unauthorizedTopics()), Kind.PERMISSION);
            if (cause instanceof TransactionalIdAuthorizationException) return new Result(Outcome.FAILED,
                    "No Write access to transactional id " + config.transactionalId(), Kind.PERMISSION);
            if (cause instanceof ConfigException invalid) return new Result(Outcome.FAILED,
                    "Invalid Kafka client configuration: " + invalid.getMessage(), Kind.CONFIGURATION);
        }
        var kind = timeout ? Kind.UNREACHABLE : Kind.ERROR;
        if (root instanceof IllegalStateException) return new Result(Outcome.FAILED, root.getMessage(), kind);
        return new Result(Outcome.FAILED, action + " failed (" + root.getClass().getSimpleName() + ")", kind);
    }

}
