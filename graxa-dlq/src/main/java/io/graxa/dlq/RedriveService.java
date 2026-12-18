package io.graxa.dlq;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TransactionalIdAuthorizationException;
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
    record Result(Outcome outcome, String reason) {}
    private record Selected(DlqMessage message, AuditRecord previous) {}

    private static final Logger log = LoggerFactory.getLogger(RedriveService.class);
    private final DlqProperties config;
    private final AuditService audit;
    private final AccessService access;
    private final DlqBrowser browser;
    private final Clock clock;
    private final Supplier<Producer<byte[], byte[]>> producers;
    private Producer<byte[], byte[]> producer;
    private boolean initialized;
    static final String UNKNOWN_REASON = "Outcome unknown, check History";
    private final Map<String, Instant> uncertainUntil = new HashMap<>();

    @Autowired RedriveService(DlqProperties config, AuditService audit, AccessService access,
                              DlqBrowser browser, Clock clock) {
        this(config, audit, access, browser, clock, () -> KafkaClients.producer(config));
    }

    RedriveService(DlqProperties config, AuditService audit, AccessService access, DlqBrowser browser,
                   Clock clock, Supplier<Producer<byte[], byte[]>> producers) {
        this.config = config;
        this.audit = audit;
        this.access = access;
        this.browser = browser;
        this.clock = clock;
        this.producers = producers;
        producer = producers.get();
    }

    Map<Location, Result> redrive(String topic, List<Location> selected, boolean again, String user) {
        return execute(REDRIVE, topic, selected, again, false, user, null);
    }

    Map<Location, Result> archive(String topic, List<Location> selected, boolean archive, String user, String note) {
        if (note != null && note.length() > config.ui().archiveNoteLimit())
            throw new IllegalArgumentException("Archive note exceeds " + config.ui().archiveNoteLimit() + " characters");
        return execute(archive ? ARCHIVE : UNARCHIVE, topic, selected, false, false, user, note);
    }

    /** Auto-archive: archives only records with no audit entry, checked again here, after catching up. */
    static final String ACTED_ON = "Someone acted on it since the sweep looked";

    Map<Location, Result> archiveUntouched(String topic, List<Location> selected, String user, String note) {
        return execute(ARCHIVE, topic, selected, false, true, user, note);
    }

    private synchronized Map<Location, Result> execute(Action action, String topic, List<Location> selected,
                                                        boolean again, boolean untouchedOnly, String user, String note) {
        if (user == null || user.isBlank()) throw new IllegalArgumentException("Missing user");
        if (selected.size() > config.ui().maxRedrive() || selected.size() > config.ui().pageSize())
            throw new IllegalArgumentException("Selection exceeds the configured action or page limit");
        if (selected.isEmpty() || new HashSet<>(selected).size() != selected.size())
            throw new IllegalArgumentException("Select distinct DLQ records");
        if (config.dlqs().stream().noneMatch(d -> d.topic().equals(topic)))
            throw new IllegalArgumentException("Unconfigured DLQ");

        var results = new LinkedHashMap<Location, Result>();
        var eligible = new ArrayList<Selected>();
        String operation = "Read";
        String auditTopic = config.audit().topic();
        try {
            // Fence the previous producer before sampling committed audit offsets.
            // Only release deadlines that had passed before this successful catch-up.
            var cutoff = clock.instant();
            if (uncertainUntil.values().stream().anyMatch(deadline -> !deadline.isAfter(cutoff)))
                initializeProducer();
            audit.catchUp();
            uncertainUntil.values().removeIf(deadline -> !deadline.isAfter(cutoff));
            var check = access.refresh();
            if (!check.ready() || check.failedAt() != null && (action == REDRIVE ||
                    check.failedTopics().contains(auditTopic) || check.failedTopics().contains(topic)))
                throw new IllegalStateException(check.incompleteReason());
            if (!check.auditUsable(auditTopic))
                throw new IllegalStateException("No " + (check.permission(auditTopic).read() ? "Write" : "Read")
                        + " access to " + auditTopic);
            if (!check.permission(topic).read()) throw new IllegalStateException("No Read access to " + topic);
            var records = browser.read(topic, selected);
            for (var location : selected) {
                if (uncertainUntil.containsKey(AuditRecord.id(topic, location.partition(), location.offset()))) {
                    results.put(location, new Result(Outcome.SKIPPED, UNKNOWN_REASON));
                    continue;
                }
                var message = records.get(location);
                var previous = audit.find(topic, location.partition(), location.offset());
                String reason = untouchedOnly && previous != null ? ACTED_ON
                        : skipReason(action, check, topic, location, message, previous, again);
                if (reason == null) eligible.add(new Selected(message, previous == null ? AuditRecord.initial(message) : previous));
                else results.put(location, new Result(Outcome.SKIPPED, reason));
            }
            if (!eligible.isEmpty()) {
                operation = "Write";
                var result = transact(action, eligible, user, note);
                eligible.forEach(m -> results.put(m.message().location(), result));
            }
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            String error = describe(failure, operation, action);
            for (var location : selected) {
                boolean blocked = uncertainUntil.containsKey(AuditRecord.id(topic, location.partition(), location.offset()));
                results.putIfAbsent(location, blocked ? new Result(Outcome.SKIPPED, UNKNOWN_REASON)
                        : new Result(Outcome.FAILED, error));
            }
        } finally {
            if (operation.equals("Write")) {
                try {
                    audit.catchUp();
                } catch (RuntimeException unavailable) {
                    // The reader marks itself unloaded. Preserve the actual transaction result.
                    log.warn("Audit refresh unavailable for {}", auditTopic);
                }
            }
            var targets = action == REDRIVE ? eligible.stream().map(s -> s.message().source()).distinct().toList() : List.of();
            log.info("{} user={} count={} targets={} dlq={} offsets={} succeeded={}", action, user, selected.size(),
                    targets, topic, selected, results.values().stream().filter(r -> r.outcome() == Outcome.OK).count());
        }
        return results;
    }

    private String skipReason(Action action, AccessService.Snapshot check, String topic, Location location,
                              DlqMessage message, AuditRecord previous, boolean again) {
        if (message == null) {
            return check.availability(topic, location.partition(), location.offset()) == AccessService.Availability.EXPIRED
                    ? "Expired from " + topic : "Record no longer available at requested offset";
        }
        boolean archived = previous != null && previous.archived();
        if (action == ARCHIVE) return archived ? "Already archived" : null;
        if (action == UNARCHIVE) return archived ? null : "Not archived";
        if (archived) return MainLayout.ARCHIVED_BLOCK;
        String reason = switch (check.status(message.dlq(), message.source(), previous != null && previous.redriven())) {
            case READY -> null;
            case REDRIVEN -> again ? null : "Already re-driven by " + previous.redrivenBy() + " at " + previous.redrivenAt();
            case NO_SOURCE -> message.noSourceReason();
            case NOT_ALLOWED -> "Not in the allow-list: " + message.source();
            case TOPIC_MISSING -> "Topic " + message.source() + " doesn't exist";
            case NO_WRITE_ACCESS -> "no write access to " + message.source() + " (changed since the page was loaded)";
            case CHECKING -> check.incompleteReason();
        };
        if (reason != null) return reason;
        try {
            RedriveHeaders.nextCount(message);
            return null;
        } catch (NumberFormatException | ArithmeticException invalid) {
            return "Invalid " + message.dlq().redriveHeaderPrefix() + "count header";
        }
    }

    private List<AuditRecord> sendCopies(List<Selected> eligible, String user, Instant now)
            throws ExecutionException, InterruptedException {
        var copies = eligible.stream().map(m -> RedriveHeaders.build(m.message(), user, now)).toList();
        var sends = copies.stream().map(copy -> producer.send(copy.target())).toList();
        var rows = new ArrayList<AuditRecord>();
        for (int i = 0; i < sends.size(); i++) {
            var metadata = sends.get(i).get();
            rows.add(eligible.get(i).previous().withRedrive(metadata, copies.get(i).count(), user, now));
        }
        return rows;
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

    private Result transact(Action action, List<Selected> eligible, String user, String note)
            throws ExecutionException, InterruptedException {
        try {
            initializeProducer();
            producer.beginTransaction();
            List<AuditRecord> rows;
            var offsets = new ArrayList<RecordMetadata>();
            try {
                var now = clock.instant();
                rows = action == REDRIVE ? sendCopies(eligible, user, now)
                        : eligible.stream().map(s -> s.previous().withArchive(action == ARCHIVE, user, now, note, s.message().attempt())).toList();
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
            // Once commit starts, even a lost response can mean the writes succeeded.
            try {
                producer.commitTransaction();
            } catch (Exception uncertain) {
                close();
                Instant deadline = clock.instant().plus(KafkaClients.transactionTimeout());
                rows.forEach(row -> uncertainUntil.put(row.id(), deadline));
                return new Result(Outcome.UNKNOWN, UNKNOWN_REASON);
            }
            for (int i = 0; i < rows.size(); i++) {
                var metadata = offsets.get(i);
                audit.committed(rows.get(i), metadata.partition(), metadata.offset());
            }
            return new Result(Outcome.OK, null);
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

    private String describe(Exception failure, String operation, Action action) {
        Throwable cause = failure;
        while (cause.getCause() != null && !(cause instanceof TopicAuthorizationException)
                && !(cause instanceof TransactionalIdAuthorizationException)) cause = cause.getCause();
        if (cause instanceof TopicAuthorizationException denied)
            return "No " + operation + " access to " + String.join(", ", denied.unauthorizedTopics());
        if (cause instanceof TransactionalIdAuthorizationException)
            return "No Write access to transactional id " + config.transactionalId();
        if (cause instanceof IllegalStateException) return cause.getMessage();
        return action + " failed (" + cause.getClass().getSimpleName() + ")";
    }
}
