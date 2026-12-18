package io.graxa.dlq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Archives DLQ messages that reached {@code dlqs[].auto-archive-attempts} so they stop being
 * re-driven in a loop. Only messages nobody has acted on yet are archived (no audit entry): a
 * message someone re-drove, archived or unarchived is left alone. Archiving goes through
 * {@link RedriveService#archive}, so it is audited, logged and checked like a person's action.
 */
@Service
class AutoArchiver {
    static final String USER = "graxa-dlq (auto-archive)";
    private static final Logger log = LoggerFactory.getLogger(AutoArchiver.class);

    private final DlqProperties config;
    private final DlqBrowser browser;
    private final AuditService audit;
    private final AccessService access;
    private final RedriveService redrive;
    /** Per DLQ: partition -> next offset to examine. In memory: a restart re-reads from the earliest offset. */
    private final Map<String, Map<Integer, Long>> positions = new HashMap<>();

    AutoArchiver(DlqProperties config, DlqBrowser browser, AuditService audit, AccessService access,
                 RedriveService redrive) {
        this.config = config;
        this.browser = browser;
        this.audit = audit;
        this.access = access;
        this.redrive = redrive;
    }

    // graxa-dlq.auto-archive.interval (default 1m): a message can wait up to one interval to be archived.
    @Scheduled(initialDelayString = DlqProperties.AutoArchive.INTERVAL_PROPERTY,
               fixedDelayString = DlqProperties.AutoArchive.INTERVAL_PROPERTY)
    void scheduled() {
        for (var dlq : config.dlqs()) {
            if (!dlq.autoArchives()) continue;
            try {
                int archived = sweep(dlq);
                if (archived > 0) log.info("Auto-archive dlq={} archived={} limit={}", dlq.topic(), archived, dlq.autoArchiveAttempts());
            } catch (RuntimeException failure) {
                log.warn("Auto-archive dlq={} paused: {}", dlq.topic(), failure.toString());
            }
        }
    }

    /** The location of a record to archive: at the attempt limit and nobody acted on it; otherwise null. */
    DlqMessage.Location due(DlqProperties.Dlq dlq, DlqMessage message) {
        Integer attempt = message.attempt();
        if (attempt == null || attempt < dlq.autoArchiveAttempts()) return null;
        var record = message.record();
        return audit.find(dlq.topic(), record.partition(), record.offset()) == null ? message.location() : null;
    }

    /** One pass over new records of this DLQ; returns how many were archived. */
    synchronized int sweep(DlqProperties.Dlq dlq) {
        var check = access.snapshot();
        String topic = dlq.topic();
        if (!check.ready() || !check.permission(topic).read() || !check.auditUsable(config.audit().topic())
                || check.failedTopics().contains(topic)) return 0;
        int batchSize = Math.max(1, Math.min(config.ui().pageSize(), config.ui().maxRedrive()));
        // One scan batch per pass: the scheduler thread is shared with the access check.
        int archived = 0;
        // "Nobody acted on it" and Attempt both need the whole audit trail, for the whole scan.
        long generation = audit.generation();
        if (!audit.loaded()) return 0;
        // Only the locations of due, untouched records are held: neither a large DLQ nor the records
        // archived before a restart (read again from the earliest offset) can fill the heap.
        var batch = browser.scanFrom(topic, positions.getOrDefault(topic, Map.of()), config.ui().scanLimit(),
                message -> due(dlq, message));
        // Reloaded during the scan: attempts read meanwhile may be too low. Retry from the same position.
        if (!audit.loaded() || audit.generation() != generation) return 0;
        var due = batch.messages();
        for (int i = 0; i < due.size(); i += batchSize) {
            var chunk = due.subList(i, Math.min(i + batchSize, due.size()));
            var results = redrive.archiveUntouched(topic, List.copyOf(chunk), USER,
                    "Auto-archived: attempt reached " + dlq.autoArchiveAttempts());
            for (var result : results.values()) {
                if (result.outcome() == RedriveService.Outcome.OK) archived++;
                else if (result.outcome() != RedriveService.Outcome.SKIPPED
                        || RedriveService.UNKNOWN_REASON.equals(result.reason()))
                    // Keep the position: the next pass retries; archived ones are skipped then.
                    throw new IllegalStateException(result.outcome() + ": " + result.reason());
            }
        }
        positions.put(topic, batch.next());
        return archived;
    }
}
