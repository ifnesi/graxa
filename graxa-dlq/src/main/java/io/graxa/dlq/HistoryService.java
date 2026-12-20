package io.graxa.dlq;

import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;

import static io.graxa.dlq.AccessService.Availability;

@Service
class HistoryService {
    record Row(AuditRecord record, Availability dlqRecord, Availability copy) {}

    /** One page of rows and how many entries match in all. */
    record Result(List<Row> rows, int total) {}

    private final AuditService audit;
    private final AccessService access;
    private final DlqProperties config;

    HistoryService(AuditService audit, AccessService access, DlqProperties config) {
        this.audit = audit;
        this.access = access;
        this.config = config;
    }

    private static boolean contains(String value, String filter) {
        return filter == null || filter.isEmpty()
                || value != null && value.toLowerCase(Locale.ROOT).contains(filter.toLowerCase(Locale.ROOT));
    }

    Result page(String topic, Instant from, Instant to, String user, String target, AuditRecord.Action action, int page) {
        var dlq = config.dlq(topic);
        int size = config.ui().pageSize();
        var snapshot = access.snapshot();
        var matching = matching(topic, from, to, user, target, action);
        return new Result(matching.stream().skip((long) page * size).limit(size)
                .map(r -> new Row(r, snapshot.availability(topic, r.dlqPartition(), r.dlqOffset()),
                        !r.redriven() ? null : dlq.allowedTargets().contains(r.targetTopic())
                                ? snapshot.availability(r.targetTopic(), r.targetPartition(), r.targetOffset())
                                : Availability.NO_ACCESS))
                .toList(), matching.size());
    }

    /** The latest action on each record of {@code topic} that matches the filters, newest first. */
    List<AuditRecord> matching(String topic, Instant from, Instant to, String user, String target, AuditRecord.Action action) {
        return audit.records().stream()
                .filter(r -> r.dlqTopic().equals(topic))
                .filter(r -> !r.actionAt().isBefore(from) && !r.actionAt().isAfter(to))
                .filter(r -> contains(r.actionBy(), user))
                .filter(r -> action == null || r.action() == action)
                .filter(r -> contains(r.targetTopic(), target))
                .sorted(Comparator.comparing(AuditRecord::actionAt).reversed().thenComparing(AuditRecord::id))
                .toList();
    }
}
