package io.graxa.dlq;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/** A DLQ record's status labels, without Vaadin: the UI shows them as badges, the command line as text. */
final class Statuses {
    record Status(String label, String tone, String detail, boolean selectable) {}

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSS");

    static final String REDRIVE_OFF = "Re-drive is off: no target topics are configured for this DLQ";
    static final String ARCHIVED_BLOCK = "Archived: unarchive it before re-driving";

    /** How the page and the command line show a time, in {@code zone}; "-" for none. */
    static String time(Instant value, ZoneId zone) {
        return value == null ? "-" : TIME.withZone(zone).format(value);
    }

    /** The labels as one text: "Re-driven, Archived". */
    static String text(List<Status> labels) {
        return String.join(", ", labels.stream().map(Status::label).toList());
    }

    /** Who needs the ACLs the hints ask for: the web app's principal. The CLI names its caller. */
    static final String APP = "the app's Kafka principal";

    private final String principal;
    private final Function<Instant, String> time;

    /** {@code principal} is named in ACL hints; {@code time} formats the instants in the details. */
    Statuses(String principal, Function<Instant, String> time) {
        this.principal = principal;
        this.time = time;
    }

    Status status(DlqMessage message, AccessService.Snapshot check, AuditRecord previous) {
        if (message.dlq().allowedTargets().isEmpty()) {
            if (previous == null || !previous.archived() && !previous.redriven())
                return new Status("Pending", "pending", "Pending", false);
            return new Status("", "muted", REDRIVE_OFF, false);
        }
        if (previous != null && previous.archived())
            return new Status("Archived", "muted", ARCHIVED_BLOCK, false);
        return status(message, check, previous, check.status(message, previous != null && previous.redriven()));
    }

    /** {@link #status} of a record neither archived nor on a DLQ without targets, its access {@code state} known. */
    Status status(DlqMessage message, AccessService.Snapshot check, AuditRecord previous, AccessService.Status state) {
        String source = message.source();
        return switch (state) {
            case READY -> new Status("Pending", "pending", "Pending", true);
            case REDRIVEN -> redriven(previous);
            case CHECKING -> new Status("Checking", "muted", check.incompleteReason(time.apply(check.failedAt())), false);
            case NO_WRITER -> new Status(message.writer() == DlqMessage.Writer.AMBIGUOUS ? "Several DLQ writers"
                    : "No DLQ headers", "error", message.noSourceReason(), false);
            case INVALID_HEADERS -> new Status("Invalid DLQ headers", "error", message.invalidHeaders(), false);
            case NO_SOURCE -> new Status("Unknown source", "error", message.noSourceReason(), false);
            case NOT_ALLOWED -> new Status("Not allowed", "warn",
                    "Not in the allow-list: ask an admin to add " + source + " to the graxa-dlq config", false);
            case TOPIC_MISSING -> new Status("Topic missing", "warn", "Topic " + source + " doesn't exist", false);
            case NO_WRITE_ACCESS -> new Status("No write access", "error", "No write access to " + source
                    + ": ask an admin for a Write ACL for " + principal, false);
            case INVALID_SOURCE -> new Status("Invalid source", "error", check.originalUnreadable(message), false);
            case NO_READ_ACCESS -> new Status("No read access", "error", check.originalUnreadable(message), false);
            case ORIGINAL_EXPIRED -> new Status("Original expired", "warn", check.originalUnreadable(message), false);
        };
    }

    /** The labels to show, in order: the status unless archived, Re-driven when the status hides it, Archived. */
    List<Status> labels(Status status, AuditRecord previous) {
        var labels = new ArrayList<Status>();
        boolean archived = previous != null && previous.archived();
        if (!status.label().isEmpty() && !archived) labels.add(status);
        if (previous != null && previous.redriven() && !status.selectable()) labels.add(redriven(previous));
        if (archived) labels.add(new Status("Archived", "muted", "Archived by " + previous.archivedBy() + " at "
                + time.apply(previous.archivedAt()) + (previous.archiveNote() == null ? "" : " · " + previous.archiveNote()), false));
        return labels;
    }

    private Status redriven(AuditRecord row) {
        return new Status("Re-driven", "ok", "Re-driven by " + row.redrivenBy() + " at " + time.apply(row.redrivenAt()), true);
    }
}
