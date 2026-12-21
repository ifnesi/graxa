package io.graxa.dlq;

import com.vaadin.flow.component.checkbox.Checkbox;
import com.vaadin.flow.component.html.Paragraph;

import java.util.*;
import java.util.stream.Collectors;

import static io.graxa.dlq.RedriveService.Kind.REPEAT;
import static io.graxa.dlq.RedriveService.Outcome.FAILED;
import static io.graxa.dlq.RedriveService.Outcome.OK;

/** Confirms a re-drive: the service's preview says which records go, which are skipped and why. */
class RedriveDialog extends ActionDialog {
    RedriveDialog(MainLayout app, List<DlqMessage> selected, RedriveService service, String user) {
        super("Re-drive", "Re-driven", selected);
        String topic = selected.getFirst().dlq().topic();
        var preview = service.preview(AuditRecord.Action.REDRIVE, topic,
                selected.stream().map(DlqMessage::location).toList(), false, null);
        var summary = new Paragraph();
        var targets = new Paragraph();
        top.add(summary, targets);
        column("Destination", m -> {
            var result = preview.get(m.location());
            return result.outcome() == OK || result.kind() == REPEAT ? m.source() : null;
        });
        column("Status", m -> {
            var result = preview.get(m.location());
            var record = m.record();
            var audit = app.audit.find(record.topic(), record.partition(), record.offset());
            return result.outcome() == OK ? "Ready"
                    : result.kind() == REPEAT ? "Already re-driven"
                    : result.outcome() == FAILED ? "Failed: " + result.reason()
                    : audit != null && audit.archived() // the reason says why, this says by whom
                    ? "Archived by " + audit.archivedBy() + (audit.archiveNote() == null ? "" : ": " + audit.archiveNote())
                    : result.reason();
        });
        var again = new Checkbox("Re-drive again");
        if (preview.values().stream().anyMatch(r -> r.kind() == REPEAT)) {
            top.add(new Paragraph("Already re-driven · excluded unless checked"));
            top.add(again);
        }
        var eligible = new ArrayList<DlqMessage>();
        Runnable update = () -> {
            eligible.clear();
            var skipped = new TreeMap<String, Integer>();
            int failed = 0;
            for (var m : selected) {
                var result = preview.get(m.location());
                if (result.outcome() == OK || again.getValue() && result.kind() == REPEAT) eligible.add(m);
                else if (result.outcome() == FAILED) failed++;
                else skipped.merge(result.kind() == REPEAT ? "Already re-driven" : result.reason(), 1, Integer::sum);
            }
            int skips = skipped.values().stream().mapToInt(Integer::intValue).sum();
            summary.setText(eligible.size() + " of " + selected.size() + " will be re-driven"
                    + (skips == 0 ? "" : " · " + skips + " skipped: " + skipped.entrySet().stream()
                            .map(s -> s.getValue() + " " + s.getKey()).collect(Collectors.joining(", ")))
                    + (failed == 0 ? "" : " · " + failed + " failed"));
            targets.setText(eligible.stream().map(DlqMessage::source).distinct().sorted().collect(Collectors.joining(", ")));
            confirm.setEnabled(!eligible.isEmpty());
        };
        again.addValueChangeListener(e -> update.run());
        update.run();
        confirm.addClickListener(e -> {
            var result = new HashMap<>(preview);
            result.putAll(service.redrive(topic, eligible.stream().map(DlqMessage::location).toList(), again.getValue(), user));
            results(app, result);
        });
    }
}
