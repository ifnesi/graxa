package io.graxa.dlq;

import com.vaadin.flow.component.checkbox.Checkbox;
import com.vaadin.flow.component.html.Paragraph;

import java.util.*;
import java.util.stream.Collectors;

class RedriveDialog extends ActionDialog {
    RedriveDialog(MainLayout app, List<DlqMessage> selected, RedriveService service, String user) {
        super("Re-drive");
        var check = app.access.snapshot();
        var blocked = new HashMap<DlqMessage.Location, String>();
        var repeats = new ArrayList<DlqMessage>();
        var summary = new Paragraph();
        var targets = new Paragraph();
        add(summary, targets);
        for (var m : selected) {
            var record = m.record();
            var audit = app.audit.find(record.topic(), record.partition(), record.offset());
            var status = app.status(m, check, audit);
            if (!status.selectable()) blocked.put(m.location(), status.label());
            else if (audit != null && audit.redriven()) repeats.add(m);
            String detail = status.selectable() ? " → " + m.source() : " · " + status.label();
            if (audit != null && audit.archived()) // blocked: the status says why, this says by whom
                detail = " · Archived by " + audit.archivedBy()
                        + (audit.archiveNote() == null ? "" : ": " + audit.archiveNote());
            if (status.selectable() && audit != null && audit.redriven()) detail += " · Already re-driven";
            add(new Paragraph(identify(m) + detail));
        }
        var again = new Checkbox("Re-drive again");
        if (!repeats.isEmpty()) {
            add(new Paragraph("Already re-driven · excluded unless checked"));
            add(again);
        }
        var skipped = new HashMap<>(blocked);
        var eligible = new ArrayList<DlqMessage>();
        Runnable update = () -> {
            skipped.clear();
            skipped.putAll(blocked);
            if (!again.getValue()) repeats.forEach(m -> skipped.put(m.location(), "Already re-driven"));
            eligible.clear();
            selected.stream().filter(m -> !skipped.containsKey(m.location())).forEach(eligible::add);
            var counts = new TreeMap<String, Integer>();
            skipped.values().forEach(reason -> counts.merge(reason, 1, Integer::sum));
            String reasons = counts.entrySet().stream().map(s -> s.getValue() + " " + s.getKey())
                    .collect(Collectors.joining(", "));
            int limit = app.config.ui().maxRedrive();
            summary.setText(eligible.size() + " of " + selected.size() + " will be re-driven"
                    + (skipped.isEmpty() ? "" : " · " + skipped.size() + " skipped: " + reasons)
                    + (eligible.size() > limit ? " · Maximum " + limit : ""));
            targets.setText(eligible.stream().map(DlqMessage::source).distinct().sorted().collect(Collectors.joining(", ")));
            confirm.setEnabled(!eligible.isEmpty() && eligible.size() <= limit);
        };
        again.addValueChangeListener(e -> update.run());
        update.run();
        confirm.addClickListener(e -> {
            var result = new HashMap<>(service.redrive(selected.getFirst().dlq().topic(),
                    eligible.stream().map(DlqMessage::location).toList(), again.getValue(), user));
            skipped.forEach((location, reason) -> result.put(location,
                    new RedriveService.Result(RedriveService.Outcome.SKIPPED, reason)));
            results(app, selected, result);
        });
    }
}
