package io.graxa.dlq;

import com.vaadin.flow.component.Key;
import com.vaadin.flow.component.ShortcutRegistration;
import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.checkbox.Checkbox;
import com.vaadin.flow.component.details.Details;
import com.vaadin.flow.component.html.*;
import com.vaadin.flow.component.notification.Notification;
import org.apache.kafka.common.header.Header;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import static io.graxa.dlq.AccessService.Availability;

class MessageDrawer extends Div {
    final ShortcutRegistration escape;
    private final Div facts = new Div();
    private final Runnable renderSummary;

    void updateTimes() {
        facts.removeAll();
        renderSummary.run();
    }

    MessageDrawer(MainLayout app, DlqMessage message, AuditRecord audit, String topic, Availability availability) {
        addClassName("message-drawer");
        var close = new Button("Close", e -> app.closeDrawer());
        escape = close.addClickShortcut(Key.ESCAPE);
        var title = new Div(new H3("Message details"), close);
        title.addClassName("drawer-title");
        facts.addClassName("facts");
        add(title, new H4("Summary"), facts);
        renderSummary = () -> summary(app, message, audit);
        updateTimes();
        if (message == null) {
            add(MainLayout.banner(switch (availability) {
                case NO_ACCESS -> "No access to " + topic;
                case EXPIRED -> "This message is no longer in " + topic + " (expired by retention)";
                case AVAILABLE -> "No record remains at this offset in " + topic + ". Check retention; access is re-checked automatically.";
            }));
            return;
        }
        var check = app.access.snapshot();
        var status = app.status(message, check, audit);
        if (!status.selectable() && !message.dlq().allowedTargets().isEmpty()) add(MainLayout.banner(status.detail()));
        var drive = new Button("Re-drive this message", e -> app.confirm(List.of(message)));
        drive.setEnabled(status.selectable() && app.usable(check));
        drive.addClassName("primary");
        boolean archived = audit != null && audit.archived();
        var change = new Button(archived ? "Unarchive" : "Archive",
                e -> app.confirmArchive(List.of(message), !archived));
        change.setEnabled(app.canArchive(check, topic));
        var buttons = new Div(drive, change);
        buttons.addClassName("drawer-buttons");
        add(buttons);
        String error = message.errorMessage();
        if (error != null && error.equals(message.reason())) error = null;   // already shown as the Reason
        String trace = message.error("exception.stacktrace");
        if (error != null || trace != null) {
            add(new Hr(), new H4("Error"));
            if (error != null) add(new Pre(error));
            if (trace != null) add(new Details("Stack trace", new Pre(trace)));
        }
        add(new Hr(), new H4("Message"));
        content(message, app.config.ui());
        add(new Hr(), new H4("Headers"));
        for (String group : List.of("Error", "Re-drive", "Producer")) {
            var table = new Div();
            table.addClassName("headers");
            table.getElement().setAttribute("role", "table");
            table.getElement().setAttribute("aria-label", group + " headers");
            for (Header header : message.record().headers()) {
                String errors = message.dlq().errorHeaderPrefix();
                String section = errors != null && header.key().startsWith(errors)
                        || header.key().startsWith(message.dlq().sourceHeaderPrefix()) ? "Error"
                        : header.key().startsWith(message.dlq().redriveHeaderPrefix()) ? "Re-drive" : "Producer";
                if (section.equals(group)) {
                    String text = DlqMessage.text(header.value());
                    var name = new Span(header.key());
                    var content = new Pre(value(text));
                    var action = new Div(copy(text));
                    var row = new Div(name, content, action);
                    row.getElement().setAttribute("role", "row");
                    name.getElement().setAttribute("role", "rowheader");
                    content.getElement().setAttribute("role", "cell");
                    action.getElement().setAttribute("role", "cell");
                    table.add(row);
                }
            }
            if (table.getComponentCount() > 0) add(new Hr(), new H5(group), table);
        }
    }

    private void summary(MainLayout app, DlqMessage message, AuditRecord audit) {
        if (audit != null) {
            fact("Last action", audit.action() + " · " + audit.actionBy() + " · " + app.time(audit.actionAt()));
            if (audit.archived()) {
                fact("Archived", audit.archivedBy() + " · " + app.time(audit.archivedAt()));
                if (audit.archiveNote() != null) fact("Archive note", audit.archiveNote());
            }
        }
        if (audit != null && audit.redriven()) {
            fact("Last re-drive", audit.redrivenBy() + " · " + app.time(audit.redrivenAt()));
            fact("Re-driven copy", audit.targetTopic() + " · " + audit.targetPartition() + " · " + audit.targetOffset());
        }
        facts.add(new Span("Re-drives"), MainLayout.redrives(audit));
        if (message == null) {
            if (audit != null) {
                fact("Attempt", audit.attempt());
                fact("DLQ record", audit.id());
                fact("Key", audit.key());
                fact("Reason", audit.reason());
            }
            return;
        }
        fact("Attempt", message.attemptText());
        fact("DLQ record", message.id());
        fact("Failure time", app.time(Instant.ofEpochMilli(message.record().timestamp())));
        String original = message.redrive("original.timestamp");
        if (original == null) original = message.error("original.timestamp");
        if (original != null) {
            try { original = app.time(Instant.ofEpochMilli(Long.parseLong(original))); }
            catch (NumberFormatException ignored) { original = "Invalid timestamp"; }
        }
        fact("Original time", original);
        fact("Key", DlqMessage.text(message.record().key()));
        fact("Reason", message.reason());
        fact("Source", MessagesView.sourceLocation(message));
        fact("Group", message.sourceHeader("group"));
        fact("Deliveries", message.sourceHeader("delivery.count"));
        fact("Destination", message.error("target.topic"));
        facts.add(new Span("Status"), app.badges(app.status(message, app.access.snapshot(), audit), audit));
    }

    private static String value(Object value) { return Objects.toString(value, "-"); }
    private void fact(String name, Object value) { facts.add(new Span(name), new Span(value(value))); }

    private static Button copy(String text) {
        var button = new Button("Copy");
        if (text == null) button.setEnabled(false);
        else button.addClickListener(event -> button.getElement()
                .executeJs("return navigator.clipboard.writeText($0)", text)
                .then(ignored -> {}, error -> Notification.show("Clipboard unavailable. Select and copy the text manually.")));
        return button;
    }

    private void content(DlqMessage message, DlqProperties.Ui ui) {
        var formatted = MessageFormatter.format(message.record().value(), message.dlq().valueFormat(),
                ui.prettyPrintLimit().toBytes());
        var pretty = new Checkbox("Pretty");
        pretty.setValue(formatted.pretty() != null);
        pretty.setEnabled(formatted.pretty() != null);
        var code = new Pre();
        var show = new Button("Show all");
        Runnable render = () -> {
            String text = pretty.getValue() ? formatted.pretty() : formatted.raw();
            String preview = MessageFormatter.preview(text, ui.messageDisplayLimit().toBytes());
            code.setText(preview);
            show.setVisible(preview.length() < text.length());
        };
        pretty.addValueChangeListener(e -> render.run());
        show.addClickListener(e -> {
            code.setText(pretty.getValue() ? formatted.pretty() : formatted.raw());
            show.setVisible(false);
        });
        render.run();
        var actions = new Div(pretty, copy(formatted.raw()), show);
        actions.addClassName("actions");
        add(actions, new Span(formatted.note()), code);
    }
}
