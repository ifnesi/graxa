package io.graxa.dlq;

import com.vaadin.flow.component.Key;
import com.vaadin.flow.component.ShortcutRegistration;
import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.checkbox.Checkbox;
import com.vaadin.flow.component.details.Details;
import com.vaadin.flow.component.html.*;
import com.vaadin.flow.component.notification.Notification;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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

    /** {@code found}: for a record of headers only, its original read from the source topic, or why not (null: not read). */
    MessageDrawer(MainLayout app, DlqMessage message, AuditRecord audit, String topic, Availability availability,
                  DlqBrowser.Original found) {
        var original = found == null ? null : found.record();
        addClassName("message-drawer");
        var close = new Button("Close", e -> app.closeDrawer());
        escape = close.addClickShortcut(Key.ESCAPE);
        var title = new Div(new H3("Message details"), close);
        title.addClassName("drawer-title");
        facts.addClassName("facts");
        add(title, new H4("Summary"), facts);
        renderSummary = () -> summary(app, message, audit, original);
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
        var status = app.statuses.status(message, check, audit);
        if (!status.selectable() && !message.dlq().allowedTargets().isEmpty()) add(MainLayout.banner(status.detail()));
        var drive = new Button("Re-drive this message", e -> app.confirm(List.of(message)));
        boolean headersOnly = message.requiresOriginal();
        drive.setEnabled(status.selectable() && RedriveService.canRedrive(app.config, check, topic)
                && (original != null || !headersOnly));
        drive.addClassName("primary");
        boolean archived = audit != null && audit.archived();
        var change = new Button(archived ? "Unarchive" : "Archive",
                e -> app.confirmArchive(List.of(message), !archived));
        change.setEnabled(RedriveService.canArchive(app.config, check, topic));
        var buttons = new Div(drive, change);
        buttons.addClassName("drawer-buttons");
        add(buttons);
        String error = message.errorMessage();
        if (error != null && error.equals(message.reason())) error = null;   // already shown as the Reason
        String trace = message.stackTrace();
        if (error != null || trace != null) {
            add(new Hr(), new H4("Error"));
            if (error != null) add(new Pre(error));
            if (trace != null) add(new Details("Stack trace", new Pre(trace)));
        }
        add(new Hr(), new H4("Message"));
        var body = headersOnly ? original : message.record();
        if (headersOnly) add(new Span(original != null ? "Original from " + message.sourceRef()
                : found != null ? found.unavailable() : check.originalUnreadable(message)));
        if (body != null) content(body.value(), message.dlq().valueFormat(), app.config.ui());
        add(new Hr(), new H4("Headers"));
        for (String group : List.of("Error", "Producer")) {
            var table = new Div();
            table.addClassName("headers");
            table.getElement().setAttribute("role", "table");
            table.getElement().setAttribute("aria-label", group + " headers");
            // The original's own headers, which a re-drive sends; a DLQ record of headers only lacks them.
            var headers = group.equals("Producer") && original != null ? original.headers() : message.record().headers();
            for (Header header : headers) {
                String section = message.errorHeader(header.key()) ? "Error" : "Producer";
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

    private void summary(MainLayout app, DlqMessage message, AuditRecord audit, ConsumerRecord<byte[], byte[]> original) {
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
                fact("DLQ record", audit.id());
                fact("Key", audit.key());
                fact("Reason", audit.reason());
            }
            return;
        }
        fact("DLQ record", message.id());
        fact("Failure time", app.time(Instant.ofEpochMilli(message.record().timestamp())));
        String time = message.originalTimeText();
        if (original != null) time = app.time(Instant.ofEpochMilli(original.timestamp()));
        else if (time != null) {
            try { time = app.time(Instant.ofEpochMilli(Long.parseLong(time))); }
            catch (NumberFormatException ignored) { time = "Invalid timestamp"; }
        }
        fact("Original time", time);
        fact("Key", DlqMessage.text((original != null ? original : message.record()).key()));
        fact("Writer", message.writer());
        fact("Reason", message.reason());
        fact("Source", message.sourceLocation());
        fact("Group", message.sourceHeader("group"));
        fact("Deliveries", message.sourceHeader("delivery.count"));
        fact("Destination", message.destination());
        facts.add(new Span("Status"), app.badges(app.statuses.status(message, app.access.snapshot(), audit), audit));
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

    private void content(byte[] value, DlqProperties.ValueFormat format, DlqProperties.Ui ui) {
        var formatted = MessageFormatter.format(value, format, ui.prettyPrintLimit().toBytes());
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
