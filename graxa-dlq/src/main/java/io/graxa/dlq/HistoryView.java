package io.graxa.dlq;

import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.grid.Grid;
import com.vaadin.flow.component.combobox.ComboBox;
import com.vaadin.flow.component.html.Span;

import java.util.Comparator;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

import static io.graxa.dlq.AccessService.Availability;
import static io.graxa.dlq.HistoryService.Row;

class HistoryView extends TopicView {
    private final HistoryFilter user;
    private final HistoryFilter target;
    private final ComboBox<AuditRecord.Action> action = new ComboBox<>("Action");
    private int page;

    HistoryView(MainLayout app, DlqProperties.Dlq dlq) {
        super(app, dlq, Preferences.HISTORY_SORT);
        action.setItems(AuditRecord.Action.values());
        action.setPlaceholder("All");
        action.setClearButtonVisible(true);
        action.addValueChangeListener(e -> runSearch());
        user = new HistoryFilter("User");
        target = new HistoryFilter("Target topic");
        filters.add(action, user, target, refresh);
    }

    private final class HistoryFilter extends ComboBox<String> {
        private final Set<String> choices = new TreeSet<>();
        private String query;

        HistoryFilter(String label) {
            super(label);
            setItems(choices);
            setAllowCustomValue(true);
            setClearButtonVisible(true);
            addCustomValueSetListener(e -> setValue(e.getDetail()));
            addValueChangeListener(e -> search(e.getValue()));
            // A selection can arrive before a debounced input event. Cancel the pending
            // text in the browser so it cannot overwrite the selected value later.
            getElement().addEventListener("history-search", event ->
                    search(event.getEventData().get("event.detail").asString())).addEventDataPath("event.detail");
            getElement().executeJs("""
                    let timer;
                    const cancel = () => clearTimeout(timer);
                    this.addEventListener('change', cancel);
                    this.addEventListener('custom-value-set', cancel);
                    this.addEventListener('input', event => {
                        cancel();
                        const value = event.target.value;
                        timer = setTimeout(() => {
                            if (this.isConnected && this.inputElement.value === value)
                                this.dispatchEvent(new CustomEvent('history-search', {detail: value}));
                        }, $0);
                    });
                    """, app.config.ui().searchDebounceMs());
        }

        void search(String value) {
            String next = value == null || value.isEmpty() ? null : value;
            if (!Objects.equals(query, next)) {
                query = next;
                runSearch();
            }
        }

        void suggest(Set<String> values) {
            if (choices.equals(values)) return;
            choices.clear();
            choices.addAll(values);
            getDataProvider().refreshAll();
        }
    }

    private void refreshChoices() {
        var users = new TreeSet<String>();
        var targets = new TreeSet<String>();
        for (var record : app.audit.records()) {
            if (!dlq.topic().equals(record.dlqTopic())) continue;
            if (record.actionBy() != null && !record.actionBy().isBlank()) users.add(record.actionBy());
            if (record.targetTopic() != null && !record.targetTopic().isBlank()) targets.add(record.targetTopic());
        }
        user.suggest(users);
        target.suggest(targets);
    }

    @Override void reset() { page = 0; }

    @Override boolean idle() { return page == 0; }

    @Override void display(AccessService.Snapshot check, long request, boolean redraw) {
        refreshChoices();
        var rows = app.history.page(dlq.topic(), from(), to(), user.query, target.query, action.getValue(), page);
        if (!current(request)) return;
        var grid = new Grid<Row>();
        grid.setSizeFull();
        grid.addClassName("history-grid");
        grid.setSelectionMode(Grid.SelectionMode.NONE);
        grid.addColumn(r -> app.time(r.record().actionAt())).setKey("actionTime").setHeader("Time")
                .setComparator(r -> r.record().actionAt());
        grid.addColumn(r -> r.record().action().toString()).setKey("action").setHeader("Action");
        grid.addColumn(r -> r.record().actionBy()).setKey("actor").setHeader("By");
        grid.addColumn(r -> r.record().key()).setKey("key").setHeader("Key");
        grid.addColumn(r -> r.record().reason()).setKey("reason").setHeader("Reason");
        grid.addComponentColumn(r -> MainLayout.redrives(r.record())).setKey("count").setHeader("Re-drives")
                .setComparator(r -> r.record().redrives());
        grid.addColumn(r -> Objects.toString(r.record().attempt(), "-")).setKey("attempt").setHeader("Attempt")
                .setComparator(Comparator.comparing(r -> r.record().attempt(), Comparator.nullsLast(Integer::compareTo)));
        grid.addColumn(r -> r.record().dlqPartition() + " · " + r.record().dlqOffset()).setKey("dlqPosition").setHeader("DLQ partition · offset")
                .setComparator(Comparator.comparingInt((Row r) -> r.record().dlqPartition())
                        .thenComparingLong(r -> r.record().dlqOffset()));
        grid.addColumn(r -> !r.record().redriven() ? "-" : r.record().targetTopic() + " · " + r.record().targetPartition() + " · "
                + r.record().targetOffset()).setKey("targetPosition").setHeader("Target · partition · offset")
                .setComparator(Comparator.comparing((Row r) -> r.record().targetTopic(), Comparator.nullsLast(String::compareTo))
                        .thenComparing(r -> r.record().targetPartition(), Comparator.nullsLast(Integer::compareTo))
                        .thenComparing(r -> r.record().targetOffset(), Comparator.nullsLast(Long::compareTo)));
        grid.addComponentColumn(r -> badge(r.dlqRecord(), dlq.topic(), true)).setKey("dlqAvailability").setHeader("DLQ record")
                .setComparator(Row::dlqRecord);
        grid.addComponentColumn(r -> badge(r.copy(), r.record().targetTopic(), false)).setKey("copyAvailability").setHeader("Re-driven copy")
                .setComparator(Comparator.comparing(Row::copy, Comparator.nullsLast(Comparator.naturalOrder())));
        grid.setItems(rows);
        sortableHeaders(grid);
        grid.addItemClickListener(e -> {
            var record = e.getItem().record();
            app.open(new DlqMessage.Location(record.dlqPartition(), record.dlqOffset()), record);
        });
        body.addClassName("history-results");
        body.add(grid);
        footer.add(new Span("Page " + (page + 1) + " · " + rows.size() + (rows.size() == 1 ? " entry" : " entries")));
        if (page > 0) footer.add(new Button("Previous", e -> { page--; load(); }));
        if (rows.size() == app.config.ui().pageSize()) footer.add(new Button("Next page", e -> { page++; load(); }));
    }

    static Span badge(Availability state, String topic, boolean dlq) {
        if (state == null) return new Span("-");
        return switch (state) {
            case AVAILABLE -> MainLayout.badge("Available", "ok");
            case EXPIRED -> MainLayout.badge("Expired from " + (dlq ? "the DLQ" : topic), "muted");
            case NO_ACCESS -> MainLayout.badge("No access to " + topic, "error");
        };
    }
}
