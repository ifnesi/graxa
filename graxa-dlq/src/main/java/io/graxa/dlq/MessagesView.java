package io.graxa.dlq;

import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.combobox.ComboBox;
import com.vaadin.flow.component.grid.Grid;
import com.vaadin.flow.component.grid.GridMultiSelectionModel;
import com.vaadin.flow.component.html.Div;
import com.vaadin.flow.component.html.Span;
import com.vaadin.flow.component.textfield.TextField;

import java.time.Instant;
import java.util.*;

class MessagesView extends TopicView {
    private final ComboBox<DlqBrowser.StatusFilter> status = new ComboBox<>("Status");
    private final ComboBox<String> reason = new ComboBox<>("Reason");
    private final ComboBox<String> source = new ComboBox<>("Source topic");
    private final TextField key = new TextField("Key contains");
    private final Deque<Map<Integer, Long>> previous = new ArrayDeque<>();
    private Map<Integer, Long> cursor = Map.of();
    private DlqBrowser.Search query;
    private DlqBrowser.Page currentPage;
    private final Set<String> sources = new TreeSet<>();
    private boolean selected;

    MessagesView(MainLayout app, DlqProperties.Dlq dlq) {
        super(app, dlq, Preferences.MESSAGES_SORT);
        status.setItems(DlqBrowser.StatusFilter.values());
        status.setValue(DlqBrowser.StatusFilter.ALL);
        status.addValueChangeListener(e -> {
            if (e.getValue() == null) status.setValue(DlqBrowser.StatusFilter.ALL);
            else runSearch();
        });
        reason.setItems(dlq.reasons());
        reason.setVisible(!dlq.reasons().isEmpty());   // a share group DLQ records no reason
        source.setItems(sources);
        source.setAllowCustomValue(true);
        source.addCustomValueSetListener(e -> {
            if (sources.add(e.getDetail())) source.getDataProvider().refreshAll();
            source.setValue(e.getDetail());
        });
        reason.setClearButtonVisible(true);
        source.setClearButtonVisible(true);
        key.setClearButtonVisible(true);
        reason.addValueChangeListener(e -> runSearch());
        source.addValueChangeListener(e -> runSearch());
        autoSearch(key);
        filters.add(status, reason, source, key, refresh);
    }

    @Override void clearResults() {
        super.clearResults();
        currentPage = null;
        selected = false;
    }

    @Override boolean idle() { return previous.isEmpty() && !selected; }

    @Override void reset() { previous.clear(); cursor = Map.of(); query = null; }

    @Override void display(AccessService.Snapshot check, long request, boolean redraw) {
        if (!check.permission(dlq.topic()).read()) {
            notices.add(MainLayout.banner("Cannot read " + dlq.topic() + ". Check the topic and Read ACL for "
                    + app.config.kafka().label() + "."));
            return;
        }
        if (query == null) query = new DlqBrowser.Search(from(), to(), reason.getValue(), source.getValue(), key.getValue(), status.getValue());
        var page = redraw ? currentPage : app.browser.page(dlq.topic(), query, cursor);
        if (!current(request) || page == null) return;
        currentPage = page;
        if (sources.addAll(page.sources())) source.getDataProvider().refreshAll();
        if (dlq.allowedTargets().isEmpty()) notices.add(MainLayout.banner(MainLayout.REDRIVE_OFF));
        var rows = page.messages();
        var audits = new HashMap<DlqMessage, AuditRecord>();
        var states = new HashMap<DlqMessage, MainLayout.Status>();
        for (var m : rows) {
            var previous = app.audit.find(dlq.topic(), m.record().partition(), m.record().offset());
            if (previous != null) audits.put(m, previous);
            states.put(m, app.status(m, check, previous));
        }
        var grid = new Grid<DlqMessage>();
        grid.setSizeFull();
        grid.setSelectionMode(Grid.SelectionMode.MULTI);
        var selection = (GridMultiSelectionModel<DlqMessage>) grid.getSelectionModel();
        selection.setSelectAllCheckboxVisibility(GridMultiSelectionModel.SelectAllCheckboxVisibility.HIDDEN);
        boolean writable = app.canArchive(check, dlq.topic());
        grid.setItemSelectableProvider(m -> writable);
        grid.setPartNameGenerator(m -> dlq.allowedTargets().isEmpty() || states.get(m).selectable() ? null : "blocked");
        grid.addComponentColumn(m -> app.badges(states.get(m), audits.get(m))).setKey("status").setHeader("Status")
                .setComparator(m -> archived(audits.get(m)) ? "Archived " + states.get(m).label() : states.get(m).label());
        grid.addColumn(m -> app.time(Instant.ofEpochMilli(m.record().timestamp()))).setKey("failureTime").setHeader("Failure time")
                .setComparator(m -> m.record().timestamp());
        grid.addColumn(m -> DlqMessage.text(m.record().key())).setKey("key").setHeader("Key");
        grid.addColumn(DlqMessage::reason).setKey("reason").setHeader("Reason");
        grid.addColumn(MessagesView::sourceLocation).setKey("source").setHeader("Source · partition · offset")
                .setComparator(Comparator.comparing(DlqMessage::source, Comparator.nullsLast(String::compareTo))
                        .thenComparingLong(m -> number(m.sourceHeader("partition")))
                        .thenComparingLong(m -> number(m.sourceHeader("offset"))));
        grid.addColumn(m -> m.error("target.topic")).setKey("target").setHeader("Destination");
        grid.addComponentColumn(m -> MainLayout.redrives(audits.get(m))).setKey("redrives").setHeader("Re-drives")
                .setComparator(m -> audits.containsKey(m) ? audits.get(m).redrives() : 0);
        grid.addColumn(DlqMessage::attemptText).setKey("attempt").setHeader("Attempt")
                .setComparator(Comparator.comparing(DlqMessage::attempt, Comparator.nullsLast(Integer::compareTo)));
        // Without detail headers (a share group DLQ) there is no reason or destination to show.
        grid.getColumnByKey("reason").setVisible(dlq.errorHeaderPrefix() != null);
        grid.getColumnByKey("target").setVisible(dlq.errorHeaderPrefix() != null);
        // Display order is independent of the offset cursor used by the next scan.
        grid.setItems(rows.stream().sorted(Comparator
                .comparingLong((DlqMessage m) -> m.record().timestamp()).reversed()).toList());
        sortableHeaders(grid);
        grid.addItemClickListener(e -> {
            if (e.getColumn() != null) app.open(e.getItem().location(), null);
        });

        var summary = new Span();
        var drive = new Button("Re-drive (0)", e -> app.confirm(List.copyOf(grid.getSelectedItems())));
        drive.addClassName("primary");
        var archive = new Button("Archive (0)", e -> app.confirmArchive(List.copyOf(grid.getSelectedItems()), true));
        var unarchive = new Button("Unarchive (0)", e -> app.confirmArchive(grid.getSelectedItems().stream()
                .filter(m -> archived(audits.get(m))).toList(), false));
        for (var action : List.of(drive, archive, unarchive)) action.setEnabled(false);
        var all = new Button("Select all on page", e -> grid.asMultiSelect().select(rows));
        all.setEnabled(writable && !rows.isEmpty());
        grid.addSelectionListener(e -> {
            var selected = e.getAllSelectedItems();
            this.selected = !selected.isEmpty();
            int count = selected.size();
            var eligible = selected.stream().filter(m -> states.get(m).selectable()).toList();
            long defaults = eligible.stream().filter(m -> !audits.containsKey(m) || !audits.get(m).redriven()).count();
            long archived = selected.stream().filter(m -> archived(audits.get(m))).count();
            int limit = app.config.ui().maxRedrive();
            summary.setText(count > limit ? "Maximum " + limit + " per action" : "");
            drive.setText(defaults == 0 && !eligible.isEmpty() ? "Re-drive again (" + eligible.size() + ")"
                    : "Re-drive (" + defaults + ")");
            archive.setText("Archive (" + count + ")");
            unarchive.setText("Unarchive (" + archived + ")");
            drive.setEnabled(app.usable(check) && !eligible.isEmpty());
            archive.setEnabled(writable && count > archived && count <= limit);
            unarchive.setEnabled(writable && archived > 0 && archived <= limit);
        });
        var actions = new Div(all, new Button("Clear", e -> grid.deselectAll()), summary, drive, archive, unarchive);
        actions.addClassName("actions");
        body.add(actions, grid);
        footer.add(new Span("Page " + (previous.size() + 1) + " · " + rows.size() + (rows.size() == 1 ? " message" : " messages")));
        if (!previous.isEmpty()) footer.add(new Button("Previous page", e -> {
            cursor = previous.pop();
            load();
        }));
        if (page.scanLimitAt() != null) footer.add(new Span("Scanned up to " + app.time(page.scanLimitAt()) + ". Continue?"));
        if (!page.next().isEmpty()) footer.add(new Button(page.scanLimitAt() == null ? "Next page" : "Continue", e -> {
            previous.push(cursor);
            cursor = page.next();
            load();
        }));
    }

    private static boolean archived(AuditRecord row) { return row != null && row.archived(); }

    private static long number(String value) {
        if (value == null) return 0;
        try { return Long.parseLong(value); }
        catch (NumberFormatException invalid) { return -1; }
    }

    static String sourceLocation(DlqMessage message) {
        return String.join(" · ", List.of("topic", "partition", "offset").stream()
                .map(k -> Objects.requireNonNullElse(message.sourceHeader(k), "-")).toList());
    }
}
