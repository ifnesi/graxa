package io.graxa.dlq;

import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.combobox.ComboBox;
import com.vaadin.flow.component.grid.Grid;
import com.vaadin.flow.component.grid.GridMultiSelectionModel;
import com.vaadin.flow.component.html.Anchor;
import com.vaadin.flow.component.html.Div;
import com.vaadin.flow.component.html.Span;
import com.vaadin.flow.component.textfield.TextField;

import java.time.Instant;
import java.util.*;

class MessagesView extends TopicView {
    private final ComboBox<DlqBrowser.StatusFilter> status = new ComboBox<>("Status");
    private final ComboBox<DlqMessage.Writer> writer = new ComboBox<>("Writer");
    private final ComboBox<String> reason = new ComboBox<>("Reason");
    private final ComboBox<String> source = new ComboBox<>("Source topic");
    private final TextField key = new TextField("Key contains");
    private DlqBrowser.Index index;
    private int pageIndex;
    /** Set by page navigation: the next load reuses the count instead of counting again. */
    private boolean keepIndex;
    /** Set by Count more: the next load continues the count, inside the guarded load. */
    private boolean countMore;
    /** keepIndex and countMore as the current load took them (see startLoad). */
    private boolean loadKeeps, loadCountsMore;
    /** True after Count more: auto-refresh would throw that progress away. */
    private boolean expanded;
    private DlqBrowser.Search query;
    private DlqBrowser.Page currentPage;
    private final Set<String> sources = new TreeSet<>();
    private boolean selected;
    private final Grid<DlqMessage> grid = new Grid<>();
    private final Csv<DlqMessage> csv = new Csv<>(grid);
    private Anchor download;

    /** The shown page as the download writes it. */
    String csv() { return csv.write(); }
    /** The rows of the shown page, the grid's items. */
    private final List<DlqMessage> rows = new ArrayList<>();
    private Map<DlqMessage, AuditRecord> audits = Map.of();
    private Map<DlqMessage, Statuses.Status> states = Map.of();
    private AccessService.Snapshot check;
    private boolean writable;
    private final Span selectionNote = new Span();
    private final Button all = new Button("Select all on page", e -> grid.asMultiSelect().select(List.copyOf(rows)));
    private final Button drive = new Button("Re-drive (0)", e -> app.confirm(List.copyOf(grid.getSelectedItems())));
    private final Button archive = new Button("Archive (0)", e -> app.confirmArchive(List.copyOf(grid.getSelectedItems()), true));
    private final Button unarchive = new Button("Unarchive (0)", e -> app.confirmArchive(grid.getSelectedItems().stream()
            .filter(m -> archived(audits.get(m))).toList(), false));

    /** previous: the view of the DLQ left, whose filters this one keeps where they apply; null for none. */
    MessagesView(MainLayout app, DlqProperties.Dlq dlq, MessagesView previous) {
        super(app, dlq, Preferences.MESSAGES_SORT);
        // Empty is every status, like the other filters.
        status.setItems(Arrays.stream(DlqBrowser.StatusFilter.values()).filter(s -> s != DlqBrowser.StatusFilter.ALL).toList());
        // Other only with the DLQ's own source-header-prefix: without one no record is Other.
        writer.setItems(Arrays.stream(DlqMessage.Writer.values())
                .filter(w -> w != DlqMessage.Writer.OTHER || dlq.sourceHeaderPrefix() != null).toList());
        reason.setItems(dlq.reasons());
        reason.setVisible(!dlq.reasons().isEmpty());
        source.setItems(sources);
        source.setAllowCustomValue(true);
        source.addCustomValueSetListener(e -> {
            if (sources.add(e.getDetail())) source.getDataProvider().refreshAll();
            source.setValue(e.getDetail());
        });
        if (previous != null) keep(previous);
        status.setClearButtonVisible(true);
        writer.setClearButtonVisible(true);
        reason.setClearButtonVisible(true);
        source.setClearButtonVisible(true);
        key.setClearButtonVisible(true);
        status.addValueChangeListener(e -> runSearch());
        writer.addValueChangeListener(e -> runSearch());
        reason.addValueChangeListener(e -> runSearch());
        source.addValueChangeListener(e -> runSearch());
        autoSearch(key);
        filters.add(status, writer, reason, source, key, refresh);
        buildGrid();
    }

    /**
     * Before the listeners, so nothing searches yet: Status, Key contains, Writer and Reason when this DLQ offers
     * them. Source topic is cleared: its choices are the left DLQ's sources.
     */
    private void keep(MessagesView previous) {
        status.setValue(previous.status.getValue());
        key.setValue(previous.key.getValue());
        var w = previous.writer.getValue();
        if (w != DlqMessage.Writer.OTHER || dlq.sourceHeaderPrefix() != null) writer.setValue(w);
        var r = previous.reason.getValue();
        if (r != null && dlq.reasons().contains(r)) reason.setValue(r);
    }

    /** The grid and its actions, built once: each load only replaces the rows (see display). */
    private void buildGrid() {
        grid.setSizeFull();
        grid.setSelectionMode(Grid.SelectionMode.MULTI);
        var selection = (GridMultiSelectionModel<DlqMessage>) grid.getSelectionModel();
        selection.setSelectAllCheckboxVisibility(GridMultiSelectionModel.SelectAllCheckboxVisibility.HIDDEN);
        grid.setItemSelectableProvider(m -> writable);
        grid.setPartNameGenerator(m -> dlq.allowedTargets().isEmpty() || states.get(m).selectable() ? null : "blocked");
        csv.text(grid.addComponentColumn(m -> app.badges(states.get(m), audits.get(m))).setKey("status").setHeader("Status")
                .setComparator(m -> Statuses.text(app.statuses.labels(states.get(m), audits.get(m)))),
                m -> Statuses.text(app.statuses.labels(states.get(m), audits.get(m))));
        csv.text(grid.addColumn(m -> app.time(Instant.ofEpochMilli(m.record().timestamp()))).setKey("recordTime").setHeader("Record time")
                .setComparator(m -> m.record().timestamp()), m -> Csv.time(Instant.ofEpochMilli(m.record().timestamp()), app.zone));
        // "-" for no key on the page; the CSV leaves the field empty.
        csv.text(grid.addColumn(m -> Objects.requireNonNullElse(DlqMessage.text(m.record().key()), "-")).setKey("key")
                .setHeader("Key").setComparator(Comparator.comparing((DlqMessage m) -> DlqMessage.text(m.record().key()),
                        Comparator.nullsFirst(String::compareTo))), m -> DlqMessage.text(m.record().key()));
        csv.text(grid.addColumn(m -> m.writer().toString()).setKey("writer").setHeader("Writer")
                .setComparator(m -> m.writer().toString()), m -> m.writer().toString());
        // The CSV keeps the whole reason.
        csv.text(grid.addColumn(m -> shortText(m.reason())).setKey("reason").setHeader("Reason")
                .setComparator(Comparator.comparing(DlqMessage::reason, Comparator.nullsLast(String::compareTo))), DlqMessage::reason);
        csv.text(grid.addColumn(DlqMessage::sourceLocation).setKey("source").setHeader("Source · partition · offset")
                .setComparator(Comparator.comparing(DlqMessage::source, Comparator.nullsLast(String::compareTo))
                        .thenComparingLong(m -> number(m.sourceHeader("partition")))
                        .thenComparingLong(m -> number(m.sourceHeader("offset")))), DlqMessage::sourceLocation);
        csv.text(grid.addComponentColumn(m -> MainLayout.redrives(audits.get(m))).setKey("redrives").setHeader("Re-drives")
                .setComparator(m -> audits.containsKey(m) ? audits.get(m).redrives() : 0),
                m -> String.valueOf(audits.containsKey(m) ? audits.get(m).redrives() : 0));
        download = csv.download(() -> Csv.fileName(dlq.topic(), "messages", app.clock.instant(), app.zone));
        grid.setItems(rows);
        sortableHeaders(grid);
        grid.addItemClickListener(e -> {
            if (e.getColumn() != null) app.open(e.getItem().location(), null);
        });
        drive.addClassName("primary");
        grid.addSelectionListener(e -> updateActions(e.getAllSelectedItems()));
        updateActions(Set.of());
        var actions = new Div(all, new Button("Clear", e -> grid.deselectAll()), selectionNote, drive, archive, unarchive);
        actions.addClassName("actions");
        body.add(actions, grid);
    }

    private void updateActions(Set<DlqMessage> chosen) {
        selected = !chosen.isEmpty();
        int count = chosen.size();
        var eligible = chosen.stream().filter(m -> states.get(m).selectable()).toList();
        long defaults = eligible.stream().filter(m -> !audits.containsKey(m) || !audits.get(m).redriven()).count();
        long archived = chosen.stream().filter(m -> archived(audits.get(m))).count();
        int limit = app.config.ui().pageSize();
        selectionNote.setText(count > limit ? "Maximum " + limit + " per action" : "");
        drive.setText(defaults == 0 && !eligible.isEmpty() ? "Re-drive again (" + eligible.size() + ")"
                : "Re-drive (" + defaults + ")");
        archive.setText("Archive (" + count + ")");
        unarchive.setText("Unarchive (" + archived + ")");
        drive.setEnabled(check != null && RedriveService.canRedrive(app.config, check, dlq.topic()) && !eligible.isEmpty()
                && count <= limit);
        archive.setEnabled(writable && count > archived && count <= limit);
        unarchive.setEnabled(writable && archived > 0 && archived <= limit);
        all.setEnabled(writable && !rows.isEmpty());
    }

    @Override void clearResults() {
        super.clearResults();
        currentPage = null;
        grid.deselectAll();
        rows.clear();
        audits = Map.of();
        states = Map.of();
        grid.getDataProvider().refreshAll();
    }

    /**
     * A load other than a time-zone redraw drops the selection and the cached page, so a load
     * that fails leaves neither behind. Count more keeps the page: it shows it again if it fails.
     */
    @Override void startLoad() {
        // Take the one-shot requests now, so a load that stops early cannot leave them for the next.
        loadKeeps = keepIndex;
        loadCountsMore = countMore;
        keepIndex = countMore = false;
        grid.deselectAll();
        if (!loadCountsMore) currentPage = null;
    }

    @Override boolean idle() { return !selected && !expanded; }

    @Override void reset() { refreshResults(); pageIndex = 0; }

    @Override void refreshResults() { index = null; query = null; expanded = false; }

    private void go(int page) {
        pageIndex = page;
        keepIndex = true;
        load();
    }

    @Override void display(AccessService.Snapshot check, long request, boolean redraw) {
        // A redraw after a failed load has no page to show again: load it instead.
        if (redraw && (currentPage == null || index == null)) redraw = false;
        if (!check.permission(dlq.topic()).read()) {
            notices.add(MainLayout.banner("Cannot read " + dlq.topic() + ". Check the topic and Read ACL for "
                    + Statuses.APP + "."));
            return;
        }
        if (query == null) query = new DlqBrowser.Search(from(), to(), reason.getValue(), source.getValue(), key.getValue(),
                Objects.requireNonNullElse(status.getValue(), DlqBrowser.StatusFilter.ALL), untilNow(), writer.getValue());
        // A new search or a refresh after an action counts again; moving between pages does not.
        DlqBrowser.Page page = null;
        boolean failed = false;
        if (!redraw && loadCountsMore && index != null) {
            // One step: the longer count and its page replace the shown ones only if both succeed.
            try {
                var next = app.browser.index(dlq.topic(), query, index);
                int at = Math.min(pageIndex, next.starts().size() - 1);
                page = read(next, at);
                index = next;
                pageIndex = at;
                expanded = true;
            } catch (RuntimeException failure) {
                if (!current(request)) return;
                notices.add(MainLayout.banner("Cannot count more of " + dlq.topic() + " (" + failure.getClass().getSimpleName()
                        + "). Try Count more again shortly."));
                failed = true;   // keep the page and its count on show
            }
        } else if (!redraw && (index == null || !loadKeeps)) {
            index = app.browser.index(dlq.topic(), query, null);
        }
        pageIndex = Math.min(pageIndex, index.starts().size() - 1);
        if (page == null) page = (redraw || failed) && currentPage != null ? currentPage : read(index, pageIndex);
        if (!current(request) || page == null) return;
        currentPage = page;
        if (sources.addAll(index.sources()) | sources.addAll(page.sources())) source.getDataProvider().refreshAll();
        if (dlq.allowedTargets().isEmpty()) notices.add(MainLayout.banner(Statuses.REDRIVE_OFF));
        var audits = new HashMap<DlqMessage, AuditRecord>();
        var states = new HashMap<DlqMessage, Statuses.Status>();
        for (var m : page.messages()) {
            var previous = app.audit.find(dlq.topic(), m.record().partition(), m.record().offset());
            if (previous != null) audits.put(m, previous);
            states.put(m, app.statuses.status(m, check, previous));
        }
        // Update the grid in place: its sort, column widths and scroll position stay as they are.
        this.audits = audits;
        this.states = states;
        this.check = check;
        writable = RedriveService.canArchive(app.config, check, dlq.topic());
        rows.clear();
        // Display order is independent of the offset cursor used by the next scan.
        rows.addAll(page.messages().stream().sorted(Comparator
                .comparingLong((DlqMessage m) -> m.record().timestamp()).reversed()).toList());
        grid.getDataProvider().refreshAll();
        updateActions(grid.getSelectedItems());
        body.setVisible(true);
        int size = app.config.ui().pageSize();
        // Statuses can change between the count and the page.
        int total = Math.max(index.total(), pageIndex * size + rows.size());
        footer.add(summary(pageIndex * size, rows.size(), total, index.complete(), "message", "messages"));
        if (!rows.isEmpty()) footer.add(download);
        if (!index.complete()) {
            var counted = new Span("Counted up to " + app.time(index.scannedUpTo()) + " (" + String.format("%,d", app.config.ui().scanLimit())
                    + " records per count).");
            counted.addClassName("page-note");
            footer.add(counted, new Button("Count more", e -> {
                countMore = true;
                load();
            }));
        }
        if (index.cutAfter() != null) {
            var cut = new Span(DlqBrowser.cutNote(index.cutAfter(), app::time));
            cut.addClassName("page-note");
            footer.add(cut);
        }
        if (index.starts().size() > 1) footer.add(new Pager(pageIndex, index.starts().size(), this::go));
    }

    private DlqBrowser.Page read(DlqBrowser.Index counted, int at) {
        return counted.total() == 0 ? new DlqBrowser.Page(List.of(), Map.of(), null, Set.of())
                : app.browser.page(dlq.topic(), query, counted.bounds(at));
    }

    /** "101-200 of 1,234 messages", with "+" while the count is incomplete. */
    static Span summary(int first, int shown, int total, boolean complete, String one, String many) {
        String count = String.format("%,d", total) + (complete ? "" : "+");
        String noun = total == 1 && complete ? one : many;
        var text = shown == 0 ? (total == 0 && complete ? "No " + many : count + " " + noun)
                : String.format("%,d-%,d of ", first + 1, first + shown) + count + " " + noun;
        var span = new Span(text);
        span.addClassName("page-summary");
        return span;
    }

    private static boolean archived(AuditRecord row) { return row != null && row.archived(); }

    private static long number(String value) {
        if (value == null) return 0;
        try { return Long.parseLong(value); }
        catch (NumberFormatException invalid) { return -1; }
    }

    static final int REASON_WIDTH = 60;

    /** The grid shows at most {@link #REASON_WIDTH} characters; the filter and the drawer use the full text. */
    static String shortText(String text) {
        if (text == null || text.codePointCount(0, text.length()) <= REASON_WIDTH) return text;
        return text.substring(0, text.offsetByCodePoints(0, REASON_WIDTH - 1)) + "…";
    }
}
