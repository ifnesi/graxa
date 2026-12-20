package io.graxa.dlq;

import com.vaadin.flow.component.Key;
import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.button.ButtonVariant;
import com.vaadin.flow.component.combobox.ComboBox;
import com.vaadin.flow.component.datetimepicker.DateTimePicker;
import com.vaadin.flow.component.grid.Grid;
import com.vaadin.flow.component.grid.GridSortOrder;
import com.vaadin.flow.data.provider.SortDirection;
import com.vaadin.flow.component.html.Div;
import com.vaadin.flow.component.html.Span;
import com.vaadin.flow.component.icon.VaadinIcon;
import com.vaadin.flow.component.select.Select;
import com.vaadin.flow.component.textfield.TextField;
import com.vaadin.flow.data.value.ValueChangeMode;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

abstract class TopicView extends Div {
    final MainLayout app;
    final DlqProperties.Dlq dlq;
    final Div filters = new Div();
    final Div notices = new Div();
    final Div body = new Div();
    final Div footer = new Div();
    final Button refresh = new Button(VaadinIcon.REFRESH.create(), e -> rerun());
    private final DateTimePicker from = new DateTimePicker("From");
    private final DateTimePicker to = new DateTimePicker("To");
    /** Rolling windows; ZERO is Custom (the From/To values as entered). */
    static final List<Duration> RANGES = List.of(Duration.ZERO, Duration.ofMinutes(15), Duration.ofHours(1),
            Duration.ofHours(6), Duration.ofHours(24), Duration.ofDays(7), Duration.ofDays(30));
    final Select<Duration> range = new Select<>();
    private Duration rolling;   // null: Custom

    private final String sortCookie;
    private String savedSort;
    private boolean toEdited;
    private long revision;

    TopicView(MainLayout app, DlqProperties.Dlq dlq, String sortCookie) {
        this.sortCookie = sortCookie;
        savedSort = Preferences.read(sortCookie);
        this.app = app;
        this.dlq = dlq;
        var topics = new ComboBox<DlqProperties.Dlq>("DLQ topic");
        topics.setItemLabelGenerator(DlqProperties.Dlq::topic);
        topics.setItems(app.config.dlqs());
        topics.setValue(dlq);
        topics.addClassName("topic-picker");
        topics.addValueChangeListener(e -> {
            if (e.getValue() == null) topics.setValue(dlq);
            else if (!e.getValue().equals(dlq)) app.choose(e.getValue());
        });
        var zone = app.zone;
        var now = app.clock.instant();
        from.setStep(Duration.ofSeconds(1));
        to.setStep(Duration.ofSeconds(1));
        from.setValue(LocalDateTime.ofInstant(now.minus(app.config.ui().defaultRange()), zone));
        to.setValue(LocalDateTime.ofInstant(now, zone));
        String savedRange = Preferences.read(Preferences.RANGE);
        rolling = RANGES.stream().filter(d -> !d.isZero() && d.toString().equals(savedRange)).findFirst()
                .orElse(RANGES.contains(app.config.ui().defaultRange()) ? app.config.ui().defaultRange() : null);
        range.setLabel("Range");
        range.addClassName("range");
        range.setItems(RANGES);
        range.setItemLabelGenerator(TopicView::rangeLabel);
        range.setValue(rolling == null ? Duration.ZERO : rolling);
        range.setTooltipText("Last … follows the current time on every refresh. Editing From or To switches to Custom.");
        range.addValueChangeListener(e -> {
            if (!e.isFromClient() || e.getValue() == null) return;
            rolling = e.getValue().isZero() ? null : e.getValue();
            Preferences.save(Preferences.RANGE, rolling == null ? null : rolling.toString());
            if (rolling != null) {
                toEdited = false;
                runSearch();
            }
        });
        from.addValueChangeListener(e -> {
            if (e.isFromClient() && e.getValue() != null && !from.isInvalid()) {
                custom();
                runSearch();
            }
        });
        to.addValueChangeListener(e -> {
            if (e.isFromClient() && e.getValue() != null && !to.isInvalid()) {
                custom();
                toEdited = true;
                runSearch();
            }
        });
        addClassName("topic-view");
        filters.addClassName("filters");
        body.addClassName("results");
        footer.addClassName("pager");
        refresh.addThemeVariants(ButtonVariant.LUMO_ICON);
        refresh.setAriaLabel("Refresh");
        refresh.setTooltipText("Refresh");
        filters.add(topics, range, from, to);
        add(filters, notices, body, footer);
    }

    final void autoSearch(TextField field) {
        field.setValueChangeTimeout(app.config.ui().searchDebounceMs());
        field.setValueChangeMode(ValueChangeMode.LAZY);
        field.addValueChangeListener(e -> runSearch());
        // Filter in the browser. Sending every keydown can flush a pending lazy value.
        // Enter can arrive before the lazy value sync, so use the value from the same event.
        field.getElement().addEventListener("keydown", e -> {
            var data = e.getEventData();
            if (!Key.ENTER.matches(data.get("event.key").asString())) return;
            var value = data.get("event.target.value").asString();
            if (value.equals(field.getValue())) runSearch();
            else field.setValue(value);
        }).setFilter("event.key === 'Enter'").addEventDataPath("event.key").addEventDataPath("event.target.value");
    }

    /** A hand-edited From or To ends the rolling window; the dates stay as entered. */
    private void custom() {
        if (rolling == null) return;
        rolling = null;
        range.setValue(Duration.ZERO);
        Preferences.save(Preferences.RANGE, null);
    }

    static String rangeLabel(Duration d) {
        if (d.isZero()) return "Custom";
        if (d.toDays() > 0 && d.toHours() % 24 == 0) return "Last " + (d.toDays() == 1 ? "24 h" : d.toDays() + " days");
        if (d.toHours() > 0 && d.toMinutes() % 60 == 0) return "Last " + d.toHours() + " h";
        return "Last " + d.toMinutes() + " min";
    }

    /** A new search: fresh times, first page. */
    final void runSearch() {
        advance();
        reset();
        load();
    }

    /** Refresh (the button or auto-refresh): fresh times and results, same page when it still exists. */
    final void rerun() {
        advance();
        refreshResults();
        load();
    }

    private void advance() {
        var now = app.clock.instant();
        if (rolling != null) {
            to.setValue(LocalDateTime.ofInstant(now, app.zone));
            from.setValue(LocalDateTime.ofInstant(now.minus(rolling), app.zone));
        } else if (!toEdited) to.setValue(LocalDateTime.ofInstant(now, app.zone));
    }

    void copyRange(TopicView previous) {
        from.setValue(previous.from.getValue());
        to.setValue(previous.to.getValue());
        toEdited = previous.toEdited;
        rolling = previous.rolling;
        range.setValue(rolling == null ? Duration.ZERO : rolling);
    }

    void changeZone(ZoneId next) {
        if (!from.isEmpty()) from.setValue(LocalDateTime.ofInstant(from(), next));
        if (!to.isEmpty()) to.setValue(LocalDateTime.ofInstant(to(), next));
    }

    final <T> void sortableHeaders(Grid<T> grid) {
        for (var column : grid.getColumns()) {
            var label = new Span(column.getHeaderText());
            label.getElement().setAttribute("title", "sorts this page");
            column.setHeader(label).setSortable(true).setAutoWidth(true);
            if ((column.getKey() + ".asc").equals(savedSort)) grid.sort(GridSortOrder.asc(column).build());
            if ((column.getKey() + ".desc").equals(savedSort)) grid.sort(GridSortOrder.desc(column).build());
        }
        // Register after restoring so rebuilding a page never writes a cookie.
        grid.addSortListener(event -> {
            if (event.getSortOrder().isEmpty()) {
                savedSort = null;
            } else {
                var order = event.getSortOrder().getFirst();
                savedSort = order.getSorted().getKey() + (order.getDirection() == SortDirection.ASCENDING ? ".asc" : ".desc");
            }
            Preferences.save(sortCookie, savedSort);
        });
    }

    static String every(Duration d) {
        if (d.isZero()) return "Off";
        if (d.toSeconds() < 60 || d.toSeconds() % 60 != 0) return d.toSeconds() + " s";
        return d.toMinutes() + " min";
    }

    /** True when an automatic refresh would not undo anything: no selection, no extended count. */
    abstract boolean idle();

    /** Back to the first page of a new search. */
    abstract void reset();

    /** Forget the results but keep the page, for a refresh. */
    abstract void refreshResults();
    abstract void display(AccessService.Snapshot check, long request, boolean redraw);
    final boolean current(long request) { return revision == request; }
    Instant from() { return from.getValue().atZone(app.zone).toInstant(); }
    Instant to() { return to.getValue().atZone(app.zone).toInstant(); }
    /** To follows the current time: a rolling range, or a To nobody has edited. */
    boolean untilNow() { return rolling != null || !toEdited; }

    /**
     * Before each load except a time-zone redraw: forget what applied to the shown page only
     * (the selection), even if this load then fails.
     */
    void startLoad() {}

    /** Leaving the tab: forget what it shows. */
    void clearResults() { clearComponents(); }

    /**
     * Before each load. The results stay in the page and display() updates them in place; they
     * are hidden only when this load ends without showing them (an error, an invalid range).
     * Changes made in one request reach the browser together, so nothing flickers.
     */
    private void clearComponents() {
        revision++;
        body.setVisible(false);
        notices.removeAll();
        footer.removeAll();
    }

    final void redrawTimes() { load(true); }

    final void load() { load(false); }

    private void load(boolean redraw) {
        clearComponents();
        if (!redraw) startLoad();
        long request = revision;
        var check = app.access.snapshot();
        var problems = new ArrayList<String>();
        if (check.failedAt() != null) problems.add(check.incompleteReason(app.time(check.failedAt())));
        if (!check.ready()) problems.add("Waiting for the audit snapshot and initial access check.");
        var targets = new LinkedHashSet<String>();
        for (var d : app.config.dlqs()) targets.addAll(d.allowedTargets());
        for (String topic : targets) {
            if (!check.topics().containsKey(topic)) continue;
            var permission = check.permission(topic);
            if (permission.missing()) problems.add(topic + " doesn't exist.");
            else if (!permission.write()) problems.add("No Write ACL for " + Statuses.APP + " on " + topic + ".");
        }
        String audit = app.config.audit().topic();
        if (check.topics().containsKey(audit) && !check.auditUsable(audit))
            problems.add("Re-drive disabled. Read and Write access required on " + audit + ".");
        if (!problems.isEmpty()) {
            if (check.checkedAt() != null) problems.add("Last successful check " + app.time(check.checkedAt()));
            notices.add(MainLayout.banner(String.join(" ", problems)));
        }
        if (!check.ready()) return;
        if (from.isEmpty() || to.isEmpty() || from.isInvalid() || to.isInvalid() || from().isAfter(to())) {
            notices.add(MainLayout.banner("Enter a valid date range."));
            return;
        }
        try {
            display(check, request, redraw);
        } catch (RuntimeException failure) {
            if (!current(request)) return;
            notices.add(MainLayout.banner("Cannot load " + dlq.topic() + " (" + failure.getClass().getSimpleName()
                    + "). Access is re-checked automatically: try again shortly."));
        }
    }
}
