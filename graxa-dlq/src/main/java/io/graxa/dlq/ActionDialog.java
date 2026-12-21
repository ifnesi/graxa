package io.graxa.dlq;

import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.dialog.Dialog;
import com.vaadin.flow.component.grid.Grid;
import com.vaadin.flow.component.grid.GridVariant;
import com.vaadin.flow.component.html.Div;
import com.vaadin.flow.component.html.Paragraph;

import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Confirms an action on the selected messages, then shows its results. The summary stays at the
 * top and the buttons at the bottom; only the table of messages scrolls.
 */
abstract class ActionDialog extends Dialog {
    final Button confirm;
    final Div top = new Div();
    final Div bottom = new Div();
    private final Div body = new Div();
    private final String action;
    private final String done;
    private final List<DlqMessage> selected;
    private Csv<DlqMessage> csv;

    ActionDialog(String action, String done, List<DlqMessage> selected) {
        this.action = action;
        this.done = done;
        this.selected = selected;
        setHeaderTitle("Confirm " + action);
        setWidth("80vw");
        setHeight("80vh");
        body.addClassName("dialog-body");
        top.addClassName("dialog-top");
        body.add(top, table(), bottom);
        add(body);
        confirm = new Button(action);
        confirm.addClassName("primary");
        confirm.setDisableOnClick(true);
        getFooter().add(new Button("Cancel", e -> close()), confirm);
    }

    /** The key, or for a record of headers only the original it stands for. */
    static String label(DlqMessage message) {
        String key = DlqMessage.text(message.record().key());
        var ref = message.requiresOriginal() ? message.sourceRef() : null;
        if (key == null && ref != null) return ref.toString();
        return key == null ? "(no key)" : key.isEmpty() ? "(empty key)" : key;
    }

    private Grid<DlqMessage> table() {
        var grid = new Grid<DlqMessage>();
        grid.addClassName("dialog-table");
        // Long reasons and notes wrap, so none is cut off.
        grid.addThemeVariants(GridVariant.LUMO_WRAP_CELL_CONTENT);
        grid.setItems(selected);
        csv = new Csv<>(grid);
        column("Message", ActionDialog::label);
        column("DLQ record", DlqMessage::id);
        return grid;
    }

    final void column(String header, Function<DlqMessage, String> text) {
        csv.text(csv.grid().addColumn(text::apply).setHeader(header).setSortable(true)
                .setComparator(Comparator.comparing(text, Comparator.nullsFirst(Comparator.naturalOrder()))), text);
    }

    /** The table as CSV. */
    final String csv() { return csv.write(); }

    void results(MainLayout app, Map<DlqMessage.Location, RedriveService.Result> results) {
        setHeaderTitle(action + " results");
        var grid = table();
        column("Outcome", m -> outcome(results.get(m.location()).outcome()));
        // A success has no reason of its own: say OK rather than leave the cell empty.
        column("Reason", m -> {
            var result = results.get(m.location());
            return result.outcome() == RedriveService.Outcome.OK ? "OK" : result.reason();
        });
        var counts = new EnumMap<RedriveService.Outcome, Integer>(RedriveService.Outcome.class);
        selected.forEach(m -> counts.merge(results.get(m.location()).outcome(), 1, Integer::sum));
        top.removeAll();
        top.add(new Paragraph(counts.entrySet().stream()
                .map(c -> c.getValue() + " " + outcome(c.getKey()).toLowerCase()).collect(Collectors.joining(" · "))));
        body.removeAll();
        body.add(top, grid);
        String topic = selected.getFirst().dlq().topic();
        String what = action.toLowerCase().replace("-", "") + "-results";
        getFooter().removeAll();
        getFooter().add(csv.download(() -> Csv.fileName(topic, what, app.clock.instant(), app.zone)),
                new Button("Close", click -> close()));
        app.refresh();
    }

    private String outcome(RedriveService.Outcome outcome) {
        return switch (outcome) {
            case OK -> done;
            case SKIPPED -> "Skipped";
            case FAILED -> "Failed";
            case UNKNOWN -> "Unknown";
        };
    }
}
