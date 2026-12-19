package io.graxa.dlq;

import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.html.Div;
import com.vaadin.flow.component.html.Span;
import com.vaadin.flow.component.select.Select;

import java.util.ArrayList;
import java.util.List;
import java.util.function.IntConsumer;
import java.util.stream.IntStream;

/** Previous · 1 2 3 4 … 10 · Next · Page [n]: every page is one click away. Pages count from 0. */
final class Pager extends Div {
    static final int GAP = -1;

    Pager(int current, int pages, IntConsumer go) {
        addClassName("page-nav");
        var previous = new Button("Previous", e -> go.accept(current - 1));
        previous.addClassName("page-step");
        previous.setEnabled(current > 0);
        add(previous);
        for (int page : numbers(current, pages)) {
            if (page == GAP) {
                var gap = new Span("…");
                gap.addClassName("page-gap");
                add(gap);
                continue;
            }
            var button = new Button(String.valueOf(page + 1), e -> go.accept(page));
            button.addClassName("page-number");
            button.setAriaLabel("Page " + (page + 1));
            if (page == current) {
                button.addClassName("current");
                button.getElement().setAttribute("aria-current", "page");
            }
            add(button);
        }
        var next = new Button("Next", e -> go.accept(current + 1));
        next.addClassName("page-step");
        next.setEnabled(current < pages - 1);
        add(next);
        var jump = new Select<Integer>();
        jump.addClassName("page-jump");
        jump.setAriaLabel("Page");
        jump.setItems(IntStream.range(0, pages).boxed().toList());
        jump.setItemLabelGenerator(page -> String.valueOf(page + 1));
        jump.setValue(current);
        jump.addValueChangeListener(e -> {
            if (e.isFromClient() && e.getValue() != null && e.getValue() != current) go.accept(e.getValue());
        });
        var label = new Span("Page");
        label.addClassName("page-label");
        add(label, jump);
    }

    /**
     * The page numbers to show: all of them up to seven; otherwise the first, the last and the
     * neighbours of the current page, with {@link #GAP} where pages are left out.
     */
    static List<Integer> numbers(int current, int pages) {
        var shown = new ArrayList<Integer>();
        if (pages <= 7) {
            for (int p = 0; p < pages; p++) shown.add(p);
            return shown;
        }
        int from, to;
        if (current < 3) { from = 0; to = 3; }
        else if (current > pages - 4) { from = pages - 4; to = pages - 1; }
        else { from = current - 1; to = current + 1; }
        if (from > 0) shown.add(0);
        if (from > 1) shown.add(GAP);
        for (int p = from; p <= to; p++) shown.add(p);
        if (to < pages - 2) shown.add(GAP);
        if (to < pages - 1) shown.add(pages - 1);
        return shown;
    }
}
