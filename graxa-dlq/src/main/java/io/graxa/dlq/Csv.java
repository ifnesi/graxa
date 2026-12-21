package io.graxa.dlq;

import com.vaadin.flow.component.grid.Grid;
import com.vaadin.flow.component.html.Anchor;
import com.vaadin.flow.component.html.AttachmentType;
import com.vaadin.flow.component.icon.VaadinIcon;
import com.vaadin.flow.server.streams.DownloadHandler;
import com.vaadin.flow.server.streams.DownloadResponse;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The rows a grid shows, in its sort order, as CSV (RFC 4180): its visible columns that have a
 * text. A cell that a spreadsheet would read as a formula starts with ' (OWASP, CSV injection).
 */
final class Csv<T> {
    private static final DateTimeFormatter FILE_TIME = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");
    private final Grid<T> grid;
    private final Map<Grid.Column<T>, Function<T, String>> texts = new HashMap<>();

    Csv(Grid<T> grid) { this.grid = grid; }

    Grid<T> grid() { return grid; }

    /** The column's text in the CSV; a column without one is left out. */
    Grid.Column<T> text(Grid.Column<T> column, Function<T, String> text) {
        texts.put(column, text);
        return column;
    }

    String write() {
        var columns = grid.getColumns().stream().filter(c -> c.isVisible() && texts.containsKey(c)).toList();
        var out = new StringBuilder();
        line(out, columns.stream().map(Csv::label).toList());
        grid.getListDataView().getItems().forEach(item ->
                line(out, columns.stream().map(c -> texts.get(c).apply(item)).toList()));
        return out.toString();
    }

    /** A download icon for the page as it is when clicked. */
    Anchor download(Supplier<String> fileName) {
        DownloadHandler handler = DownloadHandler.fromInputStream(event -> {
            var csv = new String[2];
            // Read the grid under the session lock, as any change to it is made.
            event.getSession().accessSynchronously(() -> {
                csv[0] = write();
                csv[1] = fileName.get();
            });
            // The byte order mark tells spreadsheets the file is UTF-8.
            byte[] bytes = ("\uFEFF" + csv[0]).getBytes(StandardCharsets.UTF_8);
            return new DownloadResponse(new ByteArrayInputStream(bytes), csv[1], "text/csv; charset=utf-8", bytes.length);
        });
        var link = new Anchor();
        // The link's URL needs the UI: set it when the link first shows.
        link.addAttachListener(e -> {
            if (!link.getElement().hasAttribute("href")) link.setHref(handler, AttachmentType.DOWNLOAD);
        });
        link.add(VaadinIcon.DOWNLOAD.create());
        link.addClassName("csv");
        link.getElement().setAttribute("title", "Download this page as CSV");
        link.getElement().setAttribute("aria-label", "Download this page as CSV");
        return link;
    }

    static String fileName(String topic, String what, Instant now, ZoneId zone) {
        return topic + "-" + what + "-" + FILE_TIME.format(now.atZone(zone)) + ".csv";
    }

    /** ISO-8601 with the offset of the zone the user picked. */
    static String time(Instant value, ZoneId zone) {
        return value == null ? null : DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(value.atZone(zone));
    }

    private static <T> String label(Grid.Column<T> column) {
        // sortableHeaders replaces the header text with a component.
        return column.getHeaderComponent() != null ? column.getHeaderComponent().getElement().getText() : column.getHeaderText();
    }

    private static void line(StringBuilder out, List<String> cells) {
        for (int i = 0; i < cells.size(); i++) {
            if (i > 0) out.append(',');
            out.append(cell(cells.get(i)));
        }
        out.append("\r\n");
    }

    static String cell(String value) {
        if (value == null || value.isEmpty()) return "";
        // Full-width forms too: some spreadsheets read them as formulas (OWASP).
        if ("=+-@\t\r\n\uFF1D\uFF0B\uFF0D\uFF20".indexOf(value.charAt(0)) >= 0) value = "'" + value;
        if (value.chars().noneMatch(c -> c == ',' || c == '"' || c == '\r' || c == '\n')) return value;
        return '"' + value.replace("\"", "\"\"") + '"';
    }
}
