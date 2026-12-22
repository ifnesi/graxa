package io.graxa.dlq;

import com.vaadin.flow.component.Component;
import com.vaadin.flow.component.UI;
import com.vaadin.flow.component.select.Select;
import com.vaadin.flow.function.DeploymentConfiguration;
import com.vaadin.flow.server.StreamResourceRegistry;
import com.vaadin.flow.server.VaadinSession;
import com.vaadin.flow.component.ComponentUtil;
import com.vaadin.flow.component.AbstractField.ComponentValueChangeEvent;
import com.vaadin.flow.component.tabs.Tab;
import com.vaadin.flow.component.tabs.Tabs;
import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.checkbox.Checkbox;
import com.vaadin.flow.component.grid.Grid;
import org.apache.kafka.common.header.Header;
import com.vaadin.flow.component.grid.GridSortOrder;
import com.vaadin.flow.component.combobox.ComboBox;
import com.vaadin.flow.component.datetimepicker.DateTimePicker;
import com.vaadin.flow.component.textfield.TextField;
import com.vaadin.flow.data.value.ValueChangeMode;
import com.vaadin.flow.dom.DomEvent;
import com.vaadin.flow.internal.CurrentInstance;
import com.vaadin.flow.internal.nodefeature.ElementListenerMap;
import tools.jackson.databind.node.JsonNodeFactory;
import com.vaadin.flow.server.VaadinRequest;
import com.vaadin.flow.server.VaadinResponse;
import jakarta.servlet.http.Cookie;
import org.mockito.ArgumentCaptor;
import com.vaadin.flow.component.html.Anchor;
import com.vaadin.flow.component.html.Image;
import com.vaadin.flow.component.html.Div;
import com.vaadin.flow.component.details.Details;
import com.vaadin.flow.component.html.H4;
import com.vaadin.flow.component.html.H5;
import com.vaadin.flow.component.html.Paragraph;
import com.vaadin.flow.component.html.Pre;
import com.vaadin.flow.component.html.Span;
import com.vaadin.flow.component.masterdetaillayout.MasterDetailLayout;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.info.BuildProperties;
import org.springframework.util.unit.DataSize;

import java.time.*;
import java.util.*;
import java.util.stream.Stream;

import static io.graxa.dlq.AccessService.Availability.*;
import static io.graxa.dlq.DlqBrowserTest.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class MainLayoutTest {
    private final DlqProperties config = config(5, 10);
    private final AccessService access = mock(AccessService.class);
    private final DlqBrowser browser = mock(DlqBrowser.class);
    private final AuditService audit = mock(AuditService.class);
    private final HistoryService history = mock(HistoryService.class);
    private final RedriveService redrive = mock(RedriveService.class);
    private final DlqMessage good = message(0, 1, 10, "input");
    private final DlqMessage denied = message(0, 2, 20, "blocked");
    private final AuditRecord row = new AuditRecord("dead", 0, 1, "key", "bad", "input", 0, 4, 1, "tester", TO);
    private final Map<String, AccessService.Permission> topics = new HashMap<>();
    private final BuildProperties build = mock(BuildProperties.class);
    private MainLayout app;

    private final VaadinResponse response = mock(VaadinResponse.class);

    @BeforeEach void setup() {
        when(build.getVersion()).thenReturn("2.3.4");
        CurrentInstance.set(VaadinResponse.class, response);
        when(config.branding()).thenReturn(new DlqProperties.Branding("Queue monitor", "dev"));
        when(config.ui().defaultRange()).thenReturn(Duration.ofDays(1));
        when(config.ui().displayZone()).thenReturn(ZoneOffset.UTC);
        when(config.ui().messageDisplayLimit()).thenReturn(DataSize.ofBytes(100));
        when(config.ui().prettyPrintLimit()).thenReturn(DataSize.ofBytes(100));
        var full = new AccessService.Permission(false, true, true, true);
        topics.put("dead", full);
        topics.put("input", full);
        topics.put("audit", full);
        topics.put("blocked", new AccessService.Permission(false, true, true, false));
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(TO, null, Set.of(), true, topics,
                Map.of(new TopicPartition("dead", 0), 0L, new TopicPartition("input", 0), 0L)));
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class))).thenReturn(new DlqBrowser.Page(List.of(good, denied), Map.of(), null));
        when(browser.index(anyString(), any(), any())).thenReturn(index(2, Map.of()));
        when(history.page(anyString(), any(), any(), any(), any(), any(), anyInt())).thenReturn(result());
        app = new MainLayout(config, access, audit, browser, history, redrive, Clock.fixed(TO, ZoneOffset.UTC), () -> "tester", build);
    }

    @SafeVarargs
    private static DlqBrowser.Index index(int total, Map<Integer, Long>... starts) {
        return new DlqBrowser.Index(List.of(starts), total, Map.of(), null, Set.of(), Map.of());
    }

    /** A page read that starts at {@code start}. */
    private static DlqBrowser.Bounds startsAt(Map<Integer, Long> start) {
        return argThat(b -> b != null && b.start().equals(start));
    }

    private static HistoryService.Result result(HistoryService.Row... rows) {
        return new HistoryService.Result(List.of(rows), rows.length);
    }

    @AfterEach void clearUi() { CurrentInstance.clearAll(); }

    private Stream<Component> tree(Component root) {
        return Stream.concat(Stream.of(root), root.getChildren().flatMap(this::tree));
    }

    private <T> List<T> find(Component root, Class<T> type) {
        return tree(root).filter(type::isInstance).map(type::cast).toList();
    }

    private static final RedriveService.Result GOES = new RedriveService.Result(RedriveService.Outcome.OK, null, null);
    private static final RedriveService.Result REPEAT = new RedriveService.Result(RedriveService.Outcome.SKIPPED,
            "Re-driven by tester", RedriveService.Kind.REPEAT);
    private static final RedriveService.Result NO_WRITE = new RedriveService.Result(RedriveService.Outcome.SKIPPED,
            "No write access to blocked", RedriveService.Kind.PERMISSION);

    /** What the service's preview answers for the dialog: the dialog shows it, RedriveServiceTest checks it. */
    private void preview(Map<DlqMessage, RedriveService.Result> results) {
        var byLocation = new HashMap<DlqMessage.Location, RedriveService.Result>();
        results.forEach((message, result) -> byLocation.put(message.location(), result));
        when(redrive.preview(eq(AuditRecord.Action.REDRIVE), eq("dead"), anyList(), eq(false), isNull()))
                .thenReturn(byLocation);
    }

    private Button button(Component root, String text) {
        return find(root, Button.class).stream().filter(b -> text.equals(b.getText())).findFirst().orElseThrow();
    }

    @Test @SuppressWarnings("unchecked")
    void selectAllIncludesBlockedForArchiveButOnlyCountsEligibleForRedrive() {
        assertThat(app.getPageTitle()).isEqualTo("Queue monitor");
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("tester");
        assertThat(find(app, Div.class)).anyMatch(d -> d.hasClassName("access-banner") && d.getText().contains("blocked"));
        Grid<DlqMessage> grid = find(app, Grid.class).getFirst();
        assertThat(grid.getColumns().getFirst().getHeaderComponent().getElement().getText()).isEqualTo("Status");
        assertThat(grid.isItemSelectable(denied)).isTrue();
        assertThat(grid.getPartNameGenerator().apply(denied)).isEqualTo("blocked");
        assertThat(MainLayout.badge(app.statuses.status(denied, access.snapshot(), null)).getClassNames()).contains("badge", "error");
        assertThat(MainLayout.badge(app.statuses.status(good, access.snapshot(), null)).getClassNames()).contains("pending");
        button(app, "Select all on page").click();
        assertThat(grid.getSelectedItems()).containsExactlyInAnyOrder(good, denied);
        assertThat(button(app, "Archive (2)").isEnabled()).isTrue();
        assertThat(button(app, "Re-drive (1)").isEnabled()).isTrue();
        preview(Map.of(good, GOES, denied, NO_WRITE));
        var dialog = new RedriveDialog(app, List.of(good, denied), redrive, "tester");
        assertThat(dialog.getElement().getTextRecursively())
                .contains("1 of 2 will be re-driven · 1 skipped: 1 No write access to blocked");
        assertThat(dialog.confirm.isEnabled()).isTrue();
        grid.deselect(good);
        assertThat(button(app, "Archive (1)").isEnabled()).isTrue();
        assertThat(button(app, "Re-drive (0)").isEnabled()).isFalse();
    }

    @Test void archivedMessagesMustBeUnarchivedBeforeRedriveAndNotesStayPlainText() {
        var archived = AuditRecord.initial(good).withArchive(true, "alice", TO, "<b>done</b>");
        when(audit.find("dead", 0, 1)).thenReturn(archived);
        var status = app.statuses.status(good, access.snapshot(), archived);
        assertThat(status.selectable()).isFalse();
        assertThat(status.detail()).isEqualTo(Statuses.ARCHIVED_BLOCK);
        preview(Map.of(good, new RedriveService.Result(RedriveService.Outcome.SKIPPED, Statuses.ARCHIVED_BLOCK,
                RedriveService.Kind.INELIGIBLE)));
        var dialog = new RedriveDialog(app, List.of(good), redrive, "tester");
        assertThat(dialog.confirm.isEnabled()).isFalse();
        assertThat(dialog.csv()).contains("key-1,dead:0:1,,Archived by alice: <b>done</b>");
        assertThat(find(dialog, Checkbox.class)).isEmpty();
        var both = row.withArchive(true, "alice", TO, "done");
        var badges = find(app.badges(app.statuses.status(good, access.snapshot(), both), both), Span.class);
        assertThat(badges).extracting(Span::getText).containsExactly("Re-driven", "Archived");
        assertThat(badges.getLast().getElement().getAttribute("title")).contains("alice", app.time(TO), "done");
        when(browser.read("dead", good.location())).thenReturn(Optional.of(good));
        app.open(good.location(), null);
        var drawer = find(app, MasterDetailLayout.class).getFirst().getDetail();
        assertThat(button(drawer, "Unarchive").isEnabled()).isTrue();
        assertThat(button(drawer, "Re-drive this message").isEnabled()).isFalse();
        assertThat(drawer.getElement().getTextRecursively()).contains(Statuses.ARCHIVED_BLOCK);
        assertThat(drawer.getElement().getOuterHTML()).contains("&lt;b&gt;done&lt;/b&gt;");
    }

    @Test void archiveConfirmationIncludesBlockedRowsAndLimitsNotes() {
        var dialog = new ArchiveDialog(app, List.of(denied), redrive, "tester", true);
        var note = find(dialog, com.vaadin.flow.component.textfield.TextArea.class).getFirst();
        assertThat(dialog.getHeaderTitle()).isEqualTo("Confirm Archive");
        assertThat(dialog.confirm.isDisableOnClick()).isTrue();
        assertThat(dialog.getFooter().getElement().getTextRecursively()).contains("Cancel", "Archive");
        assertThat(dialog.getElement().getTextRecursively()).contains("Archive 1 selected message?", "keep their existing note");
        assertThat(dialog.csv()).isEqualTo("Key,DLQ record\r\nkey-2,dead:0:2\r\n");
        assertThat(dialog.getWidth()).isEqualTo("80vw");
        assertThat(dialog.getHeight()).isEqualTo("80vh");
        // typing sends nothing to the server: the browser caps the text and shows the n/limit counter
        assertThat(note.getValueChangeMode()).isEqualTo(ValueChangeMode.ON_CHANGE);
        assertThat(note.getMaxLength()).isEqualTo(500);
        note.setValue("x".repeat(520));
        assertThat(note.isInvalid()).isTrue();
        assertThat(note.getErrorMessage()).contains("500");
        assertThat(dialog.confirm.isEnabled()).isFalse();
        note.setValue("x".repeat(500));
        assertThat(note.isInvalid()).isFalse();
        assertThat(dialog.confirm.isEnabled()).isTrue();
        note.setValue("done");
        when(redrive.archive("dead", List.of(denied.location()), true, "tester", "done"))
                .thenReturn(Map.of(denied.location(), new RedriveService.Result(RedriveService.Outcome.SKIPPED, "already archived", RedriveService.Kind.INELIGIBLE)));
        dialog.confirm.click();
        verify(redrive).archive("dead", List.of(denied.location()), true, "tester", "done");
        assertThat(dialog.getHeaderTitle()).isEqualTo("Archive results");
        assertThat(dialog.getElement().getTextRecursively()).contains("1 skipped").doesNotContain("selected message?");
        assertThat(dialog.csv()).isEqualTo("Key,DLQ record,Outcome,Reason\r\nkey-2,dead:0:2,Skipped,already archived\r\n");
        assertThat(dialog.getFooter().getElement().getTextRecursively()).isEqualTo("Close");
        assertThat(dialog.getFooter().getElement().getChildren().flatMap(e -> e.getComponent().stream())
                .filter(Anchor.class::isInstance).map(c -> c.getElement().getAttribute("title")))
                .containsExactly("Download this page as CSV");
        var undo = new ArchiveDialog(app, List.of(denied), redrive, "tester", false);
        assertThat(undo.getElement().getTextRecursively()).contains("Re-drive details are kept");
        assertThat(undo.confirm.getText()).isEqualTo("Unarchive");
        assertThat(find(undo, com.vaadin.flow.component.textfield.TextArea.class)).isEmpty();
    }

    @Test @SuppressWarnings("unchecked")
    void filtersReachTheScannerAndHistoryAndUnarchiveCountsOnlyArchivedRows() {
        when(audit.find("dead", 0, 2)).thenReturn(AuditRecord.initial(denied).withArchive(true, "alice", TO, null));
        ComboBox<DlqBrowser.StatusFilter> status = find(app, ComboBox.class).stream()
                .filter(c -> "Status".equals(c.getLabel())).findFirst().orElseThrow();
        assertThat(status.getValue()).as("empty, like the other filters").isNull();
        assertThat(status.getListDataView().getItems()).doesNotContain(DlqBrowser.StatusFilter.ALL);
        status.setValue(DlqBrowser.StatusFilter.BLOCKED);
        verify(browser).page(eq("dead"), argThat(q -> q.status() == DlqBrowser.StatusFilter.BLOCKED), startsAt(Map.of()));
        button(app, "Select all on page").click();
        assertThat(button(app, "Unarchive (1)").isEnabled()).isTrue();
        clearInvocations(browser);
        status.clear();
        verify(browser).page(eq("dead"), argThat(q -> q.status() == DlqBrowser.StatusFilter.ALL), startsAt(Map.of()));
        find(app, Tabs.class).getFirst().setSelectedIndex(1);
        ComboBox<AuditRecord.Action> action = find(app, ComboBox.class).stream()
                .filter(c -> "Action".equals(c.getLabel())).findFirst().orElseThrow();
        action.setValue(AuditRecord.Action.UNARCHIVE);
        verify(history).page(eq("dead"), any(), any(), isNull(), isNull(), eq(AuditRecord.Action.UNARCHIVE), eq(0));
    }

    @Test void repeatsAreAvailableButExcludedFromDefaultCount() {
        var fresh = message(0, 3, 30, "input");
        when(audit.find("dead", 0, 1)).thenReturn(row);
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class))).thenReturn(
                new DlqBrowser.Page(List.of(good, denied, fresh), Map.of(), null));
        app.refresh();
        button(app, "Select all on page").click();
        assertThat(button(app, "Re-drive (1)").isEnabled()).isTrue();
        this.<DlqMessage>activeGrid().deselect(fresh);
        assertThat(button(app, "Re-drive again (1)").isEnabled()).isTrue();
        preview(Map.of(good, REPEAT, denied, NO_WRITE));
        var dialog = new RedriveDialog(app, List.of(good, denied), redrive, "tester");
        assertThat(dialog.confirm.isEnabled()).isFalse();
        find(dialog, Checkbox.class).getFirst().setValue(true);
        assertThat(dialog.confirm.isEnabled()).isTrue();
    }

    @Test void drawerShowsReDrivesAndBindsEscapeToClose() {
        when(browser.read("dead", good.location())).thenReturn(Optional.of(good));
        app.open(good.location(), null);
        var split = find(app, MasterDetailLayout.class).getFirst();
        var drawer = (MessageDrawer) split.getDetail();
        assertThat(find(drawer, Span.class)).extracting(Span::getText)
                .containsSubsequence("Re-drives", "0");
        assertThat(drawer.escape.getKey().matches("Escape")).isTrue();
        var close = button(drawer, "Close");
        assertThat(drawer.escape.getLifecycleOwner()).isSameAs(close);
        close.click();
        assertThat(split.getDetail()).isNull();
    }

    @Test void copyRequestsWholeValueOnlyOnClickAndShowAllExpandsPreview() {
        var raw = "x".repeat(200);
        var record = new ConsumerRecord<byte[], byte[]>("dead", 0, 1, null, raw.getBytes(UTF_8));
        var drawer = new MessageDrawer(app, new DlqMessage(DLQ, record), null, "dead", AVAILABLE, null);
        var code = find(drawer, Pre.class).getLast();
        assertThat(code.getText()).isEqualTo(raw.substring(0, 100));

        var session = mock(VaadinSession.class);
        var deployment = mock(DeploymentConfiguration.class);
        when(session.hasLock()).thenReturn(true);
        when(session.getResourceRegistry()).thenReturn(new StreamResourceRegistry(session));
        when(session.getConfiguration()).thenReturn(deployment);
        when(deployment.isProductionMode()).thenReturn(true);
        var ui = new UI();
        ui.getInternals().setSession(session);
        UI.setCurrent(ui);
        ui.add(drawer);
        ui.getInternals().getStateTree().runExecutionsBeforeClientResponse();
        ui.getInternals().dumpPendingJavaScriptInvocations();
        button(drawer, "Copy").click();
        ui.getInternals().getStateTree().runExecutionsBeforeClientResponse();
        assertThat(ui.getInternals().dumpPendingJavaScriptInvocations())
                .anyMatch(call -> call.getInvocation().getParameters().contains(raw));
        assertThat(code.getText()).hasSize(100);
        button(drawer, "Show all").click();
        assertThat(code.getText()).isEqualTo(raw);
    }

    @Test void pagerShowsTheTotalAndOpensAnyPageAtItsStart() {
        when(config.ui().pageSize()).thenReturn(1);
        var later = message(0, 5, 30, "input");
        var second = Map.of(0, 2L);
        var third = Map.of(0, 5L);
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(index(3, Map.of(0, 1L), second, third));
        when(browser.page(eq("dead"), any(), startsAt(Map.of(0, 1L)))).thenReturn(new DlqBrowser.Page(List.of(good), second, null));
        when(browser.page(eq("dead"), any(), startsAt(second))).thenReturn(new DlqBrowser.Page(List.of(denied), third, null));
        when(browser.page(eq("dead"), any(), startsAt(third))).thenReturn(new DlqBrowser.Page(List.of(later), Map.of(), null));
        app.refresh();
        clearInvocations(browser);
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("1-1 of 3 messages");
        assertThat(find(app, Pager.class)).singleElement().satisfies(pager -> {
            assertThat(find(pager, Button.class)).extracting(Button::getText).containsExactly("Previous", "1", "2", "3", "Next");
            assertThat(button(pager, "Previous").isEnabled()).isFalse();
            assertThat(button(pager, "1").hasClassName("current")).isTrue();
        });
        @SuppressWarnings("unchecked")
        Select<Integer> jump = find(app, Select.class).stream().filter(c -> c.hasClassName("page-jump")).findFirst().orElseThrow();
        jump.setValue(2);
        verify(browser, never()).page(eq("dead"), any(), startsAt(third));
        ComponentUtil.fireEvent(jump, new ComponentValueChangeEvent<>(jump, jump, 0, true));
        verify(browser).page(eq("dead"), any(), startsAt(third));
        button(app, "1").click();
        button(app, "3").click();
        verify(browser, times(2)).page(eq("dead"), any(), startsAt(third));
        assertThat(this.<DlqMessage>activeGrid().getListDataView().getItems()).containsExactly(later);
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("3-3 of 3 messages");
        assertThat(button(app, "Next").isEnabled()).isFalse();
        button(app, "Previous").click();
        verify(browser).page(eq("dead"), any(), startsAt(second));
        assertThat(this.<DlqMessage>activeGrid().getListDataView().getItems()).containsExactly(denied);
        // Refresh counts again but stays on the page being read.
        refresh().click();
        verify(browser).index(eq("dead"), any(), isNull());
        verify(browser, times(2)).page(eq("dead"), any(), startsAt(second));
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("2-2 of 3 messages");
        assertThat(button(app, "2").hasClassName("current")).isTrue();
        // A page that no longer exists after the recount falls back to the last one.
        button(app, "3").click();
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(index(2, Map.of(0, 1L), second));
        refresh().click();
        verify(browser, times(3)).page(eq("dead"), any(), startsAt(second));
        assertThat(button(app, "2").hasClassName("current")).isTrue();
        // A new filter starts again at page 1.
        find(app, TextField.class).getFirst().setValue("key");
        verify(browser, times(2)).page(eq("dead"), any(), startsAt(Map.of(0, 1L)));
        assertThat(button(app, "1").hasClassName("current")).isTrue();
    }

    @Test void pageNumbersKeepTheEndsAndTheNeighboursOfTheCurrentPage() {
        int gap = Pager.GAP;
        assertThat(Pager.numbers(0, 1)).containsExactly(0);
        assertThat(Pager.numbers(3, 7)).containsExactly(0, 1, 2, 3, 4, 5, 6);
        assertThat(Pager.numbers(0, 10)).containsExactly(0, 1, 2, 3, gap, 9);
        assertThat(Pager.numbers(2, 10)).containsExactly(0, 1, 2, 3, gap, 9);
        assertThat(Pager.numbers(5, 10)).containsExactly(0, gap, 4, 5, 6, gap, 9);
        assertThat(Pager.numbers(6, 10)).containsExactly(0, gap, 5, 6, 7, gap, 9);
        assertThat(Pager.numbers(7, 10)).containsExactly(0, gap, 6, 7, 8, 9);
        assertThat(Pager.numbers(9, 10)).containsExactly(0, gap, 6, 7, 8, 9);
    }

    @Test void selectedTabCookieRestoresHistoryAndRejectsUnknownTabs() {
        find(app, Tabs.class).getFirst().setSelectedIndex(1);
        var saved = ArgumentCaptor.forClass(Cookie.class);
        verify(response).addCookie(saved.capture());
        var cookie = saved.getValue();
        assertThat(cookie.getName()).isEqualTo("dlq-tab");
        assertThat(cookie.getValue()).isEqualTo("history");
        assertThat(cookie.getMaxAge()).isEqualTo(365 * 24 * 3600);
        assertThat(cookie.getPath()).isEqualTo("/");
        assertThat(cookie.getAttribute("SameSite")).isEqualTo("Strict");
        reload(cookie);
        assertThat(find(app, Tabs.class).getFirst().getSelectedTab().getLabel()).isEqualTo("History");
        find(app, Tabs.class).getFirst().setSelectedIndex(0);
        verify(response).addCookie(argThat(c -> c.getName().equals("dlq-tab") && c.getValue().equals("messages")));
        reload(new Cookie("dlq-tab", "unknown"));
        assertThat(find(app, Tabs.class).getFirst().getSelectedTab().getLabel()).isEqualTo("Messages");
    }

    @Test void disabledDriveHasAMutedStyle() throws Exception {
        assertThat(button(app, "Re-drive (0)").isEnabled()).isFalse();
        try (var resource = getClass().getResourceAsStream("/META-INF/resources/dlq.css")) {
            assertThat(new String(resource.readAllBytes(), UTF_8))
                    .contains("vaadin-button.primary:not([disabled])")
                    .contains("vaadin-button.primary[disabled]").doesNotContain("vaadin-button.primary {");
        }
    }

    @Test @SuppressWarnings("unchecked")
    void zoneChangeRedrawsGridInPlaceAndRebuildsBannersAndUpdatesOpenDrawer() {
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(FROM, TO, Set.of("input"), true,
                topics, Map.of(new TopicPartition("dead", 0), 0L)));
        when(browser.read("dead", good.location())).thenReturn(Optional.of(good));
        when(audit.find("dead", 0, 1)).thenReturn(row);
        app.open(good.location(), null);
        var split = find(app, MasterDetailLayout.class).getFirst();
        var drawer = split.getDetail();
        Grid<DlqMessage> grid = activeGrid();
        grid.select(good);
        assertThat(button(app, "Archive (1)").isEnabled()).isTrue();
        ComboBox<String> zone = find(app, ComboBox.class).stream().filter(c -> c.hasClassName("time-zone"))
                .findFirst().orElseThrow();
        zone.setValue("Asia/Tokyo");
        assertThat(activeGrid()).isSameAs(grid);
        assertThat(split.getDetail()).isSameAs(drawer);
        assertThat(drawer.getElement().getTextRecursively()).contains("09:00:00.010", "09:00:00.040");
        assertThat(find(app, Div.class)).anyMatch(d -> d.hasClassName("access-banner")
                && d.getText().contains("09:00:00.010") && d.getText().contains("09:00:00.040"));
        // A redraw keeps the selection and its actions; a refresh starts without one.
        assertThat(grid.getSelectedItems()).containsExactly(good);
        assertThat(button(app, "Archive (1)").isEnabled()).isTrue();
        app.refresh();
        assertThat(grid.getSelectedItems()).isEmpty();
        assertThat(button(app, "Archive (0)").isEnabled()).isFalse();
    }

    @Test void aFailedLoadClearsTheSelectionAndAZoneChangeNeverShowsAnOldPage() {
        when(browser.index(eq("dead"), any(), any())).thenReturn(index(4, Map.of(), Map.of(0, 5L)));
        app.refresh();
        var messages = find(app, MessagesView.class).getFirst();
        Grid<DlqMessage> grid = activeGrid();
        grid.select(good);
        assertThat(messages.idle()).isFalse();

        // Page 2 cannot be read: the selection goes with the page, so auto-refresh can recover.
        when(browser.page(eq("dead"), any(), startsAt(Map.of(0, 5L))))
                .thenThrow(new org.apache.kafka.common.errors.TimeoutException("down"));
        button(find(app, Pager.class).getFirst(), "2").click();
        assertThat(shownGrids()).isEmpty();
        assertThat(grid.getSelectedItems()).isEmpty();
        assertThat(messages.idle()).isTrue();

        // A time-zone change then loads page 2 again instead of showing page 1's records.
        clearInvocations(browser);
        ComboBox<String> zone = find(app, ComboBox.class).stream().filter(c -> c.hasClassName("time-zone"))
                .findFirst().orElseThrow();
        zone.setValue("Asia/Tokyo");
        verify(browser).page(eq("dead"), any(), startsAt(Map.of(0, 5L)));
        assertThat(shownGrids()).isEmpty();
        assertThat(find(app, Span.class)).extracting(Span::getText).doesNotContain("1-2 of 4 messages", "3-4 of 4 messages");
        assertThat(find(app, Div.class)).anyMatch(d -> d.getText().contains("Cannot load dead (TimeoutException)"));
    }

    @Test void switchingTabsForgetsTheRowsOfTheTabLeftAndRefillsTheOneShown() {
        when(history.page(eq("dead"), any(), any(), any(), any(), any(), anyInt()))
                .thenReturn(result(new HistoryService.Row(row, AVAILABLE, AVAILABLE)));
        app.refresh();
        Grid<DlqMessage> messages = activeGrid();
        assertThat(messages.getListDataView().getItems()).containsExactly(denied, good);
        var tabs = find(app, Tabs.class).getFirst();
        tabs.setSelectedIndex(1);
        Grid<HistoryService.Row> entries = activeGrid();
        assertThat(entries).isNotSameAs(messages);
        assertThat(messages.getListDataView().getItems()).isEmpty();
        assertThat(entries.getListDataView().getItems()).hasSize(1);
        tabs.setSelectedIndex(0);
        assertThat(activeGrid()).isSameAs(messages);
        assertThat(entries.getListDataView().getItems()).isEmpty();
        assertThat(messages.getListDataView().getItems()).containsExactly(denied, good);
    }

    @Test void eachPageDownloadsAsCsvInTheGridsSortOrder() {
        when(history.page(eq("dead"), any(), any(), any(), any(), any(), anyInt()))
                .thenReturn(result(new HistoryService.Row(row, AVAILABLE, AVAILABLE)));
        app.refresh();
        assertThat(find(app, Anchor.class)).anyMatch(a -> "Download this page as CSV".equals(a.getElement().getAttribute("title")));
        var messages = find(app, MessagesView.class).getFirst();
        var lines = messages.csv().split("\r\n");
        // The default DLQ has no key column, so neither has its CSV.
        assertThat(lines[0]).isEqualTo("Status,Record time,Key,Writer,Reason,Source · partition · offset,Re-drives");
        assertThat(lines).hasSize(3);
        assertThat(lines[1]).contains(",blocked · ").matches(".*,\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d.*");
        Grid<DlqMessage> grid = activeGrid();
        grid.sort(GridSortOrder.asc(grid.getColumnByKey("recordTime")).build());
        assertThat(messages.csv().split("\r\n")[1]).contains(",input · ");
        find(app, Tabs.class).getFirst().setSelectedIndex(1);
        assertThat(find(app, HistoryView.class).getFirst().csv()).startsWith("Time,Action,By,Key,Reason,Re-drives,"
                + "DLQ partition · offset,Target · partition · offset,DLQ record,Re-driven copy\r\n")
                .endsWith(",Available,Available\r\n");
    }

    @Test @SuppressWarnings("unchecked")
    void resultsCountEachOutcomeAndSortByIt() {
        var fresh = message(0, 3, 30, "input");
        var selected = List.of(good, denied, fresh);
        preview(Map.of(good, GOES, denied, GOES, fresh, GOES));
        var dialog = new RedriveDialog(app, selected, redrive, "tester");
        when(redrive.redrive(eq("dead"), any(), eq(false), eq("tester"))).thenReturn(Map.of(
                good.location(), new RedriveService.Result(RedriveService.Outcome.OK, null, null),
                denied.location(), new RedriveService.Result(RedriveService.Outcome.SKIPPED, "Expired", RedriveService.Kind.UNAVAILABLE),
                fresh.location(), new RedriveService.Result(RedriveService.Outcome.FAILED, null, RedriveService.Kind.PERMISSION)));
        dialog.confirm.click();
        assertThat(dialog.getElement().getTextRecursively()).contains("1 re-driven · 1 skipped · 1 failed");
        assertThat(dialog.csv()).startsWith("Key,DLQ record,Outcome,Reason\r\n")
                .contains(",Re-driven,OK\r\n", ",Skipped,Expired\r\n", ",Failed,\r\n");
        Grid<DlqMessage> table = find(dialog, Grid.class).getFirst();
        table.sort(GridSortOrder.asc(table.getColumns().get(2)).build());
        assertThat(dialog.csv().split("\r\n")).extracting(line -> line.split(",")[2])
                .containsExactly("Outcome", "Failed", "Re-driven", "Skipped");
        preview(Map.of(good, GOES));
        var clean = new RedriveDialog(app, List.of(good), redrive, "tester");
        when(redrive.redrive("dead", List.of(good.location()), false, "tester"))
                .thenReturn(Map.of(good.location(), new RedriveService.Result(RedriveService.Outcome.OK, null, null)));
        clean.confirm.click();
        assertThat(clean.csv()).isEqualTo("Key,DLQ record,Outcome,Reason\r\nkey-1,dead:0:1,Re-driven,OK\r\n");
    }

    @Test void aCountMoreWhosePageFailsKeepsTheShownPageAndItsCount() {
        var partial = new DlqBrowser.Index(List.of(Map.of()), 2, Map.of(0, 5L), FROM, Set.of(), Map.of(0, 9L));
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(partial);
        when(browser.index(eq("dead"), any(), eq(partial)))
                .thenReturn(new DlqBrowser.Index(List.of(Map.of()), 2, Map.of(), null, Set.of(), Map.of(0, 9L)));
        app.refresh();
        Grid<DlqMessage> grid = activeGrid();
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class)))
                .thenThrow(new org.apache.kafka.common.errors.TimeoutException("down"));
        button(app, "Count more").click();
        assertThat(find(app, Div.class)).anyMatch(d -> d.getText().contains("Cannot count more of dead (TimeoutException)"));
        assertThat(shownGrids()).containsExactly(grid);
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("1-2 of 2+ messages");
        assertThat(button(app, "Count more").isEnabled()).isTrue();

        // A time-zone redraw shows the same page with the same (old) count.
        ComboBox<String> zone = find(app, ComboBox.class).stream().filter(c -> c.hasClassName("time-zone"))
                .findFirst().orElseThrow();
        zone.setValue("Asia/Tokyo");
        assertThat(grid.getListDataView().getItems()).containsExactly(denied, good);
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("1-2 of 2+ messages");
    }

    @Test void aCountMoreThatStopsEarlyIsNotCarriedIntoTheNextLoad() {
        var partial = new DlqBrowser.Index(List.of(Map.of()), 2, Map.of(0, 5L), FROM, Set.of(), Map.of(0, 9L));
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(partial);
        app.refresh();
        var ready = access.snapshot();
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(null, null, Set.of(), false, Map.of(), Map.of()));
        button(app, "Count more").click();
        assertThat(find(app, Div.class)).anyMatch(d -> d.getText().contains("Waiting for the audit snapshot"));
        when(access.snapshot()).thenReturn(ready);
        clearInvocations(browser);
        app.refresh();
        verify(browser, never()).index(eq("dead"), any(), eq(partial));
        verify(browser).index(eq("dead"), any(), isNull());
    }

    @Test void shortBadgeKeepsUserAndTimeInTooltip() {
        var badge = MainLayout.badge(app.statuses.status(good, access.snapshot(), row));
        assertThat(badge.getText()).isEqualTo("Re-driven");
        assertThat(badge.getElement().getAttribute("title"))
                .isEqualTo("Re-driven by tester at " + app.time(row.redrivenAt()));
    }

    @SuppressWarnings("unchecked")
    private <T> Grid<T> activeGrid() {
        return find(app, Grid.class).getFirst();
    }

    /** Grids the person can see: the results stay in the page, hidden, when a load shows none. */
    private List<Grid<?>> shownGrids() {
        return find(app, Grid.class).stream().<Grid<?>>map(g -> g).filter(g -> {
            for (Optional<Component> c = Optional.of(g); c.isPresent(); c = c.get().getParent())
                if (!c.get().isVisible()) return false;
            return true;
        }).toList();
    }

    @Test void aFailedCountMoreKeepsTheShownPageWithoutReadingItAgain() {
        var partial = new DlqBrowser.Index(List.of(Map.of()), 2, Map.of(0, 5L), FROM, Set.of(), Map.of(0, 9L));
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(partial);
        when(browser.index(eq("dead"), any(), eq(partial)))
                .thenThrow(new org.apache.kafka.common.errors.TimeoutException("down"));
        app.refresh();
        Grid<DlqMessage> grid = activeGrid();
        assertThat(grid.getListDataView().getItems()).containsExactly(denied, good);

        // Kafka stays down: reading the page again would fail too, so the page stays as it is.
        clearInvocations(browser);
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class)))
                .thenThrow(new org.apache.kafka.common.errors.TimeoutException("down"));
        button(app, "Count more").click();
        verify(browser, never()).page(any(), any(), any(DlqBrowser.Bounds.class));
        assertThat(find(app, Div.class)).anyMatch(d -> d.getText().contains("Cannot count more of dead (TimeoutException)"));
        assertThat(shownGrids()).containsExactly(grid);
        assertThat(grid.getListDataView().getItems()).containsExactly(denied, good);
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("1-2 of 2+ messages");
        assertThat(button(app, "Count more").isEnabled()).isTrue();

        // A refresh updates the same grid in place.
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class)))
                .thenReturn(new DlqBrowser.Page(List.of(good), Map.of(), null));
        app.refresh();
        assertThat(activeGrid()).isSameAs(grid);
        assertThat(grid.getListDataView().getItems()).containsExactly(good);
    }

    private void reload(Cookie... cookies) {
        var request = mock(VaadinRequest.class);
        when(request.getCookies()).thenReturn(cookies);
        CurrentInstance.set(VaadinRequest.class, request);
        app = new MainLayout(config, access, audit, browser, history, redrive,
                Clock.fixed(TO, ZoneOffset.UTC), () -> "tester", build);
    }

    @Test void sortSurvivesFilterRefreshAndNextPageWithoutChangingTheCursor() {
        var cursor = Map.of(0, 3L);
        var later = message(0, 3, 30, "input");
        when(browser.page(eq("dead"), any(), startsAt(Map.of()))).thenReturn(
                new DlqBrowser.Page(List.of(good, denied), cursor, null));
        when(browser.page(eq("dead"), any(), startsAt(cursor))).thenReturn(
                new DlqBrowser.Page(List.of(denied, later), Map.of(), null));
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(index(10, Map.of(), cursor));
        Grid<DlqMessage> grid = activeGrid();
        grid.sort(GridSortOrder.desc(grid.getColumnByKey("recordTime")).build());
        find(app, TextField.class).getFirst().setValue("key");
        assertThat(this.<DlqMessage>activeGrid().getListDataView().getItems()).containsExactly(denied, good);
        refresh().click();
        assertThat(this.<DlqMessage>activeGrid().getListDataView().getItems()).containsExactly(denied, good);
        button(app, "Next").click();
        assertThat(this.<DlqMessage>activeGrid().getListDataView().getItems()).containsExactly(later, denied);
        verify(response, only()).addCookie(any());
    }

    @Test void independentSortCookiesSurviveTabChangesAndReload() {
        var latest = new HistoryService.Row(row, AVAILABLE, AVAILABLE);
        var earlier = new HistoryService.Row(row.withArchive(true, "user", FROM, null), AVAILABLE, AVAILABLE);
        when(history.page(eq("dead"), any(), any(), any(), any(), any(), eq(0))).thenReturn(result(latest, earlier));
        Grid<DlqMessage> messages = activeGrid();
        messages.sort(GridSortOrder.desc(messages.getColumnByKey("recordTime")).build());
        find(app, Tabs.class).getFirst().setSelectedIndex(1);
        Grid<HistoryService.Row> actions = activeGrid();
        assertThat(actions.getSortOrder()).isEmpty();
        actions.sort(GridSortOrder.asc(actions.getColumnByKey("actionTime")).build());
        var cookies = ArgumentCaptor.forClass(Cookie.class);
        verify(response, times(3)).addCookie(cookies.capture());
        var saved = cookies.getAllValues().stream().filter(c -> c.getName().startsWith("dlq-sort")).toList();
        assertThat(saved).extracting(Cookie::getName).containsExactly("dlq-sort-messages", "dlq-sort-history");
        assertThat(saved).extracting(Cookie::getValue).containsExactly("recordTime.desc", "actionTime.asc");
        for (var cookie : saved) {
            assertThat(cookie.getSecure()).isTrue();
            assertThat(cookie.isHttpOnly()).isTrue();
            assertThat(cookie.getPath()).isEqualTo("/");
            assertThat(cookie.getAttribute("SameSite")).isEqualTo("Strict");
            assertThat(cookie.getMaxAge()).isEqualTo(365 * 24 * 3600);
        }
        for (boolean reload : List.of(false, true)) {
            if (reload) reload(saved.toArray(Cookie[]::new));
            var tabs = find(app, Tabs.class).getFirst();
            tabs.setSelectedIndex(0);
            assertThat(this.<DlqMessage>activeGrid().getListDataView().getItems()).containsExactly(denied, good);
            tabs.setSelectedIndex(1);
            assertThat(this.<HistoryService.Row>activeGrid().getListDataView().getItems()).containsExactly(earlier, latest);
        }
        verify(response, times(2)).addCookie(argThat(c -> c.getName().startsWith("dlq-sort")));
    }

    @Test void clearingSortDeletesCookieAndRestoresNewestFirst() {
        reload(new Cookie("dlq-sort-messages", "recordTime.desc"));
        Grid<DlqMessage> grid = activeGrid();
        grid.sort(List.of());
        assertThat(grid.getListDataView().getItems()).containsExactly(denied, good);
        var deleted = ArgumentCaptor.forClass(Cookie.class);
        verify(response, only()).addCookie(deleted.capture());
        assertThat(deleted.getValue().getName()).isEqualTo("dlq-sort-messages");
        assertThat(deleted.getValue().getMaxAge()).isZero();
        assertThat(deleted.getValue().getPath()).isEqualTo("/");
        refresh().click();
        assertThat(activeGrid().getSortOrder()).isEmpty();
    }

    @Test void unknownOrMalformedSortPreferencesUseDefaultOrder() {
        for (var value : List.of("", "missing.asc", "key", "key.sideways", "key.desc.extra", "Record time.asc")) {
            reload(new Cookie("dlq-sort-messages", value), new Cookie("dlq-sort-history", value));
            assertThat(activeGrid().getSortOrder()).isEmpty();
            assertThat(this.<DlqMessage>activeGrid().getListDataView().getItems()).containsExactly(denied, good);
            find(app, Tabs.class).getFirst().setSelectedIndex(1);
            assertThat(activeGrid().getSortOrder()).isEmpty();
        }
        verify(response, never()).addCookie(argThat(c -> c.getName().startsWith("dlq-sort")));
    }

    private <T> void checkPageSort(Grid<T> grid, T first, T second, String... reversed) {
        assertThat(grid.getSortOrder()).isEmpty();

        for (var column : grid.getColumns()) {
            var header = column.getHeaderComponent().getElement();
            assertThat(header.getAttribute("title")).isEqualTo("sorts this page");
            assertThat(column.isSortable()).isTrue();
            boolean reverse = List.of(reversed).contains(header.getText());
            grid.sort(GridSortOrder.asc(column).build());
            assertThat(grid.getListDataView().getItems()).as(header.getText() + " ASC")
                    .containsExactly(reverse ? second : first, reverse ? first : second);
            grid.sort(GridSortOrder.desc(column).build());
            assertThat(grid.getListDataView().getItems()).as(header.getText() + " DESC")
                    .containsExactly(reverse ? first : second, reverse ? second : first);
        }
    }

    @Test @SuppressWarnings("unchecked")
    void messagesSortOnlyThePageAndKeepTheCursor() {
        var later = message(1, 2, 20, "blocked");
        later.record().headers().remove("app.errors.topic").remove("app.errors.reason")
                .add("__connect.errors.topic", "blocked".getBytes(UTF_8));   // Connect sorts before graxa
        good.record().headers().add("app.errors.target.topic", "output".getBytes(UTF_8));
        when(audit.find("dead", 0, 1)).thenReturn(row.withArchive(false, "user", TO, null));
        var cursor = Map.of(0, 3L, 1, 5L);
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class))).thenReturn(new DlqBrowser.Page(List.of(good, later), cursor, null));
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(index(7, Map.of(), cursor));
        app.refresh();
        clearInvocations(browser);
        Grid<DlqMessage> grid = find(app, Grid.class).getFirst();
        assertThat(grid.getListDataView().getItems()).containsExactly(later, good);
        checkPageSort(grid, good, later, "Status", "Writer", "Source · partition · offset", "Re-drives");
        verifyNoInteractions(browser);
        button(app, "Next").click();
        verify(browser).page(eq("dead"), any(), startsAt(cursor));
    }

    @Test @SuppressWarnings("unchecked")
    void historySortsTimesNumbersAndBadgesLocally() {
        var older = new AuditRecord("dead", 0, 10, "second", "other", "input", 0, 12, 10, "user", FROM).withArchive(true, "user", FROM, null);
        var newest = new HistoryService.Row(row, EXPIRED, AVAILABLE);
        var oldest = new HistoryService.Row(older, AVAILABLE, NO_ACCESS);
        when(history.page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(0))).thenReturn(result(newest, oldest));
        find(app, Tabs.class).getFirst().setSelectedIndex(1);
        Grid<HistoryService.Row> grid = find(app, Grid.class).getFirst();
        assertThat(grid.getListDataView().getItems()).containsExactly(newest, oldest);
        checkPageSort(grid, newest, oldest, "Time", "Action", "DLQ record");
        verify(history, only()).page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(0));
    }

    @Test @SuppressWarnings("unchecked")
    void topicPickerDrivesBothViewsWithoutDuplicatingNavigation() {
        var other = new DlqProperties.Dlq("second",
                List.of("bad"), DlqProperties.ValueFormat.XML, List.of("input"));
        when(config.dlqs()).thenReturn(List.of(DLQ, other));
        topics.put("second", topics.get("dead"));
        when(browser.page(eq("second"), any(), any(DlqBrowser.Bounds.class))).thenReturn(new DlqBrowser.Page(List.of(), Map.of(), null));
        app = new MainLayout(config, access, audit, browser, history, redrive, Clock.fixed(TO, ZoneOffset.UTC), () -> "tester", build);
        var bar = find(app, Div.class).stream().filter(d -> d.hasClassName("topbar")).findFirst().orElseThrow();
        var tabs = find(bar, Tabs.class).getFirst();
        assertThat(find(bar.getComponentAt(0), Span.class)).extracting(Span::getText)
                .containsExactly(app.getPageTitle(), "v2.3.4");
        assertThat(bar.getComponentAt(1)).isSameAs(tabs);
        assertThat(find(bar, Div.class)).noneMatch(d -> d.hasClassName("topic-heading"));
        assertThat(find(app, Tab.class)).extracting(Tab::getLabel).containsExactly("Messages", "History");
        assertThat(tabs.getSelectedTab().getLabel()).isEqualTo("Messages");
        assertThat(tree(app)).noneMatch(c -> !c.getElement().isTextNode() && "drawer".equals(c.getElement().getAttribute("slot")));
        ComboBox<DlqProperties.Dlq> picker = find(app, ComboBox.class).stream()
                .filter(c -> "DLQ topic".equals(c.getLabel())).findFirst().orElseThrow();
        assertThat(picker.getListDataView().getItems()).containsExactly(DLQ, other);
        assertThat(picker.getItemLabelGenerator().apply(other)).isEqualTo("second");
        picker.setValue(other);
        verify(browser).page(eq("second"), any(), startsAt(Map.of()));
        tabs.setSelectedIndex(1);
        assertThat(tabs.getSelectedTab().getLabel()).isEqualTo("History");
        verify(history).page(eq("second"), any(), any(), isNull(), isNull(), isNull(), eq(0));
    }

    @SuppressWarnings("unchecked")
    private ComboBox<DlqMessage.Writer> writerFilter() {
        return find(app, ComboBox.class).stream().filter(c -> "Writer".equals(c.getLabel())).findFirst().orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private <T> ComboBox<T> combo(String label) {
        return find(app, ComboBox.class).stream().filter(c -> label.equals(c.getLabel())).findFirst().orElseThrow();
    }

    @Test void theWriterFilterSearchesAndFollowsTheFilterLifecycle() {
        var other = new DlqProperties.Dlq("second",
                List.of("bad"), DlqProperties.ValueFormat.XML, List.of("input"));
        when(config.dlqs()).thenReturn(List.of(DLQ, other));
        topics.put("second", topics.get("dead"));
        when(browser.page(eq("second"), any(), any(DlqBrowser.Bounds.class))).thenReturn(new DlqBrowser.Page(List.of(), Map.of(), null));
        app = new MainLayout(config, access, audit, browser, history, redrive, Clock.fixed(TO, ZoneOffset.UTC), () -> "tester", build);
        // DLQ has a source-header-prefix, so Other is offered; "second" has none.
        assertThat(writerFilter().getListDataView().getItems()).containsExactly(DlqMessage.Writer.values());
        writerFilter().setValue(DlqMessage.Writer.CONNECT);
        verify(browser).page(eq("dead"), argThat(q -> q.writer() == DlqMessage.Writer.CONNECT), startsAt(Map.of()));
        var tabs = find(app, Tabs.class).getFirst();
        tabs.setSelectedIndex(1);
        tabs.setSelectedIndex(0);
        assertThat(writerFilter().getValue()).isEqualTo(DlqMessage.Writer.CONNECT);
        clearInvocations(browser);
        writerFilter().clear();
        verify(browser).page(eq("dead"), argThat(q -> q.writer() == null), startsAt(Map.of()));
        writerFilter().setValue(DlqMessage.Writer.OTHER);
        combo("DLQ topic").setValue(other);
        assertThat(writerFilter().getValue()).as("Other is not offered on second").isNull();
        assertThat(writerFilter().getListDataView().getItems()).doesNotContain(DlqMessage.Writer.OTHER).hasSize(5);
        verify(browser).page(eq("second"), argThat(q -> q.writer() == null), startsAt(Map.of()));
    }

    @Test void switchingDlqKeepsTheFiltersThatApplyOnBothTabs() {
        var other = new DlqProperties.Dlq("second",
                List.of("bad"), DlqProperties.ValueFormat.XML, List.of("input"));
        when(config.dlqs()).thenReturn(List.of(DLQ, other));
        topics.put("second", topics.get("dead"));
        when(browser.page(eq("second"), any(), any(DlqBrowser.Bounds.class))).thenReturn(new DlqBrowser.Page(List.of(), Map.of(), null));
        app = new MainLayout(config, access, audit, browser, history, redrive, Clock.fixed(TO, ZoneOffset.UTC), () -> "tester", build);
        var tabs = find(app, Tabs.class).getFirst();
        // Messages: every filter set; then History: Action, a selected user and a typed, unselected target.
        this.<DlqBrowser.StatusFilter>combo("Status").setValue(DlqBrowser.StatusFilter.BLOCKED);
        writerFilter().setValue(DlqMessage.Writer.STREAMS);
        this.<String>combo("Reason").setValue("bad");
        this.<String>combo("Source topic").setValue("input");
        find(app, TextField.class).stream().filter(f -> "Key contains".equals(f.getLabel())).findFirst().orElseThrow().setValue("k-1");
        tabs.setSelectedIndex(1);
        assertThat(this.<AuditRecord.Action>combo("Action").getPlaceholder()).as("empty, like every filter").isNull();
        this.<AuditRecord.Action>combo("Action").setValue(AuditRecord.Action.REDRIVE);
        historyFilter("User").setValue("tester");
        var target = historyFilter("Target topic").getElement();
        target.getNode().getFeature(ElementListenerMap.class).fireEvent(new DomEvent(target, "history-search",
                JsonNodeFactory.instance.objectNode().put("event.detail", "inp")));
        clearInvocations(browser, history);

        // Switched on History: one search, History's, on the new DLQ, with its filters.
        combo("DLQ topic").setValue(other);
        verify(history).page(eq("second"), any(), any(), eq("tester"), eq("inp"), eq(AuditRecord.Action.REDRIVE), eq(0));
        verify(browser, never()).page(any(), any(), any(DlqBrowser.Bounds.class));
        assertThat(historyFilter("Target topic").getValue()).as("the typed text shows").isEqualTo("inp");
        // Messages, rebuilt while hidden, kept Status, Writer, Reason ("bad" is in second's reasons) and Key; not Source.
        tabs.setSelectedIndex(0);
        verify(browser).page(eq("second"), argThat(q -> q.status() == DlqBrowser.StatusFilter.BLOCKED
                && q.writer() == DlqMessage.Writer.STREAMS && "bad".equals(q.reason()) && q.source() == null
                && "k-1".equals(q.keyContains())), startsAt(Map.of()));
        // A kept filter still clears.
        clearInvocations(browser);
        this.<DlqBrowser.StatusFilter>combo("Status").clear();
        verify(browser).page(eq("second"), argThat(q -> q.status() == DlqBrowser.StatusFilter.ALL), startsAt(Map.of()));

        // A reason the new DLQ does not list is dropped; an empty Status stays empty.
        combo("DLQ topic").setValue(DLQ);
        this.<String>combo("Reason").setValue("other");
        combo("DLQ topic").setValue(other);
        assertThat(this.<String>combo("Reason").getValue()).isNull();
        assertThat(this.<DlqBrowser.StatusFilter>combo("Status").getValue()).isNull();
    }

    @Test @SuppressWarnings("unchecked")
    void timeZoneChoicePreservesInstantsAndListsEveryZone() {
        var fallback = ZoneId.of("America/Sao_Paulo");
        assertThat(Preferences.zone(null, "Asia/Tokyo", fallback)).isEqualTo(ZoneId.of("Asia/Tokyo"));
        assertThat(Preferences.zone(null, "invalid", fallback)).isEqualTo(fallback);
        assertThat(Preferences.zone("Europe/London", "Asia/Tokyo", fallback)).isEqualTo(ZoneId.of("Europe/London"));
        ComboBox<String> zones = find(app, ComboBox.class).stream()
                .filter(c -> c.hasClassName("time-zone")).findFirst().orElseThrow();
        assertThat(zones.getListDataView().getItems()).containsExactlyElementsOf(new TreeSet<>(ZoneId.getAvailableZoneIds()));
        var from = find(app, DateTimePicker.class).getFirst();
        var instant = from.getValue().atZone(app.zone).toInstant();
        zones.setValue("Asia/Tokyo");
        assertThat(from.getValue()).isEqualTo(LocalDateTime.ofInstant(instant, ZoneId.of("Asia/Tokyo")));
        assertThat(app.time(TO)).contains("09:00");
    }

    @Test @SuppressWarnings("unchecked")
    void switchingTabsSearchesAgainWithCurrentFiltersFreshTimeAndFirstPage() {
        var clock = mock(Clock.class);
        when(clock.instant()).thenReturn(TO);
        var cursor = Map.of(0, 2L);
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class))).thenReturn(new DlqBrowser.Page(List.of(good), cursor, null));
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(index(9, Map.of(), cursor));
        when(history.page(eq("dead"), any(), any(), any(), any(), any(), anyInt()))
                .thenReturn(new HistoryService.Result(Collections.nCopies(5, new HistoryService.Row(row, AVAILABLE, AVAILABLE)), 12));
        app = new MainLayout(config, access, audit, browser, history, redrive, clock, () -> "tester", build);
        var tabs = find(app, Tabs.class).getFirst();
        ComboBox<DlqBrowser.StatusFilter> status = find(app, ComboBox.class).stream()
                .filter(c -> "Status".equals(c.getLabel())).findFirst().orElseThrow();
        status.setValue(DlqBrowser.StatusFilter.ARCHIVED);
        button(app, "Next").click();
        verify(browser).page(eq("dead"), any(), startsAt(cursor));

        when(clock.instant()).thenReturn(TO.plusSeconds(1));
        tabs.setSelectedIndex(1);
        verify(history).page(eq("dead"), any(), eq(TO.plusSeconds(1)), any(), any(), isNull(), eq(0));
        ComboBox<AuditRecord.Action> action = find(app, ComboBox.class).stream()
                .filter(c -> "Action".equals(c.getLabel())).findFirst().orElseThrow();
        action.setValue(AuditRecord.Action.ARCHIVE);
        button(app, "Next").click();
        verify(history).page(eq("dead"), any(), any(), any(), any(), eq(AuditRecord.Action.ARCHIVE), eq(1));

        when(clock.instant()).thenReturn(TO.plusSeconds(2));
        tabs.setSelectedIndex(0);
        verify(browser).page(eq("dead"), argThat(q -> q.status() == DlqBrowser.StatusFilter.ARCHIVED
                && q.to().equals(TO.plusSeconds(2))), startsAt(Map.of()));
        when(clock.instant()).thenReturn(TO.plusSeconds(3));
        tabs.setSelectedIndex(1);
        verify(history).page(eq("dead"), any(), eq(TO.plusSeconds(3)), any(), any(), eq(AuditRecord.Action.ARCHIVE), eq(0));
    }

    @Test void drawerArchiveAndUnarchiveReloadMessagesAfterConfirmation() {
        var layout = new MainLayout(config, access, audit, browser, history, redrive,
                Clock.fixed(TO, ZoneOffset.UTC), () -> "tester", build) {
            ArchiveDialog dialog;
            @Override void confirmArchive(List<DlqMessage> selected, boolean archive) {
                dialog = new ArchiveDialog(this, selected, MainLayoutTest.this.redrive, "tester", archive);
            }
        };
        when(browser.read("dead", good.location())).thenReturn(Optional.of(good));
        var split = find(layout, MasterDetailLayout.class).getFirst();
        for (boolean archive : List.of(true, false)) {
            layout.open(good.location(), null);
            button(split.getDetail(), archive ? "Archive" : "Unarchive").click();
            when(redrive.archive("dead", List.of(good.location()), archive, "tester", ""))
                    .thenReturn(Map.of(good.location(), new RedriveService.Result(RedriveService.Outcome.OK, null, null)));
            when(audit.find("dead", 0, 1)).thenReturn(AuditRecord.initial(good).withArchive(archive, "tester", TO, null));
            clearInvocations(browser);
            layout.dialog.confirm.click();
            verify(browser).page(eq("dead"), any(), startsAt(Map.of()));
            assertThat(split.getDetail()).isNull();
            button(layout, "Select all on page").click();
            assertThat(button(layout, archive ? "Unarchive (1)" : "Unarchive (0)").isEnabled()).isEqualTo(archive);
        }
    }

    @Test void loadingWithSavedSortAndResolvingTheBrowserZoneScansOnce() {
        clearInvocations(browser);
        reload(new Cookie("dlq-sort-messages", "key.asc"));
        app.applyBrowserZone("Asia/Tokyo");
        assertThat(app.zone).isEqualTo(ZoneId.of("Asia/Tokyo"));
        verify(browser).page(eq("dead"), any(), startsAt(Map.of()));
        verify(browser).index(eq("dead"), any(), isNull());
        verifyNoMoreInteractions(browser);
    }

    @Test void typingAWordSearchesOnceWhenTheLazyInputSyncArrives() {
        var field = find(app, TextField.class).getFirst();
        clearInvocations(browser);
        // A listener on every keydown would flush the pending lazy value before its timeout.
        var listeners = field.getElement().getNode().getFeature(ElementListenerMap.class);
        assertThat(listeners.getExpressions("keydown")).contains("event.key === 'Enter'");
        String word = "vessel";
        for (int i = 0; i < word.length(); i++)
            type(field, word.substring(i, i + 1), word.substring(0, i));
        verifyNoInteractions(browser);
        field.setValue(word);
        verify(browser).page(eq("dead"), argThat(q -> word.equals(q.keyContains())), startsAt(Map.of()));
        verify(browser).index(eq("dead"), argThat(q -> word.equals(q.keyContains())), isNull());
        verifyNoMoreInteractions(browser);
    }

    @Test @SuppressWarnings("unchecked")
    void sourcesComeFromHeadersEvenWhenRedriveIsOff() {
        var dlq = new DlqProperties.Dlq("dead", null, List.of("bad"),
                DlqProperties.ValueFormat.TEXT, List.of(), "custom.", null);   // another writer's source headers
        when(config.dlqs()).thenReturn(List.of(dlq));
        good.record().headers().remove("app.errors.topic").remove("app.errors.reason")
                .add("custom.topic", "observed".getBytes(UTF_8));
        var observed = new DlqMessage(dlq, good.record());
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class))).thenReturn(
                new DlqBrowser.Page(List.of(observed), Map.of(), null));
        clearInvocations(browser);
        reload();
        verify(browser).page(eq("dead"), any(), startsAt(Map.of()));
        verify(browser).index(eq("dead"), any(), isNull());
        verifyNoMoreInteractions(browser);
        ComboBox<String> source = find(app, ComboBox.class).stream()
                .filter(c -> "Source topic".equals(c.getLabel())).findFirst().orElseThrow();
        assertThat(source.getListDataView().getItems()).containsExactly("observed");
        assertThat(find(app, Div.class)).filteredOn(c -> c.getText().equals(Statuses.REDRIVE_OFF)).hasSize(1);
        source.setValue("observed");
        verify(browser).page(eq("dead"), argThat(q -> "observed".equals(q.source())), startsAt(Map.of()));
        button(app, "Select all on page").click();
        assertThat(button(app, "Re-drive (0)").isEnabled()).isFalse();
        assertThat(button(app, "Archive (1)").isEnabled()).isTrue();
        var drawer = new MessageDrawer(app, observed, null, "dead", AVAILABLE, null);
        assertThat(drawer.getElement().getTextRecursively()).doesNotContain("Not allowed", "ask an admin");
        assertThat(button(drawer, "Archive").isEnabled()).isTrue();
    }

    @Test @SuppressWarnings("unchecked")
    void shareGroupDlqWithOnlySourceHeadersCanBeBrowsedAndRedriven() {
        // A Queues for Kafka (share group) record: no reasons configured, only __dlq.errors.*
        var dlq = new DlqProperties.Dlq("dead", null, DlqProperties.ValueFormat.TEXT, List.of("input"));
        var headers = new org.apache.kafka.common.header.internals.RecordHeaders()
                .add("__dlq.errors.topic", "input".getBytes(UTF_8)).add("__dlq.errors.partition", "0".getBytes(UTF_8))
                .add("__dlq.errors.offset", "3".getBytes(UTF_8)).add("__dlq.errors.group", "workers".getBytes(UTF_8))
                .add("__dlq.errors.delivery.count", "5".getBytes(UTF_8))
                .add("__dlq.errors.message", "Offset rejected by client.".getBytes(UTF_8)).add("app", "kept".getBytes(UTF_8));
        var key = "key-q".getBytes(UTF_8);
        var value = "payload".getBytes(UTF_8);
        var message = new DlqMessage(dlq, new ConsumerRecord<>("dead", 0, 1, FROM.toEpochMilli(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME, key.length, value.length, key, value,
                headers, java.util.Optional.empty()));
        assertThat(dlq.reasons()).isEmpty();
        assertThat(message.reason()).isEqualTo("Offset rejected by client.");
        when(config.dlqs()).thenReturn(List.of(dlq));
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class))).thenReturn(
                new DlqBrowser.Page(List.of(message), Map.of(), null));
        reload();
        Grid<DlqMessage> grid = activeGrid();
        assertThat(grid.getColumnByKey("reason").isVisible()).isTrue();
        assertThat(grid.getColumnByKey("target")).isNull();
        assertThat(grid.getColumnByKey("source").isVisible()).isTrue();
        assertThat(find(app, ComboBox.class)).filteredOn(c -> "Reason".equals(c.getLabel()))
                .hasSize(1).allSatisfy(c -> assertThat(c.isVisible()).isFalse());
        assertThat(grid.getColumnByKey("key").isVisible()).as("the broker copied the key").isTrue();
        assertThat(grid.getColumnByKey("writer").isVisible()).isTrue();
        var drawer = new MessageDrawer(app, message, null, "dead", AVAILABLE, new DlqBrowser.Original(original(3), null));
        assertThat(find(drawer, H4.class)).extracting(H4::getText).containsExactly("Summary", "Message", "Headers");
        assertThat(find(drawer, Span.class)).extracting(Span::getText).containsSubsequence(
                "Writer", "Queues for Kafka", "Source", "input · 0 · 3", "Group", "workers", "Deliveries", "5", "Status", "Pending");
        assertThat(button(drawer, "Re-drive this message").isEnabled()).isTrue();
        var target = RedriveService.copy(message, message.record(), TO);
        assertThat(target.topic()).isEqualTo("input");
        assertThat(target.headers()).extracting(Header::key).containsExactly("app");
    }

    @Test void shareGroupDrawerShowsTheOriginalOrWhyItCannot() {
        when(config.dlqs()).thenReturn(List.of(SHARE));
        reload();
        assertThat(this.<DlqMessage>activeGrid().getColumnByKey("key").isVisible()).isTrue();
        assertThat(find(app, TextField.class)).filteredOn(f -> "Key contains".equals(f.getLabel()))
                .hasSize(1).allSatisfy(f -> assertThat(f.isVisible()).isTrue());
        var message = share(1, "input", 3);
        assertThat(ActionDialog.label(message)).isEqualTo("-");
        when(browser.read("dead", message.location())).thenReturn(Optional.of(message));
        when(browser.originals(eq(List.of(message)), any())).thenReturn(Map.of(message.location(), new DlqBrowser.Original(original(3), null)));
        app.open(message.location(), null);
        var drawer = find(app, MasterDetailLayout.class).getFirst().getDetail();
        assertThat(find(drawer, Span.class)).extracting(Span::getText).contains("Original from input · 0 · 3")
                .containsSubsequence("Original time", app.time(Instant.ofEpochMilli(5)), "Key", "k");
        assertThat(find(drawer, Pre.class)).extracting(Pre::getText).contains("order 3");
        assertThat(find(drawer, H5.class)).extracting(H5::getText).containsExactly("Error", "Producer");
        assertThat(find(drawer, Span.class)).extracting(Span::getText).contains("trace");
        assertThat(button(drawer, "Re-drive this message").isEnabled()).isTrue();

        // A failed read of the source topic: the drawer says why, and re-drive is off.
        when(browser.originals(eq(List.of(message)), any())).thenAnswer(call -> {
            DlqBrowser.ReadFailure failed = call.getArgument(1);
            return Map.of(message.location(), new DlqBrowser.Original(null,
                    failed.failed("input", new org.apache.kafka.common.errors.TimeoutException("stalled"))));
        });
        app.closeDrawer();
        app.open(message.location(), null);
        var unread = find(app, MasterDetailLayout.class).getFirst().getDetail();
        assertThat(find(unread, Span.class)).extracting(Span::getText).contains("Cannot read the original from input: try again shortly");
        assertThat(button(unread, "Re-drive this message").isEnabled()).isFalse();

        var gone = new MessageDrawer(app, message, null, "dead", AVAILABLE, null);
        assertThat(find(gone, Span.class)).extracting(Span::getText).contains("No original at input · 0 · 3");
        assertThat(button(gone, "Re-drive this message").isEnabled()).isFalse();

        topics.put("input", new AccessService.Permission(false, true, false, true));   // Write, no Read
        var denied = new MessageDrawer(app, message, null, "dead", AVAILABLE, null);
        assertThat(find(denied, Span.class)).extracting(Span::getText)
                .contains("No Read access to input: a re-drive of this record reads its original there", "No read access");
    }

    private static DlqMessage dead(DlqProperties.Dlq dlq, org.apache.kafka.common.header.Headers headers) {
        var value = "payload".getBytes(UTF_8);
        return new DlqMessage(dlq, new ConsumerRecord<>("dead", 0, 1, FROM.toEpochMilli(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME, -1, value.length, null, value,
                headers, java.util.Optional.empty()));
    }

    @Test void errorTextComesFromTheKipMessageOrConnectsOwnHeader() {
        // graxa-convert (Kafka Streams' DLQ): the code that starts its message is the reason; here no stack trace.
        var graxa = new DlqProperties.Dlq("dead", List.of("FIELD_MISSING"),
                DlqProperties.ValueFormat.TEXT, List.of("input"));
        var converted = dead(graxa, new org.apache.kafka.common.header.internals.RecordHeaders()
                .add("__streams.errors.topic", "input".getBytes(UTF_8))
                .add("__streams.errors.exception", "io.graxa.convert.ConversionException".getBytes(UTF_8))
                .add("__streams.errors.message", "FIELD_MISSING: Order.id: missing".getBytes(UTF_8)));
        assertThat(converted.reason()).isEqualTo("FIELD_MISSING");
        assertThat(converted.errorMessage()).isEqualTo("FIELD_MISSING: Order.id: missing");
        var drawer = new MessageDrawer(app, converted, null, "dead", AVAILABLE, null);
        assertThat(find(drawer, Span.class)).extracting(Span::getText).as("a copy: no original read")
                .doesNotContain("Original time", "Destination");
        // The Error section: its heading, then its text (not a header value from the tables).
        var children = drawer.getChildren().toList();
        int error = children.indexOf(children.stream()
                .filter(c -> c instanceof H4 h && h.getText().equals("Error")).findFirst().orElseThrow());
        assertThat(children.get(error + 1)).isInstanceOfSatisfying(Pre.class,
                pre -> assertThat(pre.getText()).isEqualTo("FIELD_MISSING: Order.id: missing"));
        assertThat(find(drawer, Details.class)).isEmpty();

        // Kafka Connect, on the same entry: no reason, its own message and stack trace.
        var failed = dead(graxa, new org.apache.kafka.common.header.internals.RecordHeaders()
                .add("__connect.errors.topic", "input".getBytes(UTF_8))
                .add("__connect.errors.exception.message", "boom".getBytes(UTF_8))
                .add("__connect.errors.exception.stacktrace", "at Task.put".getBytes(UTF_8)));
        assertThat(failed.reason()).isNull();
        assertThat(failed.errorMessage()).isEqualTo("boom");
        assertThat(find(new MessageDrawer(app, failed, null, "dead", AVAILABLE, null), Details.class))
                .extracting(Details::getSummaryText).containsExactly("Stack trace");
    }

    @Test void longReasonIsShortInTheGridButFilteredOnTheFullText() {
        String full = "Offset delivery count exceeded the threshold. " + "é".repeat(40);
        var dlq = new DlqProperties.Dlq("dead", List.of(full), DlqProperties.ValueFormat.TEXT, List.of("input"));
        var message = dead(dlq, new org.apache.kafka.common.header.internals.RecordHeaders()
                .add("__dlq.errors.topic", "input".getBytes(UTF_8)).add("__dlq.errors.message", full.getBytes(UTF_8)));
        String shown = MessagesView.shortText(message.reason());
        assertThat(shown).hasSize(MessagesView.REASON_WIDTH).endsWith("…").startsWith(full.substring(0, 59));
        assertThat(MessagesView.shortText("short")).isEqualTo("short");
        assertThat(new DlqBrowser.Search(FROM, TO, full, null, null).matches(message)).isTrue();
        assertThat(new DlqBrowser.Search(FROM, TO, shown, null, null).matches(message)).isFalse();
    }

    @Test @SuppressWarnings("unchecked")
    void pendingWhenRedriveIsOffMatchesGridDrawerAndFilter() {
        var dlq = new DlqProperties.Dlq("dead", List.of("bad"),
                DlqProperties.ValueFormat.TEXT, List.of());
        var message = new DlqMessage(dlq, good.record());
        when(config.dlqs()).thenReturn(List.of(dlq));
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class))).thenReturn(
                new DlqBrowser.Page(List.of(message), Map.of(), null));
        reload();
        var renderer = (com.vaadin.flow.data.renderer.ComponentRenderer<?, DlqMessage>)
                this.<DlqMessage>activeGrid().getColumnByKey("status").getRenderer();
        assertThat(renderer.createComponent(message).getElement().getTextRecursively()).isEqualTo("Pending");
        var drawer = new MessageDrawer(app, message, null, "dead", AVAILABLE, null);
        assertThat(find(drawer, Span.class)).extracting(Span::getText).containsSubsequence("Status", "Pending");
        assertThat(button(drawer, "Re-drive this message").isEnabled()).isFalse();
        assertThat(DlqBrowser.StatusFilter.PENDING.matches(message, audit, access.snapshot())).isTrue();
        assertThat(DlqBrowser.StatusFilter.BLOCKED.matches(message, audit, access.snapshot())).isFalse();
        for (var previous : List.of(row, AuditRecord.initial(message).withArchive(true, "tester", TO, null))) {
            when(audit.find("dead", 0, 1)).thenReturn(previous);
            assertThat(DlqBrowser.StatusFilter.PENDING.matches(message, audit, access.snapshot())).isFalse();
            assertThat(app.badges(app.statuses.status(message, access.snapshot(), previous), previous)
                    .getElement().getTextRecursively()).isEqualTo(previous.redriven() ? "Re-driven" : "Archived");
        }
    }

    @Test void textFiltersDebounceAndEnterUsesThePendingValueOnBothTabs() {
        var key = find(app, TextField.class).getFirst();
        clearInvocations(browser);
        type(key, "k", "a");
        verifyNoInteractions(browser);
        type(key, "Enter", "abc");
        verify(browser).page(eq("dead"), argThat(q -> "abc".equals(q.keyContains())), startsAt(Map.of()));
        verify(browser).index(eq("dead"), argThat(q -> "abc".equals(q.keyContains())), isNull());
        key.setValue("abc");
        verifyNoMoreInteractions(browser);
        key.setValue("new");
        verify(browser).page(eq("dead"), argThat(q -> "new".equals(q.keyContains())), startsAt(Map.of()));

        find(app, Tabs.class).getFirst().setSelectedIndex(1);
        var user = historyFilter("User");
        var target = historyFilter("Target topic");
        user.setValue("alice");
        verify(history).page(eq("dead"), any(), any(), eq("alice"), isNull(), isNull(), eq(0));
        target.setValue("input");
        verify(history).page(eq("dead"), any(), any(), eq("alice"), eq("input"), isNull(), eq(0));
    }

    @SuppressWarnings("unchecked")
    private ComboBox<String> historyFilter(String label) {
        return find(app, ComboBox.class).stream().filter(c -> label.equals(c.getLabel())).findFirst().orElseThrow();
    }

    @Test void historySuggestionsUseTheWholeSelectedQueueAndAcceptPartialText() {
        var another = new AuditRecord("dead", 0, 2, "key", "bad", "alpha", 0, 5, 1, "bob", FROM);
        var other = new AuditRecord("other", 0, 3, "key", "bad", "hidden", 0, 6, 1, "elsewhere", FROM);
        when(audit.records()).thenReturn(List.of(row, other, another, row));
        find(app, Tabs.class).getFirst().setSelectedIndex(1);
        var user = historyFilter("User");
        var target = historyFilter("Target topic");
        assertThat(user.getListDataView().getItems()).containsExactly("bob", "tester");
        assertThat(target.getListDataView().getItems()).containsExactly("alpha", "input");
        clearInvocations(history);
        for (var field : List.of(user, target)) {
            assertThat(field.isAllowCustomValue()).isTrue();
            assertThat(field.isClearButtonVisible()).isTrue();
            var element = field.getElement();
            String text = field == user ? "EST" : "NP";
            var data = JsonNodeFactory.instance.objectNode().put("event.detail", text);
            element.getNode().getFeature(ElementListenerMap.class).fireEvent(new DomEvent(element, "history-search", data));
            field.setValue(text);
        }
        verify(history).page(eq("dead"), any(), any(), eq("EST"), isNull(), isNull(), eq(0));
        verify(history).page(eq("dead"), any(), any(), eq("EST"), eq("NP"), isNull(), eq(0));
        verifyNoMoreInteractions(history);
        assertThat(new HistoryService(audit, access, config).page("dead", FROM, TO, "EST", "NP", null, 0).rows())
                .extracting(HistoryService.Row::record).containsOnly(row);
        user.clear();
        verify(history).page(eq("dead"), any(), any(), isNull(), eq("NP"), isNull(), eq(0));
    }

    private void type(TextField field, String key, String value) {
        assertThat(field.getValueChangeMode()).isEqualTo(ValueChangeMode.LAZY);
        assertThat(field.getValueChangeTimeout()).isEqualTo(1000);
        var element = field.getElement();
        var data = JsonNodeFactory.instance.objectNode().put("event.key", key).put("event.target.value", value)
                .put("event.key === 'Enter'", key.equals("Enter"));
        element.getNode().getFeature(ElementListenerMap.class).fireEvent(new DomEvent(element, "keydown", data));
    }

    @Test void onlyCompleteDatesSearchAndInvalidRangesShowTheWarning() {
        var from = find(app, DateTimePicker.class).getFirst();
        var old = from.getValue();
        clearInvocations(browser);
        from.clear();
        ComponentUtil.fireEvent(from, new ComponentValueChangeEvent<>(from, from, old, true));
        verifyNoInteractions(browser);
        from.setValue(find(app, DateTimePicker.class).getLast().getValue().plusHours(1));
        ComponentUtil.fireEvent(from, new ComponentValueChangeEvent<>(from, from, null, true));
        verifyNoInteractions(browser);
        assertThat(find(app, Div.class)).anyMatch(d -> d.getText().equals("Enter a valid date range."));
        from.setValue(old.plusHours(1));
        ComponentUtil.fireEvent(from, new ComponentValueChangeEvent<>(from, from, old, true));
        verify(browser).page(eq("dead"), argThat(q -> q.from().equals(from.getValue().atZone(app.zone).toInstant())), startsAt(Map.of()));
    }

    @Test @SuppressWarnings("unchecked")
    void supersededSearchCannotAppendStaleResults() {
        var key = find(app, TextField.class).getFirst();
        when(browser.page(eq("dead"), any(), any(DlqBrowser.Bounds.class))).thenAnswer(invocation -> {
            DlqBrowser.Search query = invocation.getArgument(1);
            if ("old".equals(query.keyContains())) {
                key.setValue("new");
                return new DlqBrowser.Page(List.of(denied), Map.of(), null);
            }
            return new DlqBrowser.Page(List.of(good), Map.of(), null);
        });
        key.setValue("old");
        var grids = find(app, Grid.class);
        assertThat(grids).hasSize(1);
        Grid<DlqMessage> grid = grids.getFirst();
        assertThat(grid.getListDataView().getItems()).containsExactly(good);
    }

    @Test @SuppressWarnings("unchecked")
    void dropdownsSearchImmediatelyAndRefreshIsIconOnly() {
        ComboBox<String> reason = find(app, ComboBox.class).stream()
                .filter(c -> "Reason".equals(c.getLabel())).findFirst().orElseThrow();
        ComboBox<String> source = find(app, ComboBox.class).stream()
                .filter(c -> "Source topic".equals(c.getLabel())).findFirst().orElseThrow();
        reason.setValue("bad");
        verify(browser).page(eq("dead"), argThat(q -> "bad".equals(q.reason()) && q.source() == null), startsAt(Map.of()));
        source.setValue("input");
        verify(browser).page(eq("dead"), argThat(q -> "input".equals(q.source())), startsAt(Map.of()));
        for (int tab : List.of(0, 1)) {
            find(app, Tabs.class).getFirst().setSelectedIndex(tab);
            assertThat(find(app, Button.class)).extracting(Button::getText).doesNotContain("Search");
            assertThat(refresh().getText()).isEmpty();
            assertThat(refresh().getIcon()).isNotNull();
            assertThat(refresh().getTooltip().getText()).isEqualTo("Refresh");
        }
    }

    private Button refresh() {
        return find(app, Button.class).stream().filter(b -> b.getAriaLabel().orElse("").equals("Refresh"))
                .findFirst().orElseThrow();
    }

    @Test void searchAdvancesOnlyTheUntouchedEndOnBothTabs() {
        var clock = mock(Clock.class);
        when(clock.instant()).thenReturn(TO);
        app = new MainLayout(config, access, audit, browser, history, redrive, clock, () -> "tester", build);
        chooseRange(Duration.ZERO);   // Custom: From stays as it is
        var from = find(app, DateTimePicker.class).getFirst().getValue();
        var tabs = find(app, Tabs.class).getFirst();
        for (int i = 1; i <= 4; i++) {
            tabs.setSelectedIndex(i > 2 ? 1 : 0);
            var now = TO.plusSeconds(i);
            when(clock.instant()).thenReturn(now);
            refresh().click();
            var fields = find(app, DateTimePicker.class);
            assertThat(fields.getFirst().getValue()).isEqualTo(from);
            assertThat(fields.getLast().getValue()).isEqualTo(LocalDateTime.ofInstant(now, app.zone));
            if (i <= 2) verify(browser).page(eq("dead"), argThat(q -> now.equals(q.to())), startsAt(Map.of()));
            else verify(history).page(eq("dead"), any(), eq(now), any(), any(), any(), eq(0));
        }
    }

    @SuppressWarnings("unchecked")
    private com.vaadin.flow.component.select.Select<Duration> select(String className) {
        return find(app, com.vaadin.flow.component.select.Select.class).stream()
                .filter(s -> s.hasClassName(className)).findFirst().orElseThrow();
    }

    private void chooseRange(Duration window) {
        var range = select("range");
        var old = range.getValue();
        range.setValue(window);
        ComponentUtil.fireEvent(range, new ComponentValueChangeEvent<>(range, range, old, true));
    }

    @Test void rangePresetsRollWithTimeOnBothTabsAndEditingSwitchesToCustom() {
        var clock = mock(Clock.class);
        when(clock.instant()).thenReturn(TO);
        app = new MainLayout(config, access, audit, browser, history, redrive, clock, () -> "tester", build);
        var range = select("range");
        assertThat(range.getListDataView().getItems().map(range.getItemLabelGenerator()::apply)).containsExactly(
                "Custom", "Last 15 min", "Last 1 h", "Last 6 h", "Last 24 h", "Last 7 days", "Last 30 days");
        assertThat(range.getValue()).as("starts at ui.default-range").isEqualTo(Duration.ofHours(24));

        chooseRange(Duration.ofHours(1));
        verify(response).addCookie(argThat(c -> c.getName().equals(Preferences.RANGE) && c.getValue().equals("PT1H")));
        var tabs = find(app, Tabs.class).getFirst();
        for (int i = 1; i <= 4; i++) {
            tabs.setSelectedIndex(i > 2 ? 1 : 0);
            var now = TO.plusSeconds(60L * i);
            when(clock.instant()).thenReturn(now);
            refresh().click();
            var fields = find(app, DateTimePicker.class);
            assertThat(fields.getFirst().getValue()).isEqualTo(LocalDateTime.ofInstant(now.minus(Duration.ofHours(1)), app.zone));
            assertThat(fields.getLast().getValue()).isEqualTo(LocalDateTime.ofInstant(now, app.zone));
            assertThat(select("range").getValue()).as("shared by both tabs").isEqualTo(Duration.ofHours(1));
            if (i <= 2) verify(browser).page(eq("dead"), argThat(q -> now.equals(q.to()) && q.untilNow()
                    && now.minus(Duration.ofHours(1)).equals(q.from())), startsAt(Map.of()));
            else verify(history).page(eq("dead"), eq(now.minus(Duration.ofHours(1))), eq(now), any(), any(), any(), eq(0));
        }

        // Editing From by hand switches to Custom and keeps the dates as entered.
        var from = find(app, DateTimePicker.class).getFirst();
        var old = from.getValue();
        from.setValue(old.minusDays(2));
        ComponentUtil.fireEvent(from, new ComponentValueChangeEvent<>(from, from, old, true));
        assertThat(select("range").getValue()).isEqualTo(Duration.ZERO);
        verify(response).addCookie(argThat(c -> c.getName().equals(Preferences.RANGE) && c.getMaxAge() == 0));
        when(clock.instant()).thenReturn(TO.plusSeconds(3600));
        refresh().click();
        assertThat(find(app, DateTimePicker.class).getFirst().getValue()).isEqualTo(old.minusDays(2));
    }

    @Test void rangeCookieIsRestoredOnReloadAndUnknownValuesFallBack() {
        reload(new Cookie(Preferences.RANGE, "PT168H"));
        assertThat(select("range").getValue()).isEqualTo(Duration.ofDays(7));
        assertThat(find(app, DateTimePicker.class).getFirst().getValue())
                .isEqualTo(LocalDateTime.ofInstant(TO.minus(Duration.ofDays(7)), app.zone));
        reload(new Cookie(Preferences.RANGE, "PT2H"));
        assertThat(select("range").getValue()).as("not offered: back to the default").isEqualTo(Duration.ofHours(24));
        assertThat(TopicView.rangeLabel(Duration.ofDays(7))).isEqualTo("Last 7 days");
    }

    @Test void clientEditedEndStaysFixedAcrossSearchesAndTabChanges() {
        // Until To is edited, the search follows the current time, so timestamp-tolerance never bounds it.
        verify(browser, atLeastOnce()).index(eq("dead"), argThat(DlqBrowser.Search::untilNow), isNull());
        var to = find(app, DateTimePicker.class).getLast();
        var old = to.getValue();
        var fixed = old.minusMinutes(10);
        to.setValue(fixed);
        ComponentUtil.fireEvent(to, new ComponentValueChangeEvent<>(to, to, old, true));
        refresh().click();
        assertThat(to.getValue()).isEqualTo(fixed);
        verify(browser, atLeastOnce()).index(eq("dead"), argThat(q -> !q.untilNow() && q.to().equals(fixed.atZone(app.zone).toInstant())),
                isNull());
        find(app, Tabs.class).getFirst().setSelectedIndex(1);
        refresh().click();
        assertThat(find(app, DateTimePicker.class).getLast().getValue()).isEqualTo(fixed);
        verify(history, times(2)).page(eq("dead"), any(), eq(fixed.atZone(app.zone).toInstant()), any(), any(), any(), eq(0));
    }

    @Test void themeAndZoneCookiesRoundTrip() {
        var response = mock(VaadinResponse.class);
        CurrentInstance.set(VaadinResponse.class, response);
        Preferences.save("dlq-theme", "dark");
        Preferences.save("dlq-tz", "America/New_York");
        var cookies = ArgumentCaptor.forClass(Cookie.class);
        verify(response, times(2)).addCookie(cookies.capture());
        for (var cookie : cookies.getAllValues()) {
            assertThat(cookie.getSecure()).isTrue();
            assertThat(cookie.isHttpOnly()).isTrue();
            assertThat(cookie.getPath()).isEqualTo("/");
            assertThat(cookie.getAttribute("SameSite")).isEqualTo("Strict");
            assertThat(cookie.getMaxAge()).isEqualTo(365 * 24 * 3600);
        }
        var request = mock(VaadinRequest.class);
        when(request.getCookies()).thenReturn(cookies.getAllValues().toArray(Cookie[]::new));
        CurrentInstance.set(VaadinRequest.class, request);
        var restored = new MainLayout(config, access, audit, browser, history, redrive,
                Clock.fixed(TO, ZoneOffset.UTC), () -> "tester", build);
        assertThat(restored.zone).isEqualTo(ZoneId.of("America/New_York"));
        var toggle = find(restored, Button.class).stream().filter(b -> b.hasClassName("theme-toggle")).findFirst().orElseThrow();
        assertThat(toggle.getText()).isEqualTo("Light theme");
        assertThat(toggle.getAriaLabel()).contains("Switch to light theme");
        toggle.click();
        assertThat(toggle.getAriaLabel()).contains("Switch to dark theme");
    }

    @Test void loadingBlocksClicksWithAClearLayerAndSpinsOnlyOnSlowRequests() throws Exception {
        try (var resource = getClass().getResourceAsStream("/META-INF/resources/dlq.css")) {
            // Whitespace-free: a production build serves the stylesheet minified.
            var css = new String(resource.readAllBytes(), UTF_8).replaceAll("\\s+", "");
            assertThat(css).contains("[loading]::before{background:transparent;pointer-events:auto",
                    "vaadin-connection-indicator[loading]::after", "pointer-events:none",
                    "dlq-appear0slinear.3sforwards", "dlq-spin", "margin:auto", "cursor:wait")
                    .doesNotContain("loading-cover", ".v-loading-indicator");
        }
    }

    @Test void expiredHistoryHasAuditOnlyAndNoAction() {
        var drawer = new MessageDrawer(app, null, row, "dead", EXPIRED, null);
        assertThat(find(drawer, Div.class)).anyMatch(d -> d.getText().contains("expired by retention"));
        assertThat(find(drawer, Button.class)).extracting(Button::getText).doesNotContain("Re-drive this message");
        assertThat(HistoryView.badge(NO_ACCESS, "input", false).getClassNames()).contains("error");
        assertThat(HistoryView.badge(EXPIRED, "dead", true).getClassNames()).contains("muted");
        assertThat(HistoryView.badge(AVAILABLE, "input", false).getClassNames()).contains("ok");
    }

    @Test void drawerReReadsAndKeepsHtmlAsText() {
        String html = "<script>alert(1)</script>";
        denied.record().headers().add("app.errors.message", html.getBytes(UTF_8));
        when(browser.read("dead", denied.location())).thenReturn(Optional.of(denied));
        app.open(denied.location(), null);
        verify(browser).read("dead", denied.location());
        var drawer = find(app, MasterDetailLayout.class).getFirst().getDetail();
        assertThat(button(drawer, "Re-drive this message").isEnabled()).isFalse();
        assertThat(button(drawer, "Archive").isEnabled()).isTrue();
        assertThat(find(drawer, Pre.class)).anyMatch(pre -> html.equals(pre.getText()) && pre.getElement().getOuterHTML().contains("&lt;script&gt;"));
        assertThat(tree(drawer)).noneMatch(c -> !c.getElement().isTextNode() && c.getElement().getTag().equals("script"));
    }

    @Test void repeatRequiresOptInAndShowsTheResult() {
        when(audit.find("dead", 0, 1)).thenReturn(row);
        preview(Map.of(good, REPEAT));
        var dialog = new RedriveDialog(app, List.of(good), redrive, "tester");
        var confirm = dialog.getFooter().getElement().getChildren().flatMap(e -> e.getComponent().stream())
                .filter(Button.class::isInstance).map(Button.class::cast)
                .filter(b -> b.getText().equals("Re-drive")).findFirst().orElseThrow();
        assertThat(confirm.isEnabled()).isFalse();
        find(dialog, Checkbox.class).getFirst().setValue(true);
        assertThat(confirm.isEnabled()).isTrue();
        when(redrive.redrive("dead", List.of(good.location()), true, "tester")).thenReturn(
                Map.of(good.location(), new RedriveService.Result(RedriveService.Outcome.UNKNOWN,
                        "Outcome unknown, check History", RedriveService.Kind.ERROR)));
        confirm.click();
        assertThat(dialog.getHeaderTitle()).isEqualTo("Re-drive results");
        assertThat(dialog.getElement().getTextRecursively()).contains("1 unknown");
        assertThat(dialog.csv()).contains("key-1,dead:0:1,Unknown,\"Outcome unknown, check History\"");
    }

    @Test void historyLoadsFromAuditAndDoesNotReadAnExpiredRecord() {
        when(history.page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(0)))
                .thenReturn(result(new HistoryService.Row(row, EXPIRED, AVAILABLE)));
        find(app, Tabs.class).getFirst().setSelectedIndex(1);
        verify(history).page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(0));
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(TO, null, Set.of(), true, topics,
                Map.of(new TopicPartition("dead", 0), 2L)));
        app.open(good.location(), row);
        verify(browser, never()).read(eq("dead"), any(DlqMessage.Location.class));
        var drawer = find(app, MasterDetailLayout.class).getFirst().getDetail();
        assertThat(drawer.getElement().getTextRecursively()).contains("expired by retention");
    }

    @Test void incompleteAccessNamesTopicsAndTimeAndBlocksReDrive() {
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(FROM, TO, Set.of("input", "dead"), true,
                topics, Map.of()));
        assertThat(find(app, Button.class)).noneMatch(b -> "Re-check access".equals(b.getText()));
        app.refresh(); // the next search shows the background check's result
        assertThat(find(app, Div.class)).anyMatch(d -> d.hasClassName("access-banner")
                && d.getText().contains("Access check incomplete for dead, input at " + app.time(TO)));
        assertThat(button(app, "Select all on page").isEnabled()).isFalse();
    }

    @Test void auditWriteDenialDisablesActions() {
        topics.put("audit", topics.get("blocked"));
        app.refresh();
        assertThat(button(app, "Select all on page").isEnabled()).isFalse();
        assertThat(button(app, "Re-drive (0)").isEnabled()).isFalse();
    }

    @Test void drawerShowsSourceAndAuditFactsWithGroupedHeaders() {
        good.record().headers().add("app.errors.partition", "3".getBytes(UTF_8)).add("app.errors.offset", "17".getBytes(UTF_8))
                .add("app.errors.group", "app".getBytes(UTF_8)).add("app.errors.message", "boom".getBytes(UTF_8))
                .add("producer-id", null);
        var archived = row.withArchive(true, "alice", TO, "reviewed");
        var drawer = new MessageDrawer(app, good, archived, "dead", AVAILABLE, null);
        assertThat(drawer.hasClassName("message-drawer")).isTrue();
        assertThat(find(drawer, com.vaadin.flow.component.html.Hr.class)).hasSize(5);
        assertThat(find(drawer, H4.class)).extracting(H4::getText).containsExactly("Summary", "Error", "Message", "Headers");
        assertThat(find(drawer, H5.class)).extracting(H5::getText).containsExactly("Error", "Producer");
        assertThat(find(drawer, Span.class)).extracting(Span::getText).containsSubsequence(
                "Last action", "Archive · alice · " + app.time(TO), "Archived", "alice · " + app.time(TO),
                "Archive note", "reviewed", "Last re-drive", "tester · " + app.time(TO), "Re-driven copy", "input · 0 · 4",
                "Re-drives", "1", "DLQ record", "dead:0:1", "Record time", app.time(FROM),
                "Key", "key-1", "Writer", "Other", "Reason", "bad",
                "Source", "input · 3 · 17", "Group", "app", "Deliveries", "-", "Status", "Re-driven", "Archived");
        var tables = find(drawer, Div.class).stream().filter(d -> d.hasClassName("headers")).toList();
        assertThat(tables).extracting(d -> d.getElement().getAttribute("aria-label"))
                .containsExactly("Error headers", "Producer headers");
        for (var table : tables) {
            assertThat(table.getElement().getAttribute("role")).isEqualTo("table");
            assertThat(table.getChildren()).allSatisfy(line -> {
                assertThat(line.getElement().getAttribute("role")).isEqualTo("row");
                assertThat(line.getChildren().map(c -> c.getElement().getAttribute("role")))
                        .containsExactly("rowheader", "cell", "cell");
            });
        }
        assertThat(button(tables.getLast(), "Copy").isEnabled()).isFalse();
        assertThat(button(drawer, "Re-drive this message").isEnabled()).isFalse(); // archived: unarchive first
        assertThat(button(drawer, "Unarchive").isEnabled()).isTrue();
        assertThat(find(drawer, Checkbox.class).getFirst().isEnabled()).isFalse();
    }

    @Test void historyKeepsAuditDetailsWhenReadAccessIsLost() {
        topics.remove("dead");
        app.open(good.location(), row);
        verify(browser, never()).read(eq("dead"), any(DlqMessage.Location.class));
        var drawer = find(app, MasterDetailLayout.class).getFirst().getDetail();
        assertThat(drawer.getElement().getTextRecursively()).contains("No access to dead");
        assertThat(find(drawer, Span.class)).extracting(Span::getText)
                .containsSubsequence("Re-drives", "1", "DLQ record", row.id(), "Key", row.key(), "Reason", row.reason());
        assertThat(find(drawer, Button.class)).extracting(Button::getText).containsExactly("Close");
        app.refresh();
        assertThat(shownGrids()).isEmpty();
        assertThat(find(app, Div.class)).anyMatch(b -> b.getText().contains("Cannot read dead"));
    }

    @Test void historyPagesAndMissingCopyAreExplicit() {
        when(config.ui().pageSize()).thenReturn(1);
        var only = new HistoryService.Row(row, AVAILABLE, EXPIRED);
        when(history.page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), anyInt()))
                .thenReturn(new HistoryService.Result(List.of(only), 2));
        find(app, Tabs.class).getFirst().setSelectedIndex(1);
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("1-1 of 2 entries");
        button(app, "Next").click();
        verify(history).page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(1));
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("2-2 of 2 entries");
        button(app, "Previous").click();
        verify(history, times(2)).page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(0));
        // Page 2 empties (retention): History falls back to the last page that has entries.
        button(app, "Next").click();
        when(history.page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(1)))
                .thenReturn(new HistoryService.Result(List.of(), 1));
        when(history.page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(0)))
                .thenReturn(new HistoryService.Result(List.of(only), 1));
        app.refresh();
        verify(history, times(3)).page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(0));
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("1-1 of 1 entry");
        assertThat(find(app, Pager.class)).isEmpty();
        assertThat(HistoryView.badge(null, null, false).getText()).isEqualTo("-");
        assertThat(HistoryView.badge(EXPIRED, "input", false).getText()).isEqualTo("Expired from input");
    }

    @Test void accessGatesAndScanLimitSurviveRefresh() {
        assertThat(find(app, Anchor.class)).as("no external console link").allMatch(a -> a.hasClassName("csv"));
        assertThat(find(app, Image.class)).singleElement().satisfies(logo -> {
            assertThat(logo.getSrc()).isEqualTo(Application.ICON);
            assertThat(logo.getAlt()).contains("");
        });
        assertThat(getClass().getResource("/META-INF/resources/" + Application.ICON)).as("favicon is packaged").isNotNull();
        assertThat(find(app, Span.class)).anyMatch(s -> "v2.3.4".equals(s.getText()) && s.hasClassName("brand-version"));
        assertThat(find(app, DateTimePicker.class)).extracting(DateTimePicker::getStep)
                .containsOnly(Duration.ofSeconds(1));
        assertThat(find(app, ComboBox.class)).filteredOn(c -> "Source topic".equals(c.getLabel()))
                .singleElement().satisfies(c -> {
                    assertThat(c.isAllowCustomValue()).isTrue();
                    assertThat(c.isClearButtonVisible()).isTrue();
                });
        var cursor = Map.of(0, 2L);
        var partial = new DlqBrowser.Index(List.of(Map.of()), 0, cursor, FROM, Set.of(), Map.of(0, 9L));
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(partial);
        clearInvocations(browser);
        app.refresh();
        var messages = find(app, MessagesView.class).getFirst();
        assertThat(button(app, "Select all on page").isEnabled()).isFalse();
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("0+ messages",
                "Counted up to " + app.time(FROM) + " (10 records per count).");
        assertThat(find(app, Pager.class)).isEmpty();
        verify(browser, never()).page(any(), any(), any(DlqBrowser.Bounds.class));
        assertThat(messages.idle()).isTrue();
        assertThat(find(app, Span.class)).extracting(Span::getText).noneMatch(t -> t.startsWith("Read each partition"));

        // A count that timestamp-tolerance cut short says so.
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(new DlqBrowser.Index(List.of(Map.of()), 0, Map.of(),
                null, Set.of(), Map.of(0, 5L), Map.of(0, 5L), FROM));
        app.refresh();
        assertThat(find(app, Span.class)).extracting(Span::getText).contains(
                DlqBrowser.cutNote(FROM, app::time));
        when(browser.index(eq("dead"), any(), isNull())).thenReturn(partial);
        app.refresh();

        // A failed continuation keeps the count and the button; trying again continues.
        when(browser.index(eq("dead"), any(), eq(partial)))
                .thenThrow(new org.apache.kafka.common.errors.TimeoutException("slow"))
                .thenReturn(index(6, Map.of(0, 3L), Map.of(0, 9L)));
        button(app, "Count more").click();
        assertThat(find(app, Div.class)).anyMatch(d -> d.getText().contains("Cannot count more of dead (TimeoutException)"));
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("0+ messages");
        button(app, "Count more").click();
        verify(browser, times(2)).index(eq("dead"), any(), eq(partial));
        assertThat(find(app, Span.class)).extracting(Span::getText).contains("1-2 of 6 messages");
        assertThat(find(app, Pager.class)).hasSize(1);
        assertThat(messages.idle()).as("auto-refresh keeps the extended count").isFalse();
        when(access.snapshot()).thenReturn(new AccessService.Snapshot(null, null, Set.of(), false, Map.of(), Map.of()));
        clearInvocations(browser);
        app.refresh();
        assertThat(shownGrids()).isEmpty();
        assertThat(find(app, Div.class)).anyMatch(d -> d.getText().contains("Waiting for the audit snapshot"));
        verifyNoInteractions(browser);
    }

    @Test void confirmationExplainsSkippedRecordsAndArchiveEnforcesTheLimit() {
        when(audit.find("dead", 0, 1)).thenReturn(row);
        var fresh = message(0, 3, 30, "input");
        var selected = List.of(good, denied, fresh);
        preview(Map.of(good, REPEAT, denied, NO_WRITE, fresh, GOES));
        var dialog = new RedriveDialog(app, selected, redrive, "tester");
        assertThat(dialog.getElement().getTextRecursively()).contains("1 of 3 will be re-driven · 2 skipped: 1 Already re-driven, 1 No write access to blocked");
        assertThat(dialog.csv()).contains("Key,DLQ record,Destination,Status\r\n", "key-1,dead:0:1,input,Already re-driven\r\n",
                ",No write access to blocked\r\n", ",input,Ready\r\n");
        assertThat(dialog.confirm.isEnabled()).isTrue();
        find(dialog, Checkbox.class).getFirst().setValue(true);
        assertThat(dialog.getElement().getTextRecursively()).contains("2 of 3 will be re-driven · 1 skipped: 1 No write access to blocked");
        preview(Map.of(good, new RedriveService.Result(RedriveService.Outcome.FAILED, "No Read access to audit",
                RedriveService.Kind.PERMISSION)));
        var failed = new RedriveDialog(app, List.of(good), redrive, "tester");
        assertThat(failed.getElement().getTextRecursively()).contains("0 of 1 will be re-driven · 1 failed");
        assertThat(failed.csv()).contains("key-1,dead:0:1,,Failed: No Read access to audit");
        assertThat(failed.confirm.isEnabled()).isFalse();
        when(config.ui().pageSize()).thenReturn(1);
        assertThat(new ArchiveDialog(app, selected, redrive, "tester", true).confirm.isEnabled()).isFalse();
        assertThat(new ArchiveDialog(app, List.of(good), redrive, "tester", true).confirm.isEnabled()).isTrue();
    }

    @Test @SuppressWarnings("unchecked")
    void autoRefreshIsOptInRememberedAndPausesWhileSomeoneIsWorking() {
        assertThat(select("auto-refresh").isVisible()).isFalse();
        when(config.ui().autoRefreshOptions()).thenReturn(List.of(Duration.ofSeconds(5), Duration.ofMinutes(1)));
        when(browser.read("dead", good.location())).thenReturn(Optional.of(good));
        var layout = new MainLayout(config, access, audit, browser, history, redrive,
                Clock.fixed(TO, ZoneOffset.UTC), () -> "tester", build);
        var session = mock(VaadinSession.class);
        var deployment = mock(DeploymentConfiguration.class);
        when(session.hasLock()).thenReturn(true);
        when(session.getResourceRegistry()).thenReturn(new StreamResourceRegistry(session));
        when(session.getConfiguration()).thenReturn(deployment);
        var ui = new UI();
        ui.getInternals().setSession(session);
        UI.setCurrent(ui);
        ui.add(layout);
        assertThat(ui.getPollInterval()).as("off by default").isEqualTo(-1);

        var every = (com.vaadin.flow.component.select.Select<Duration>) find(layout, com.vaadin.flow.component.select.Select.class)
                .stream().filter(s -> s.hasClassName("auto-refresh")).findFirst().orElseThrow();
        assertThat(every.isVisible()).isTrue();
        assertThat(find(layout, com.vaadin.flow.component.select.Select.class).stream().filter(s -> s.hasClassName("auto-refresh")))
                .as("one control in the top bar").hasSize(1);
        assertThat(every.getParent().orElseThrow().hasClassName("settings-panel")).as("inside the account menu").isTrue();
        assertThat(every.getLabel()).isEqualTo("Auto-refresh");
        assertThat(every.getListDataView().getItems().map(every.getItemLabelGenerator()::apply))
                .containsExactly("Off", "Every 5 s", "Every 1 min");
        assertThat(every.getValue()).isEqualTo(Duration.ZERO);

        layout.setAutoRefresh(Duration.ofSeconds(5));
        assertThat(ui.getPollInterval()).isEqualTo(5000);
        verify(response).addCookie(argThat(c -> c.getName().equals(Preferences.AUTO_REFRESH) && c.getValue().equals("PT5S")));

        clearInvocations(browser);
        layout.autoRefreshTick(ui);
        verify(browser, times(1)).page(eq("dead"), any(), any(DlqBrowser.Bounds.class));

        Grid<DlqMessage> grid = find(layout, Grid.class).getFirst();
        grid.select(good);
        layout.autoRefreshTick(ui);
        verify(browser, times(1)).page(eq("dead"), any(), any(DlqBrowser.Bounds.class));
        assertThat(grid.getSelectedItems()).as("selection kept").containsExactly(good);
        grid.deselectAll();

        layout.open(good.location(), null);
        layout.autoRefreshTick(ui);
        verify(browser, times(1)).page(eq("dead"), any(), any(DlqBrowser.Bounds.class));
        layout.closeDrawer();

        layout.autoRefreshTick(ui);
        verify(browser, times(2)).page(eq("dead"), any(), any(DlqBrowser.Bounds.class));

        when(history.page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(0))).thenReturn(result());
        find(layout, Tabs.class).getFirst().setSelectedIndex(1);
        clearInvocations(browser, history);
        layout.autoRefreshTick(ui);
        verify(history, times(1)).page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(0));
        verify(browser, never()).page(eq("dead"), any(), any(DlqBrowser.Bounds.class));
        assertThat(every.getValue()).as("one setting for both tabs").isEqualTo(Duration.ofSeconds(5));
        assertThat(ui.getPollInterval()).isEqualTo(5000);

        layout.setAutoRefresh(Duration.ZERO);
        assertThat(ui.getPollInterval()).isEqualTo(-1);
        layout.autoRefreshTick(ui);
        verify(browser, never()).page(eq("dead"), any(), any(DlqBrowser.Bounds.class));
        verify(history, times(1)).page(eq("dead"), any(), any(), isNull(), isNull(), isNull(), eq(0));
        ui.remove(layout);
        assertThat(ui.getPollInterval()).isEqualTo(-1);
    }

    @Test @SuppressWarnings("unchecked")
    void autoRefreshCookieRestoresTheChoiceOnReloadForBothTabs() {
        when(config.ui().autoRefreshOptions()).thenReturn(List.of(Duration.ofSeconds(5), Duration.ofSeconds(10)));
        var session = mock(VaadinSession.class);
        var deployment = mock(DeploymentConfiguration.class);
        when(session.hasLock()).thenReturn(true);
        when(session.getResourceRegistry()).thenReturn(new StreamResourceRegistry(session));
        when(session.getConfiguration()).thenReturn(deployment);
        for (var tab : List.of("messages", "history")) {
            reload(new Cookie(Preferences.AUTO_REFRESH, "PT10S"), new Cookie("dlq-tab", tab));
            var ui = new UI();
            ui.getInternals().setSession(session);
            UI.setCurrent(ui);
            ui.add(app);
            var every = select("auto-refresh");
            assertThat(every.getValue()).as(tab).isEqualTo(Duration.ofSeconds(10));
            assertThat(ui.getPollInterval()).as(tab + ": the timer runs again after reload").isEqualTo(10_000);
        }
        // A value no longer offered (the admin removed it) or garbage falls back to Off.
        for (var stale : List.of("PT1M", "nonsense", "")) {
            reload(new Cookie(Preferences.AUTO_REFRESH, stale));
            var ui = new UI();
            ui.getInternals().setSession(session);
            UI.setCurrent(ui);
            ui.add(app);
            assertThat(app.autoRefresh()).as(stale).isEqualTo(Duration.ZERO);
            assertThat(ui.getPollInterval()).as(stale).isEqualTo(-1);
        }
        // Choosing Off deletes the cookie instead of storing it.
        clearInvocations(response);
        app.setAutoRefresh(Duration.ZERO);
        verify(response).addCookie(argThat(c -> c.getName().equals(Preferences.AUTO_REFRESH) && c.getMaxAge() == 0));
    }

    @Test void autoRefreshLabels() {
        assertThat(TopicView.every(Duration.ZERO)).isEqualTo("Off");
        assertThat(TopicView.every(Duration.ofSeconds(30))).isEqualTo("30 s");
        assertThat(TopicView.every(Duration.ofSeconds(90))).isEqualTo("90 s");
        assertThat(TopicView.every(Duration.ofMinutes(5))).isEqualTo("5 min");
    }

    @Test void topBarKeepsSettingsInTheAccountMenu() {
        var bar = find(app, Div.class).stream().filter(d -> d.hasClassName("topbar")).findFirst().orElseThrow();
        var direct = bar.getChildren().toList();
        assertThat(direct).hasSize(5);   // brand, tabs, cluster, account button, its menu
        assertThat(direct.get(2)).isInstanceOf(Span.class).satisfies(c -> assertThat(((Span) c).getText()).isEqualTo("dev"));
        var account = (Button) direct.get(3);
        assertThat(account.getAriaLabel()).contains("Account and settings");
        var menu = (com.vaadin.flow.component.popover.Popover) direct.get(4);
        assertThat(menu.getTarget()).isSameAs(account);
        var panel = find(menu, Div.class).stream().filter(d -> d.hasClassName("settings-panel")).findFirst().orElseThrow();
        assertThat(find(panel, Span.class)).extracting(Span::getText).contains("Signed in as", "tester");
        assertThat(find(panel, ComboBox.class)).extracting(ComboBox::getLabel).containsExactly("Time zone");
        assertThat(find(panel, Button.class)).anyMatch(b -> b.hasClassName("theme-toggle"));
        assertThat(find(panel, com.vaadin.flow.component.select.Select.class)).anyMatch(s -> s.hasClassName("auto-refresh"));
    }

    @Test void aboutShowsTheBuildTheSourceAndTheLicense() {
        when(build.get("commit")).thenReturn("60d532f");
        var bar = find(app, Div.class).stream().filter(d -> d.hasClassName("topbar")).findFirst().orElseThrow();
        var panel = find(bar, Div.class).stream().filter(d -> d.hasClassName("settings-panel")).findFirst().orElseThrow();
        var item = find(panel, Button.class).stream().filter(b -> b.hasClassName("about-item")).findFirst().orElseThrow();
        assertThat(item.getText()).isEqualTo("About");
        // A session that can check the GitHub link's scheme; the app itself stays detached.
        var session = mock(VaadinSession.class);
        var service = mock(com.vaadin.flow.server.VaadinService.class);
        var deployment = mock(DeploymentConfiguration.class);
        when(session.hasLock()).thenReturn(true);
        when(session.getService()).thenReturn(service);
        when(session.getConfiguration()).thenReturn(deployment);
        when(service.getDeploymentConfiguration()).thenReturn(deployment);
        when(deployment.getUrlSafeSchemes()).thenReturn(java.util.Set.of("https"));
        var ui = new UI();
        ui.getInternals().setSession(session);
        UI.setCurrent(ui);
        var menu = find(bar, com.vaadin.flow.component.popover.Popover.class).getFirst();
        menu.open();
        item.click();
        assertThat(menu.isOpened()).as("the menu closes").isFalse();
        ui.getInternals().getStateTree().runExecutionsBeforeClientResponse();   // an opened dialog joins the UI here
        var about = ui.getChildren().filter(AboutDialog.class::isInstance).map(AboutDialog.class::cast)
                .findFirst().orElseThrow();
        assertThat(about.isOpened()).isTrue();
        assertThat(about.getHeaderTitle()).isEqualTo("About Gx DLQ Manager");
        assertThat(about.isCloseOnOutsideClick()).isTrue();
        assertThat(find(about, Paragraph.class)).extracting(Paragraph::getText).containsExactly(
                "Gx DLQ Manager v2.3.4", "Browse, archive and re-drive Kafka dead-letter queues.",
                "Build: 2.3.4 (commit 60d532f)", "License: Apache License 2.0");
        var source = find(about, Anchor.class).getFirst();
        assertThat(source.getHref()).isEqualTo("https://github.com/ifnesi/graxa");
        assertThat(source.getTarget()).contains("_blank");
        assertThat(source.getElement().getAttribute("rel")).isEqualTo("noopener noreferrer");
        when(build.get("commit")).thenReturn(null);
        assertThat(find(new AboutDialog(build), Paragraph.class)).extracting(Paragraph::getText).contains("Build: 2.3.4");
    }

    @Test void signOutAppearsOnlyWithALogoutUrl() {
        assertThat(find(app, Anchor.class)).as("no sign-out link without identity.logout-url").allMatch(a -> a.hasClassName("csv"));
        when(config.identity()).thenReturn(new DlqProperties.Identity(List.of("X-Forwarded-User"), null, "/oauth2/sign_out"));
        var layout = new MainLayout(config, access, audit, browser, history, redrive,
                Clock.fixed(TO, ZoneOffset.UTC), () -> "tester", build);
        assertThat(find(layout, Anchor.class)).filteredOn(a -> !a.hasClassName("csv")).singleElement().satisfies(link -> {
            assertThat(link.getText()).isEqualTo("Sign out");
            assertThat(link.getHref()).isEqualTo("/oauth2/sign_out");
            assertThat(link.isRouterIgnore()).isTrue();
            assertThat(link.hasClassName("sign-out")).isTrue();
        });
    }

    @Test void pageActionsPassOnlyTheIntendedSelectionToConfirmation() {
        var layout = new MainLayout(config, access, audit, browser, history, redrive,
                Clock.fixed(TO, ZoneOffset.UTC), () -> "tester", build) {
            List<DlqMessage> drive, archive, restore;
            @Override void confirm(List<DlqMessage> selection) { drive = selection; }
            @Override void confirmArchive(List<DlqMessage> selection, boolean add) {
                if (add) archive = selection;
                else restore = selection;
            }
        };
        when(audit.find("dead", 0, 2)).thenReturn(AuditRecord.initial(denied).withArchive(true, "a", TO, "note"));
        when(config.ui().pageSize()).thenReturn(2);
        layout.refresh();
        button(layout, "Select all on page").click();
        button(layout, "Re-drive (1)").click();
        button(layout, "Archive (2)").click();
        button(layout, "Unarchive (1)").click();
        assertThat(layout.drive).containsExactlyInAnyOrder(good, denied);
        assertThat(layout.archive).containsExactlyInAnyOrder(good, denied);
        assertThat(layout.restore).containsExactly(denied);
        button(layout, "Clear").click();
        assertThat(button(layout, "Archive (0)").isEnabled()).isFalse();
        when(config.ui().pageSize()).thenReturn(1);
        button(layout, "Select all on page").click();
        assertThat(button(layout, "Archive (2)").isEnabled()).isFalse();
        assertThat(button(layout, "Unarchive (1)").isEnabled()).isTrue();
        assertThat(button(layout, "Re-drive (1)").isEnabled()).as("over the limit").isFalse();
        assertThat(find(layout, Span.class)).extracting(Span::getText).contains("Maximum 1 per action");
        var drawer = new MessageDrawer(layout, good, null, "dead", AVAILABLE, null);
        button(drawer, "Re-drive this message").click();
        assertThat(layout.drive).containsExactly(good);
        verifyNoInteractions(redrive);
    }

    @Test void prettyToggleRestoresTruncatedRawPreviewAndShowAllUsesSelectedFormat() {
        var dlq = new DlqProperties.Dlq("dead", List.of("bad"),
                DlqProperties.ValueFormat.XML, List.of("input"));
        String raw = "<root><child>text</child></root>";
        var record = new ConsumerRecord<byte[], byte[]>("dead", 0, 1, null, raw.getBytes(UTF_8));
        when(config.ui().messageDisplayLimit()).thenReturn(DataSize.ofBytes(10));
        var drawer = new MessageDrawer(app, new DlqMessage(dlq, record), null, "dead", AVAILABLE, null);
        var pretty = find(drawer, Checkbox.class).getFirst();
        var code = find(drawer, Pre.class).getLast();
        var show = button(drawer, "Show all");
        assertThat(pretty.isEnabled()).isTrue();
        assertThat(pretty.getValue()).isTrue();
        assertThat(code.getText()).isEqualTo("<root>\n  <");
        assertThat(show.isVisible()).isTrue();
        show.click();
        assertThat(code.getText()).isEqualTo("<root>\n  <child>text</child>\n</root>");
        assertThat(show.isVisible()).isFalse();
        pretty.setValue(false);
        assertThat(code.getText()).isEqualTo(raw.substring(0, 10));
        assertThat(show.isVisible()).isTrue();
        show.click();
        assertThat(code.getText()).isEqualTo(raw);
        assertThat(show.isVisible()).isFalse();
    }
}
