package io.graxa.dlq;

import com.vaadin.flow.component.applayout.AppLayout;
import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.icon.VaadinIcon;
import com.vaadin.flow.component.html.*;
import com.vaadin.flow.component.masterdetaillayout.MasterDetailLayout;
import com.vaadin.flow.component.notification.Notification;
import com.vaadin.flow.component.combobox.ComboBox;
import com.vaadin.flow.component.tabs.Tab;
import com.vaadin.flow.component.tabs.Tabs;
import com.vaadin.flow.router.HasDynamicTitle;
import com.vaadin.flow.router.Route;
import com.vaadin.flow.theme.lumo.Lumo;

import org.springframework.boot.info.BuildProperties;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;

import static io.graxa.dlq.AccessService.Availability.*;

@Route("")
public class MainLayout extends AppLayout implements HasDynamicTitle {
    final DlqProperties config;
    final AccessService access;
    final AuditService audit;
    final DlqBrowser browser;
    final HistoryService history;
    final Clock clock;
    private final RedriveService redrive;
    private final String user;
    private final MasterDetailLayout split = new MasterDetailLayout();
    private final Button theme = new Button();
    private boolean dark;
    private final DateTimeFormatter time = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSS");
    private final ComboBox<String> zones = new ComboBox<>();
    private boolean zoneChosen;
    ZoneId zone;
    private final Tab messages = new Tab("Messages");
    private final Tabs tabs = new Tabs(messages, new Tab("History"));
    private TopicView view;
    private MessagesView messagesView;
    private HistoryView historyView;

    public MainLayout(DlqProperties config, AccessService access, AuditService audit, DlqBrowser browser,
                      HistoryService history, RedriveService redrive, Clock clock, Identity identity,
                      BuildProperties build) {
        this.config = config;
        this.access = access;
        this.audit = audit;
        this.browser = browser;
        this.history = history;
        this.redrive = redrive;
        this.clock = clock;
        user = identity.user();
        String saved = Preferences.read(Preferences.TIME_ZONE);
        zoneChosen = saved != null && Preferences.ZONES.contains(saved);
        zone = Preferences.zone(saved, null, config.ui().displayZone());
        var version = new Span("v" + build.getVersion());
        version.addClassName("brand-version");
        var logo = new Image(Application.ICON, ""); // decorative: the title follows
        logo.addClassName("brand-logo");
        var name = new Div(new Span(getPageTitle()), version);
        name.addClassName("brand-text");
        var brand = new Div(logo, name);
        brand.addClassName("brand");
        tabs.setSelectedIndex("history".equals(Preferences.read(Preferences.TAB)) ? 1 : 0);
        tabs.addSelectedChangeListener(e -> {
            showTab(view.dlq);
            Preferences.save(Preferences.TAB, tabs.getSelectedTab() == messages ? "messages" : "history");
        });
        choose(config.dlqs().getFirst());
        var recheck = new Button("Re-check access", e -> {
            access.refresh();
            refresh();
        });
        theme.addClassName("theme-toggle");
        setTheme(Lumo.DARK.equals(Preferences.read(Preferences.THEME)));
        theme.addClickListener(e -> {
            setTheme(!dark);
            Preferences.save(Preferences.THEME, dark ? Lumo.DARK : Lumo.LIGHT);
        });
        zones.setAriaLabel("Time zone");
        zones.setTooltipText("Time zone");
        zones.addClassName("time-zone");
        zones.setItems(Preferences.ZONES);
        zones.setValue(zone.getId());
        zones.addValueChangeListener(e -> {
            if (e.getValue() == null) {
                zones.setValue(zone.getId());
                return;
            }
            if (e.isFromClient()) {
                zoneChosen = true;
                Preferences.save(Preferences.TIME_ZONE, e.getValue());
            }
            ZoneId next = ZoneId.of(e.getValue());
            if (!next.equals(zone)) {
                view.changeZone(next);
                zone = next;
                view.redrawTimes();
                if (split.getDetail() instanceof MessageDrawer drawer) drawer.updateTimes();
            }
        });
        addAttachListener(e -> {
            var ui = e.getUI();
            ui.getElement().getThemeList().set(Lumo.DARK, dark);
            if (zoneChosen) return;
            var details = ui.getPage().getExtendedClientDetails();
            if (details == null) return;
            if (details.getTimeZoneId() != null) applyBrowserZone(details.getTimeZoneId());
            else details.refresh(updated -> applyBrowserZone(updated.getTimeZoneId()));
        });
        var cluster = new Span(config.branding().clusterLabel());
        cluster.addClassName("cluster");
        var top = new Div(brand, tabs, cluster, new Span(user), zones, recheck, theme);
        top.addClassName("topbar");
        addToNavbar(top);
        split.setSizeFull();
        split.setForceOverlay(true);
        split.setOverlaySize("min(48rem, 88vw)");
        split.addBackdropClickListener(e -> closeDrawer());
        split.addDetailEscapePressListener(e -> closeDrawer());
        setContent(split);
    }

    private void setTheme(boolean enabled) {
        dark = enabled;
        theme.setIcon((dark ? VaadinIcon.SUN : VaadinIcon.MOON).create());
        String text = dark ? "Switch to light theme" : "Switch to dark theme";
        theme.setAriaLabel(text);
        theme.setTooltipText(text);
        getUI().ifPresent(ui -> ui.getElement().getThemeList().set(Lumo.DARK, dark));
    }

    void applyBrowserZone(String browserZone) {
        if (!zoneChosen) zones.setValue(Preferences.zone(null, browserZone, config.ui().displayZone()).getId());
    }

    @Override public String getPageTitle() { return config.branding().title(); }

    void choose(DlqProperties.Dlq dlq) {
        messagesView = null;
        historyView = null;
        showTab(dlq);
    }

    private void showTab(DlqProperties.Dlq dlq) {
        var previous = view;
        if (tabs.getSelectedTab() == messages) {
            if (messagesView == null) messagesView = new MessagesView(this, dlq);
            view = messagesView;
        } else {
            if (historyView == null) historyView = new HistoryView(this, dlq);
            view = historyView;
        }
        if (previous != null) {
            view.copyRange(previous);
            previous.clearResults();
        }
        closeDrawer();
        split.setMaster(view);
        view.runSearch();
    }

    String time(Instant value) { return value == null ? "—" : time.withZone(zone).format(value); }
    void closeDrawer() { split.setDetail(null); }
    void refresh() {
        closeDrawer();
        view.load();
    }

    void open(DlqMessage.Location location, AuditRecord fallback) {
        String topic = view.dlq.topic();
        var check = access.snapshot();
        var availability = check.availability(topic, location.partition(), location.offset());
        if (!check.permission(topic).read()) availability = NO_ACCESS;
        DlqMessage message = null;
        if (availability == AVAILABLE) {
            try {
                message = browser.read(topic, location).orElse(null);
            } catch (RuntimeException failure) {
                Notification.show("Cannot read " + topic + ". Re-check access.");
                return;
            }
        }
        var row = audit.find(topic, location.partition(), location.offset());
        split.setDetail(new MessageDrawer(this, message, row == null ? fallback : row, topic, availability));
    }

    void confirm(List<DlqMessage> selected) {
        new RedriveDialog(this, selected, redrive, user).open();
    }

    void confirmArchive(List<DlqMessage> selected, boolean archive) {
        new ArchiveDialog(this, selected, redrive, user, archive).open();
    }

    Div badges(Status status, AuditRecord previous) {
        var group = new Div();
        group.addClassName("status-badges");
        boolean archived = previous != null && previous.archived();
        if (!status.label().isEmpty() && (!archived || !status.selectable() || previous.redriven()))
            group.add(status.badge());
        if (previous != null && previous.redriven() && !status.selectable()) group.add(redriven(previous).badge());
        if (archived) {
            var badge = badge("Archived", "muted");
            badge.getElement().setAttribute("title", "Archived by " + previous.archivedBy() + " at "
                    + time(previous.archivedAt()) + (previous.archiveNote() == null ? "" : " · " + previous.archiveNote()));
            group.add(badge);
        }
        return group;
    }

    private Status redriven(AuditRecord row) {
        return new Status("Re-driven", "ok", "Re-driven by " + row.redrivenBy() + " at " + time(row.redrivenAt()), true);
    }

    static Span redrives(AuditRecord row) {
        var count = new Span(Integer.toString(row == null ? 0 : row.redrives()));
        if (row != null && row.redriven() && row.attempt() == null)
            count.getElement().setAttribute("title", "older entry: exact count not recorded");
        return count;
    }

    static Span badge(String label, String tone) {
        var badge = new Span(label);
        badge.addClassNames("badge", tone);
        return badge;
    }

    static Div banner(String text) {
        var banner = new Div();
        banner.setText(text);
        banner.addClassName("access-banner");
        return banner;
    }

    record Status(String label, String tone, String detail, boolean selectable) {
        Span badge() {
            var badge = MainLayout.badge(label, tone);
            badge.getElement().setAttribute("title", detail);
            return badge;
        }
    }

    static final String REDRIVE_OFF = "Re-drive is off: no target topics are configured for this DLQ";

    Status status(DlqMessage message, AccessService.Snapshot check, AuditRecord previous) {
        if (message.dlq().allowedTargets().isEmpty()) {
            if (previous == null || !previous.archived() && !previous.redriven())
                return new Status("Pending", "pending", "Pending", false);
            return new Status("", "muted", REDRIVE_OFF, false);
        }
        String source = message.source();
        return switch (check.status(message.dlq(), source, previous != null && previous.redriven())) {
            case READY -> new Status("Pending", "pending", "Pending", true);
            case REDRIVEN -> redriven(previous);
            case CHECKING -> new Status("Checking", "muted", check.incompleteReason(time(check.failedAt())), false);
            case NO_SOURCE -> new Status("Unknown source", "error", "Unknown source topic", false);
            case NOT_ALLOWED -> new Status("Not allowed", "warn",
                    "Not in the allow-list: ask an admin to add " + source + " to the graxa-dlq config", false);
            case TOPIC_MISSING -> new Status("Topic missing", "warn", "Topic " + source + " doesn't exist", false);
            case NO_WRITE_ACCESS -> new Status("No write access", "error", "No write access to " + source
                    + ": ask an admin for a Write ACL for " + config.kafka().label(), false);
        };
    }

    boolean canArchive(AccessService.Snapshot check, String topic) {
        return check.ready() && check.auditUsable(config.audit().topic()) && check.permission(topic).read()
                && !check.failedTopics().contains(topic) && !check.failedTopics().contains(config.audit().topic());
    }

    boolean usable(AccessService.Snapshot check) {
        return check.ready() && check.failedAt() == null && check.auditUsable(config.audit().topic());
    }
}
