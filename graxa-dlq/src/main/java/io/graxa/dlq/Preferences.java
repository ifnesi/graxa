package io.graxa.dlq;

import com.vaadin.flow.server.VaadinRequest;
import com.vaadin.flow.server.VaadinResponse;
import jakarta.servlet.http.Cookie;

import java.time.Duration;
import java.time.ZoneId;
import java.util.List;

final class Preferences {
    static final String MESSAGES_SORT = "dlq-sort-messages";
    static final String HISTORY_SORT = "dlq-sort-history";
    static final String TAB = "dlq-tab";
    static final String THEME = "dlq-theme";
    static final String TIME_ZONE = "dlq-tz";
    static final String AUTO_REFRESH = "dlq-auto-refresh";
    static final String RANGE = "dlq-range";
    static final List<String> ZONES = ZoneId.getAvailableZoneIds().stream().sorted().toList();

    static String read(String name) {
        var request = VaadinRequest.getCurrent();
        if (request == null || request.getCookies() == null) return null;
        for (var cookie : request.getCookies()) {
            if (cookie.getName().equals(name)) return cookie.getValue();
        }
        return null;
    }

    static void save(String name, String value) {
        var cookie = new Cookie(name, value == null ? "" : value);
        cookie.setPath("/");
        cookie.setSecure(true);
        cookie.setHttpOnly(true);
        cookie.setAttribute("SameSite", "Strict");
        cookie.setMaxAge(value == null ? 0 : Math.toIntExact(Duration.ofDays(365).toSeconds()));
        VaadinResponse.getCurrent().addCookie(cookie);
    }

    static ZoneId zone(String saved, String browser, ZoneId fallback) {
        if (saved != null && ZONES.contains(saved)) return ZoneId.of(saved);
        if (browser != null && ZONES.contains(browser)) return ZoneId.of(browser);
        return fallback;
    }
}
