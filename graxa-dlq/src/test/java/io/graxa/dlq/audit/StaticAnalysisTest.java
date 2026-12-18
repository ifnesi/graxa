package io.graxa.dlq;

import com.vaadin.flow.internal.CurrentInstance;
import com.vaadin.flow.server.VaadinResponse;
import jakarta.servlet.http.Cookie;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class StaticAnalysisTest {
    @Test void dlqConfigurationKeepsIndependentCollections() {
        var headers = new ArrayList<>(List.of("X-Test-Identity"));
        var identity = new DlqProperties.Identity(headers, null, null);
        var reasons = new ArrayList<>(List.of("sample"));
        var targets = new ArrayList<>(List.of("output"));
        var dlq = new DlqProperties.Dlq("dead", "err.", "retry.", reasons,
                DlqProperties.ValueFormat.TEXT, targets);
        var queues = new ArrayList<>(List.of(dlq));
        var config = config(identity, queues);

        headers.clear();
        reasons.clear();
        targets.clear();
        queues.clear();

        assertAll(
                () -> assertEquals(List.of("X-Test-Identity"), config.identity().userHeaders(), "identity headers"),
                () -> assertEquals(List.of("sample"), dlq.reasons(), "reason labels"),
                () -> assertEquals(List.of("output"), dlq.allowedTargets(), "allowed targets"),
                () -> assertEquals(List.of(dlq), config.dlqs(), "configured queues"));
    }

    @Test void dlqAccessorsCannotChangeConfiguration() {
        var identity = new DlqProperties.Identity(new ArrayList<>(List.of("X-Test-Identity")), null, null);
        var dlq = new DlqProperties.Dlq("dead", "err.", "retry.", new ArrayList<>(List.of("sample")),
                DlqProperties.ValueFormat.TEXT, new ArrayList<>(List.of("output")));
        var config = config(identity, new ArrayList<>(List.of(dlq)));

        clearIfWritable(config.identity().userHeaders());
        clearIfWritable(dlq.reasons());
        clearIfWritable(dlq.allowedTargets());
        clearIfWritable(config.dlqs());

        assertAll(
                () -> assertEquals(List.of("X-Test-Identity"), config.identity().userHeaders(), "identity headers"),
                () -> assertEquals(List.of("sample"), dlq.reasons(), "reason labels"),
                () -> assertEquals(List.of("output"), dlq.allowedTargets(), "allowed targets"),
                () -> assertEquals(List.of(dlq), config.dlqs(), "configured queues"));
    }

    private static DlqProperties config(DlqProperties.Identity identity, List<DlqProperties.Dlq> queues) {
        return new DlqProperties(
                new DlqProperties.Kafka("test-user"),
                new DlqProperties.Audit("audit", Duration.ofDays(7), Duration.ofMinutes(1)),
                "audit-test", identity,
                new DlqProperties.Ui(1, 20, 5, 200, 250, 100, ZoneOffset.UTC, Duration.ofHours(1),
                        DataSize.ofKilobytes(32), DataSize.ofKilobytes(8), List.of()),
                new DlqProperties.Branding("Test", "test"),
                new DlqProperties.Access(Duration.ofMinutes(1)), queues);
    }

    private static void clearIfWritable(Collection<?> values) {
        try {
            values.clear();
        } catch (UnsupportedOperationException readOnly) {
            // Read-only accessors also preserve the configuration.
        }
    }

    @Test void preferenceCookieHasSecureAndHttpOnlyFlags() {
        var response = mock(VaadinResponse.class);
        var cookies = ArgumentCaptor.forClass(Cookie.class);
        CurrentInstance.set(VaadinResponse.class, response);
        try {
            Preferences.save(Preferences.TAB, "history");
            verify(response).addCookie(cookies.capture());
        } finally {
            CurrentInstance.clearAll();
        }

        var cookie = cookies.getValue();
        assertAll(
                () -> assertTrue(cookie.getSecure(), "Secure"),
                () -> assertTrue(cookie.isHttpOnly(), "HttpOnly"));
    }
}
