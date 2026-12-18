package io.graxa.dlq;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.assertj.core.api.Assertions.assertThat;

/** Security audit proofs. Same server wiring as ProbeTest. */
@SpringBootTest(classes = ProbeTest.Server.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"management.server.port=0", "management.server.address=127.0.0.1"})
@ContextConfiguration(initializers = ProbeTest.Settings.class)
class SecAuditWebTest {
    @MockitoBean AccessService access;
    @LocalServerPort int app;

    /** F-3: authenticated responses forbid framing. The app sets X-Frame-Options and CSP
     *  frame-ancestors itself instead of relying on a login proxy or ingress to add them. */
    @Test void authenticatedResponsesForbidFraming() throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app + "/"))
                .header("X-Forwarded-User", "alice").GET().build();
        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.discarding());
        assertThat(response.statusCode()).as("passed the identity filter").isNotEqualTo(403);
        boolean framingBlocked = response.headers().firstValue("X-Frame-Options").isPresent()
                || response.headers().firstValue("Content-Security-Policy").map(v -> v.contains("frame-ancestors")).orElse(false);
        assertThat(framingBlocked).as("X-Frame-Options or CSP frame-ancestors on " + response.headers().map()).isTrue();
    }
}
