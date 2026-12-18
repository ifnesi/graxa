package io.graxa.dlq;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.PropertiesPropertySource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

@SpringBootTest(classes = ProbeTest.Server.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"management.server.port=0", "management.server.address=127.0.0.1"})
@ContextConfiguration(initializers = ProbeTest.Settings.class)
class ProbeTest {
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(excludeName = {
            "com.vaadin.flow.spring.SpringBootAutoConfiguration", "com.vaadin.flow.spring.SpringSecurityAutoConfiguration",
            "com.vaadin.flow.spring.VaadinApplicationConfiguration", "com.vaadin.flow.spring.VaadinScopesConfig",
            "com.vaadin.flow.spring.VaadinServletConfiguration"})
    @Import({AppConfiguration.class, IdentityFilter.class, AuditHealthIndicator.class})
    static class Server {}

    static class Settings implements ApplicationContextInitializer<ConfigurableApplicationContext> {
        public void initialize(ConfigurableApplicationContext context) {
            var yaml = new YamlPropertiesFactoryBean();
            yaml.setResources(new FileSystemResource("config/application.yaml"));
            var values = yaml.getObject();
            context.getEnvironment().getPropertySources().addLast(new PropertiesPropertySource("example", values));
        }
    }

    @MockitoBean AccessService access;
    @LocalServerPort int app;
    @LocalManagementPort int management;
    private final HttpClient client = HttpClient.newHttpClient();

    private int status(int port, String path) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).GET().build();
        return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    @Test void separateHealthListenerTracksAuditAndAccessWithoutProxyHeaders() throws Exception {
        assertThat(management).isNotEqualTo(app);
        assertThat(status(app, "/")).isEqualTo(403);
        assertThat(status(management, "/actuator/health/liveness")).isEqualTo(200);
        assertThat(status(management, "/actuator/health/readiness")).isEqualTo(503);
        when(access.ready()).thenReturn(true);
        assertThat(status(management, "/actuator/health/readiness")).isEqualTo(200);
        assertThat(status(management, "/actuator/health")).isEqualTo(200);
        assertThat(status(management, "/actuator")).isEqualTo(404);
        assertThat(status(management, "/actuator/env")).isEqualTo(404);
        assertThat(status(management, "/")).isEqualTo(404);
    }
}
