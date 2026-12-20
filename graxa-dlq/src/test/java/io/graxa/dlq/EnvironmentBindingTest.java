package io.graxa.dlq;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.SystemEnvironmentPropertySource;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The chart and the docs set graxa-dlq properties with one underscore per dot or dash
 * (GRAXA_DLQ_IDENTITY_LOGOUT_URL). If that form did not bind, the chart's Sign out link would silently vanish.
 */
class EnvironmentBindingTest {
    private static final SystemEnvironmentPropertySource ENV = new SystemEnvironmentPropertySource("env", Map.of(
            "GRAXA_DLQ_IDENTITY_LOGOUT_URL", "/oauth2/sign_out",
            "GRAXA_DLQ_UI_PAGE_SIZE", "50",
            "GRAXA_DLQ_BRANDING_CLUSTER_LABEL", "prod"));

    @Test void underscoreFormBindsToDashedProperties() {
        var binder = new Binder(ConfigurationPropertySources.from(ENV));
        assertThat(binder.bind("graxa-dlq.identity.logout-url", String.class).get()).isEqualTo("/oauth2/sign_out");
        assertThat(binder.bind("graxa-dlq.ui.page-size", Integer.class).get()).isEqualTo(50);
        assertThat(binder.bind("graxa-dlq.branding.cluster-label", String.class).get()).isEqualTo("prod");
    }
}
