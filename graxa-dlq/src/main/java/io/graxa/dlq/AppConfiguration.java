package io.graxa.dlq;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(DlqProperties.class)
class AppConfiguration {
    // Spring otherwise supplies defaults for omitted listener and probe settings.
    AppConfiguration(Environment env) {
        DlqProperties.rejectRemoved(Binder.get(env));
        for (String key : new String[]{"server.address", "server.port", "management.server.address",
                "management.server.port", "management.endpoints.web.exposure.include",
                "management.endpoints.web.discovery.enabled", "management.endpoint.health.probes.enabled",
                "management.endpoint.health.group.readiness.include" }) {
            if (env.getRequiredProperty(key).isBlank()) {
                throw new IllegalArgumentException(key + " must not be blank");
            }
        }
    }
}
