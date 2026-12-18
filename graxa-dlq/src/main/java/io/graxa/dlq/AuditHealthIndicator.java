package io.graxa.dlq;

import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("audit")
class AuditHealthIndicator implements HealthIndicator {
    private final AccessService access;

    AuditHealthIndicator(AccessService access) {
        this.access = access;
    }

    @Override public Health health() {
        return (access.ready() ? Health.up() : Health.outOfService()).build();
    }
}
