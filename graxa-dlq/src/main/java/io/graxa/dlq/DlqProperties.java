package io.graxa.dlq;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.hibernate.validator.constraints.UniqueElements;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.unit.DataSize;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;

@ConfigurationProperties("graxa-dlq")
@Validated
public record DlqProperties(
        @Valid Kafka kafka, @Valid @NotNull Audit audit, @NotBlank String transactionalId,
        @Valid @NotNull(message = "identity.user-headers is required") Identity identity, @Valid @NotNull Ui ui, @Valid @NotNull Branding branding,
        @Valid @NotNull(message = "access.refresh-interval is required") Access access, @NotEmpty List<@Valid @NotNull Dlq> dlqs) {

    public DlqProperties {
        dlqs = snapshot(dlqs);
        if (kafka == null) kafka = new Kafka(null);
    }

    // Leave missing values and null elements for Bean Validation to diagnose.
    private static <T> List<T> snapshot(List<T> values) {
        return values == null ? null : Collections.unmodifiableList(new ArrayList<>(values));
    }

    /**
     * Connection settings come from GRAXA_KAFKA_* environment variables or GRAXA_KAFKA_CONFIG_FILE
     * (io.graxa.common.ClientConfig), never from this file. {@code principal} only labels the
     * app's Kafka identity in ACL hints shown to operators.
     */
    public record Kafka(String principal) {
        public String label() {
            return principal == null || principal.isBlank() ? "the app's Kafka principal" : principal;
        }
    }

    public record Audit(@NotBlank @Pattern(regexp = "[^_].*") String topic,
                        @NotNull Duration retention, @NotNull Duration evictionInterval) {
        @AssertTrue(message = "audit.retention must be positive")
        public boolean isRetentionPositive() { return positive(retention); }

        @AssertTrue(message = "audit.eviction-interval must be positive")
        public boolean isEvictionIntervalPositive() { return positive(evictionInterval); }
    }

    public record Identity(@NotEmpty List<@NotBlank String> userHeaders, String localUser) {
        public Identity { userHeaders = snapshot(userHeaders); }
    }

    public record Ui(@NotNull @Positive Integer consumerPoolSize, @NotNull @Positive Integer pageSize, @NotNull @Positive Integer maxRedrive,
                     @NotNull @Positive Integer archiveNoteLimit, @NotNull @Positive Integer searchDebounceMs,
                     @NotNull @Positive Integer scanLimit, @NotNull ZoneId displayZone,
                     @NotNull Duration defaultRange, @NotNull DataSize messageDisplayLimit,
                     @NotNull DataSize prettyPrintLimit) {
        @AssertTrue(message = "ui.default-range must be positive")
        public boolean isDefaultRangePositive() { return positive(defaultRange); }

        @AssertTrue(message = "ui.message-display-limit must be positive")
        public boolean isMessageDisplayLimitPositive() {
            return messageDisplayLimit == null || messageDisplayLimit.toBytes() > 0;
        }

        @AssertTrue(message = "ui.pretty-print-limit must be positive")
        public boolean isPrettyPrintLimitPositive() {
            return prettyPrintLimit == null || prettyPrintLimit.toBytes() > 0;
        }
    }

    public record Branding(@NotBlank String title, @NotBlank String clusterLabel) {}

    public record Access(@NotNull Duration refreshInterval) {
        @AssertTrue(message = "access.refresh-interval must be positive")
        public boolean isRefreshIntervalPositive() { return positive(refreshInterval); }
    }

    private static boolean positive(Duration value) {
        return value == null || value.isPositive();
    }

    public enum ValueFormat { XML, JSON, TEXT }

    public record Dlq(@NotBlank String topic, @NotBlank String errorHeaderPrefix,
                      @NotBlank String redriveHeaderPrefix, @NotEmpty List<@NotBlank String> reasons,
                      @NotNull ValueFormat valueFormat, @NotNull @UniqueElements List<@NotBlank String> allowedTargets) {
        public Dlq {
            reasons = snapshot(reasons);
            allowedTargets = snapshot(allowedTargets);
        }
    }

    @AssertTrue(message = "dlqs.topic must be unique and disjoint from audit.topic and dlqs.allowed-targets; " +
                          "audit.topic cannot be an allowed target")
    public boolean isTopicLayoutValid() {
        if (dlqs == null || audit == null || dlqs.stream().anyMatch(java.util.Objects::isNull)) return true;
        var reserved = new HashSet<String>();
        reserved.add(audit.topic());
        for (Dlq dlq : dlqs) if (!reserved.add(dlq.topic())) return false;
        return dlqs.stream().allMatch(d -> d.allowedTargets() == null ||
                d.allowedTargets().stream().noneMatch(reserved::contains));
    }
}
