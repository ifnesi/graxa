package io.graxa.dlq;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.hibernate.validator.constraints.UniqueElements;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.util.unit.DataSize;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.stream.Stream;

@ConfigurationProperties("graxa-dlq")
@Validated
public record DlqProperties(
        @Valid @NotNull Audit audit, @NotBlank String transactionalId,
        @Valid @NotNull(message = "identity.user-headers is required") Identity identity, @Valid @NotNull Ui ui, @Valid @NotNull Branding branding,
        @Valid @NotNull(message = "access.refresh-interval is required") Access access, @NotEmpty List<@Valid @NotNull Dlq> dlqs) {

    @ConstructorBinding
    public DlqProperties {
        dlqs = snapshot(dlqs);
    }

    /**
     * graxa-dlq.kafka.principal was removed in v0.3.0: it only named the app in ACL hints, and read
     * like its Kafka credentials. A leftover one, in YAML or as GRAXA_DLQ_KAFKA_PRINCIPAL, stops the
     * start instead of being ignored.
     */
    static void rejectRemoved(Binder binder) {
        if (binder.bind("graxa-dlq.kafka.principal", String.class).isBound()
                || binder.bind("graxa-dlq.kafka", Bindable.mapOf(String.class, Object.class)).isBound())
            throw new IllegalStateException("graxa-dlq.kafka.principal was removed in v0.3.0: delete it (it was only"
                    + " a label in ACL hints; Kafka connection and credentials come from GRAXA_KAFKA_*)");
    }

    /** The configured DLQ on {@code topic}. */
    Dlq dlq(String topic) {
        return dlqs().stream().filter(d -> d.topic().equals(topic)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unconfigured DLQ: " + topic));
    }

    // Leave missing values and null elements for Bean Validation to diagnose.
    private static <T> List<T> snapshot(List<T> values) {
        return values == null ? null : Collections.unmodifiableList(new ArrayList<>(values));
    }

    public record Audit(@NotBlank @Pattern(regexp = "[^_].*") String topic,
                        @NotNull Duration retention, @NotNull Duration evictionInterval) {
        @AssertTrue(message = "audit.retention must be positive")
        public boolean isRetentionPositive() { return positive(retention); }

        @AssertTrue(message = "audit.eviction-interval must be positive")
        public boolean isEvictionIntervalPositive() { return positive(evictionInterval); }
    }

    /**
     * @param logoutUrl optional: where "Sign out" sends the browser, usually the login proxy's
     *                  sign-out endpoint (oauth2-proxy: /oauth2/sign_out). No button when unset.
     */
    public record Identity(@NotEmpty List<@NotBlank String> userHeaders, String localUser, String logoutUrl) {
        public Identity { userHeaders = snapshot(userHeaders); }

        @AssertTrue(message = "identity.logout-url must be a path starting with / or an http(s) URL")
        public boolean isLogoutUrlSafe() {
            if (logoutUrl == null) return true;
            String url = logoutUrl.strip();
            if (url.isEmpty() || !url.equals(logoutUrl) || url.chars().anyMatch(Character::isISOControl)) return false;
            if (url.startsWith("/")) return !url.startsWith("//") && !url.startsWith("/\\");
            try {
                var uri = java.net.URI.create(url);
                return uri.getHost() != null && ("https".equalsIgnoreCase(uri.getScheme()) || "http".equalsIgnoreCase(uri.getScheme()));
            } catch (IllegalArgumentException invalid) {
                return false;
            }
        }
    }

    public record Ui(@NotNull @Positive Integer consumerPoolSize, @NotNull @Positive Integer pageSize,
                     @NotNull @Positive Integer archiveNoteLimit, @NotNull @Positive Integer searchDebounceMs,
                     @NotNull @Positive Integer scanLimit, @NotNull ZoneId displayZone,
                     @NotNull Duration defaultRange, @NotNull DataSize messageDisplayLimit,
                     @NotNull DataSize prettyPrintLimit,
                     @NotNull(message = "ui.auto-refresh-options is required (an empty list turns auto-refresh off)")
                     List<@NotNull Duration> autoRefreshOptions) {
        public Ui { autoRefreshOptions = autoRefreshOptions == null ? null : List.copyOf(autoRefreshOptions); }

        @AssertTrue(message = "ui.auto-refresh-options must be distinct and at least 1s each")
        public boolean isAutoRefreshOptionsValid() {
            return autoRefreshOptions == null || (autoRefreshOptions.stream().allMatch(d -> d.compareTo(Duration.ofSeconds(1)) >= 0)
                    && new HashSet<>(autoRefreshOptions).size() == autoRefreshOptions.size());
        }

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

    /** How the Pretty view reads a value. AUTO: XML or JSON, whichever the value is; anything else as is. */
    public enum ValueFormat { AUTO, XML, JSON, TEXT }

    /**
     * One dead-letter topic. Each record's writer is read from its own headers: graxa-convert
     * ({@code __graxa.errors.*}), Queues for Kafka ({@code __dlq.errors.*}), Kafka Connect
     * ({@code __connect.errors.*}) and Kafka Streams ({@code __streams.errors.*}, KIP-1034) are built in. sourceHeaderPrefix and errorHeaderPrefix describe one
     * other writer (Other): its source topic, partition and offset headers, and its reason, message
     * and stack trace headers. reasons: the Reason filter's choices.
     * timestampTolerance: how much older than the records before it a record may be stamped. Set, a
     * search stops each partition at its first record stamped after the range's end plus this, instead
     * of reading to the end (unset: exact, read to the end).
     */
    public record Dlq(@NotBlank String topic, @Pattern(regexp = ".*\\S.*") String errorHeaderPrefix,
                      @NotNull List<@NotBlank String> reasons,
                      ValueFormat valueFormat, @NotNull @UniqueElements List<@NotBlank String> allowedTargets,
                      @Pattern(regexp = ".*\\S.*") String sourceHeaderPrefix, Duration timestampTolerance) {
        @ConstructorBinding
        public Dlq {
            reasons = reasons == null ? List.of() : snapshot(reasons);
            allowedTargets = snapshot(allowedTargets);
            if (valueFormat == null) valueFormat = ValueFormat.AUTO;
        }

        public Dlq(String topic, List<String> reasons, ValueFormat valueFormat, List<String> allowedTargets) {
            this(topic, null, reasons, valueFormat, allowedTargets, null, null);
        }

        @AssertTrue(message = "dlqs.error-header-prefix needs dlqs.source-header-prefix: together they describe one other writer")
        public boolean isErrorPrefixPaired() { return errorHeaderPrefix == null || sourceHeaderPrefix != null; }

        @AssertTrue(message = "dlqs.source-header-prefix and dlqs.error-header-prefix must not overlap the built-in"
                              + " __graxa.errors., __dlq.errors., __connect.errors. or __streams.errors.")
        public boolean isPrefixOwn() {
            return Stream.of(sourceHeaderPrefix, errorHeaderPrefix).filter(java.util.Objects::nonNull)
                    .noneMatch(p -> DlqMessage.RESERVED.stream().anyMatch(r -> p.startsWith(r) || r.startsWith(p)));
        }

        @AssertTrue(message = "dlqs.timestamp-tolerance must not be negative")
        public boolean isTimestampToleranceValid() { return timestampTolerance == null || !timestampTolerance.isNegative(); }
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
