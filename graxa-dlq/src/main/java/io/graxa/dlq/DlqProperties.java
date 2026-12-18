package io.graxa.dlq;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.hibernate.validator.constraints.UniqueElements;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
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
        @Valid @NotNull(message = "access.refresh-interval is required") Access access, @NotEmpty List<@Valid @NotNull Dlq> dlqs,
        @Valid AutoArchive autoArchive) {

    @ConstructorBinding
    public DlqProperties {
        dlqs = snapshot(dlqs);
        if (kafka == null) kafka = new Kafka(null);
        if (autoArchive == null) autoArchive = new AutoArchive(null);
    }

    public DlqProperties(Kafka kafka, Audit audit, String transactionalId, Identity identity, Ui ui, Branding branding,
                         Access access, List<Dlq> dlqs) {
        this(kafka, audit, transactionalId, identity, ui, branding, access, dlqs, null);
    }

    /**
     * How often the background sweep archives messages that reached {@code dlqs[].auto-archive-attempts}.
     * Read by {@link AutoArchiver}'s schedule as {@value #INTERVAL_PROPERTY}.
     */
    public record AutoArchive(Duration interval) {
        static final String INTERVAL_PROPERTY = "${graxa-dlq.auto-archive.interval:1m}";
        static final Duration DEFAULT_INTERVAL = Duration.ofMinutes(1);

        public AutoArchive { if (interval == null) interval = DEFAULT_INTERVAL; }

        @AssertTrue(message = "auto-archive.interval must be positive")
        public boolean isIntervalPositive() { return positive(interval); }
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

    public record Ui(@NotNull @Positive Integer consumerPoolSize, @NotNull @Positive Integer pageSize, @NotNull @Positive Integer maxRedrive,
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
     * One dead-letter topic. Only the source headers ({@code __dlq.errors.topic}, partition, offset)
     * are needed: a Kafka share group (Queues for Kafka) DLQ has nothing else. errorHeaderPrefix and
     * reasons describe optional extra details, such as graxa-convert's {@code __dlq.graxa.errors.*}.
     */
    public record Dlq(@NotBlank String topic, @Pattern(regexp = ".*\\S.*") String errorHeaderPrefix,
                      @Pattern(regexp = ".*\\S.*") String redriveHeaderPrefix, @NotNull List<@NotBlank String> reasons,
                      ValueFormat valueFormat, @NotNull @UniqueElements List<@NotBlank String> allowedTargets,
                      @PositiveOrZero Integer autoArchiveAttempts, @NotBlank String sourceHeaderPrefix) {
        /** Archive untouched messages automatically from this attempt on; 0 turns it off. */
        static final int DEFAULT_AUTO_ARCHIVE_ATTEMPTS = 5;
        /**
         * Source topic, partition, offset, group and delivery count: the header names of Kafka's
         * share group (Queues for Kafka) dead-letter queues, which graxa-convert also writes.
         */
        static final String DEFAULT_SOURCE_HEADER_PREFIX = "__dlq.errors.";
        /** The lineage headers a re-drive adds: count, from, by, at, original.timestamp. */
        static final String DEFAULT_REDRIVE_HEADER_PREFIX = "__dlq.graxa.redrive.";

        @ConstructorBinding
        public Dlq {
            reasons = reasons == null ? List.of() : snapshot(reasons);
            allowedTargets = snapshot(allowedTargets);
            if (autoArchiveAttempts == null) autoArchiveAttempts = DEFAULT_AUTO_ARCHIVE_ATTEMPTS;
            if (sourceHeaderPrefix == null) sourceHeaderPrefix = DEFAULT_SOURCE_HEADER_PREFIX;
            if (valueFormat == null) valueFormat = ValueFormat.AUTO;
            if (redriveHeaderPrefix == null) redriveHeaderPrefix = DEFAULT_REDRIVE_HEADER_PREFIX;
        }

        public Dlq(String topic, String errorHeaderPrefix, String redriveHeaderPrefix, List<String> reasons,
                   ValueFormat valueFormat, List<String> allowedTargets, Integer autoArchiveAttempts) {
            this(topic, errorHeaderPrefix, redriveHeaderPrefix, reasons, valueFormat, allowedTargets, autoArchiveAttempts, null);
        }

        public Dlq(String topic, String errorHeaderPrefix, String redriveHeaderPrefix, List<String> reasons,
                   ValueFormat valueFormat, List<String> allowedTargets) {
            this(topic, errorHeaderPrefix, redriveHeaderPrefix, reasons, valueFormat, allowedTargets, null, null);
        }

        boolean autoArchives() { return autoArchiveAttempts > 0; }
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
