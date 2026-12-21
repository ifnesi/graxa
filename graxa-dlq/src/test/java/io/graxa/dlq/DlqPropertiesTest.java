package io.graxa.dlq;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.PropertiesPropertySource;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.Resource;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class DlqPropertiesTest {
    private static Properties yaml(Resource file) {
        var loader = new YamlPropertiesFactoryBean();
        loader.setResources(file);
        return loader.getObject();
    }

    private static Properties example() {
        return yaml(new FileSystemResource("config/application.yaml"));
    }

    private ApplicationContextRunner runner(Properties values) {
        return new ApplicationContextRunner().withUserConfiguration(AppConfiguration.class)
                .withInitializer(c -> c.getEnvironment().getPropertySources()
                        .addFirst(new PropertiesPropertySource("yaml", values)));
    }

    @Test void shippedConfigurationBindsWithoutLocalUserOrReDriveTargets() {
        runner(example()).run(c -> {
            assertThat(c).hasNotFailed();
            var config = c.getBean(DlqProperties.class);
            assertThat(config.identity().localUser()).isNull();
            // Safe by default: nothing can be re-driven until an operator lists the targets.
            assertThat(config.dlqs()).allSatisfy(d -> assertThat(d.allowedTargets()).isEmpty());
        });
    }

    @Test void theRemovedKafkaPrincipalStopsTheStartFromYamlOrTheEnvironment() {
        var values = example();
        values.setProperty("graxa-dlq.kafka.principal", "graxa-dlq");
        runner(values).run(c -> assertThat(c).getFailure().rootCause()
                .hasMessageContaining("graxa-dlq.kafka.principal was removed in v0.3.0"));
        runner(example()).withInitializer(c -> c.getEnvironment().getPropertySources().addFirst(
                        new SystemEnvironmentPropertySource("env", Map.of("GRAXA_DLQ_KAFKA_PRINCIPAL", "graxa-dlq"))))
                .run(c -> assertThat(c).getFailure().rootCause()
                        .hasMessageContaining("graxa-dlq.kafka.principal was removed in v0.3.0"));
        // The Kafka client's own variables are not the app's settings: they still start it.
        runner(example()).withInitializer(c -> c.getEnvironment().getPropertySources().addFirst(
                        new SystemEnvironmentPropertySource("env", Map.of("GRAXA_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092",
                                "GRAXA_KAFKA_SECURITY_PROTOCOL", "SASL_SSL", "GRAXA_KAFKA_SASL_MECHANISM", "PLAIN"))))
                .run(c -> assertThat(c).hasNotFailed());
    }

    @Test void localConfigurationBinds() {
        runner(yaml(new FileSystemResource("scripts/application-local.yaml")))
                .withPropertyValues("spring.profiles.active=local")
                .run(c -> assertThat(c.getBean(DlqProperties.class).identity().localUser()).isNotBlank());
    }

    static Stream<String> settings() {
        var spring = example().keySet().stream().map(Object::toString)
                .filter(k -> !k.startsWith("graxa-dlq."));
        return Stream.concat(fields(DlqProperties.class, "graxa-dlq."), spring);
    }

    private static Stream<String> fields(Class<?> type, String prefix) {
        return Arrays.stream(type.getRecordComponents()).flatMap(field -> {
            String key = prefix + field.getName().replaceAll("([A-Z])", "-$1").toLowerCase(java.util.Locale.ROOT);
            // Optional settings: a fixed local user, the sign-out link, an other writer's prefixes,
            // reasons and timestamp-tolerance.
            if (List.of("localUser", "logoutUrl", "sourceHeaderPrefix", "errorHeaderPrefix", "reasons", "valueFormat",
                    "timestampTolerance").contains(field.getName())) return Stream.empty();
            if (field.getType().isRecord()) return fields(field.getType(), key + ".");
            if (field.getName().equals("dlqs")) return fields(DlqProperties.Dlq.class, key + "[0].");
            return Stream.of(key);
        });
    }

    @ParameterizedTest
    @MethodSource("settings")
    void missingPropertyFailsStartup(String key) {
        var values = example();
        var keys = values.keySet().stream().map(Object::toString)
                .filter(k -> k.equals(key) || k.startsWith(key + "[")).toList();
        assertThat(keys).as(key).isNotEmpty();
        keys.forEach(values::remove);
        rejects(values, key.substring(key.lastIndexOf('.') + 1));
    }

    private void rejects(Properties values, String field) {
        runner(values).run(c -> {
            assertThat(c).hasFailed();
            assertThat(c.getStartupFailure()).rootCause().message()
                    .satisfies(message -> assertThat(message.replace("-", ""))
                            .containsIgnoringCase(field.replace("-", "")));
        });
    }

    @Test void logoutUrlAcceptsPathsAndHttpUrlsOnly() {
        for (String ok : List.of("/oauth2/sign_out", "/oauth2/sign_out?rd=https%3A%2F%2Flogin.example.com%2Flogout",
                "https://login.example.com/logout", "http://localhost:4180/oauth2/sign_out"))
            assertThat(new DlqProperties.Identity(List.of("X"), null, ok).isLogoutUrlSafe()).as(ok).isTrue();
        for (String bad : List.of("", " /x", "javascript:alert(1)", "//evil.example/", "/\\evil.example",
                "data:text/html,x", "https:///nohost", "oauth2/sign_out", "/x\nSet-Cookie: a=b"))
            assertThat(new DlqProperties.Identity(List.of("X"), null, bad).isLogoutUrlSafe()).as(bad).isFalse();
        var values = example();
        values.setProperty("graxa-dlq.identity.logout-url", "javascript:alert(1)");
        rejects(values, "logout-url");
        values.setProperty("graxa-dlq.identity.logout-url", "/oauth2/sign_out");
        runner(values).run(c -> assertThat(c.getBean(DlqProperties.class).identity().logoutUrl()).isEqualTo("/oauth2/sign_out"));
    }

    @Test void prefixesDescribeOneOtherWriterNeverABuiltInOne() {
        var values = example();
        values.stringPropertyNames().stream().filter(k -> k.contains("header-prefix")).forEach(values::remove);
        runner(values).run(c -> assertThat(c).as("neither: only the built-in writers").hasNotFailed());
        values.setProperty("graxa-dlq.dlqs[0].source-header-prefix", "app.errors.");
        runner(values).run(c -> assertThat(c).as("source only").hasNotFailed());
        values.setProperty("graxa-dlq.dlqs[0].error-header-prefix", "app.errors.");
        runner(values).run(c -> assertThat(c).as("both, the same").hasNotFailed());
        values.remove("graxa-dlq.dlqs[0].source-header-prefix");
        rejects(values, "error-header-prefix needs");
        for (String bad : List.of("__graxa.errors.", "__dlq.errors.x", "__connect.", "__streams.errors.", "__")) {
            values.remove("graxa-dlq.dlqs[0].error-header-prefix");
            values.setProperty("graxa-dlq.dlqs[0].source-header-prefix", bad);
            rejects(values, "must not overlap");
        }
        values.setProperty("graxa-dlq.dlqs[0].source-header-prefix", " ");
        rejects(values, "source-header-prefix");
    }

    @Test void autoRefreshOptionsAreCheckedAndMayBeEmpty() {
        var values = example();
        runner(values).run(c -> assertThat(c.getBean(DlqProperties.class).ui().autoRefreshOptions())
                .containsExactly(java.time.Duration.ofSeconds(5), java.time.Duration.ofSeconds(10),
                        java.time.Duration.ofSeconds(30), java.time.Duration.ofMinutes(1), java.time.Duration.ofMinutes(5)));
        values.stringPropertyNames().stream().filter(k -> k.startsWith("graxa-dlq.ui.auto-refresh-options"))
                .forEach(values::remove);
        values.setProperty("graxa-dlq.ui.auto-refresh-options", "");
        runner(values).run(c -> assertThat(c.getBean(DlqProperties.class).ui().autoRefreshOptions()).isEmpty());
        values.setProperty("graxa-dlq.ui.auto-refresh-options", "500ms");
        rejects(values, "auto-refresh-options");
        values.setProperty("graxa-dlq.ui.auto-refresh-options", "5s,5s");
        rejects(values, "auto-refresh-options");
    }

    @Test void rejectsEmptyDlqList() {
        var values = example();
        values.stringPropertyNames().stream().filter(k -> k.startsWith("graxa-dlq.dlqs["))
                .forEach(values::remove);
        rejects(values, "dlqs");
    }

    @Test void rejectsOverlapsAndDuplicates() {
        var values = example();
        String first = "graxa-dlq.dlqs[0].";
        String targets = first + "allowed-targets";
        String topic = values.getProperty(first + "topic");
        String audit = values.getProperty("graxa-dlq.audit.topic");
        for (String invalid : new String[]{topic, audit, "input,input"}) {
            values.setProperty(targets, invalid);
            rejects(values, "allowed-targets");
        }
        values.setProperty(targets, "");
        values.setProperty(first + "topic", audit);
        rejects(values, "audit.topic");
        values.setProperty(first + "topic", topic);
        for (String key : values.stringPropertyNames()) {
            if (key.startsWith(first)) values.put(key.replace("[0].", "[1]."), values.get(key));
        }
        rejects(values, "dlqs.topic");
        values.setProperty("graxa-dlq.dlqs[1].topic", "other");
        values.setProperty(targets, "other");
        rejects(values, "allowed-targets");
    }

    @Test void timestampToleranceIsOptionalZeroIsABoundAndNegativeIsRejected() {
        runner(example()).run(c -> assertThat(c.getBean(DlqProperties.class).dlqs())
                .allSatisfy(d -> assertThat(d.timestampTolerance()).isNull()));
        for (var value : List.of("0", "5m")) {
            var values = example();
            values.setProperty("graxa-dlq.dlqs[0].timestamp-tolerance", value);
            runner(values).run(c -> assertThat(c.getBean(DlqProperties.class).dlqs().getFirst().timestampTolerance())
                    .isEqualTo(value.equals("0") ? java.time.Duration.ZERO : java.time.Duration.ofMinutes(5)));
        }
        var negative = example();
        negative.setProperty("graxa-dlq.dlqs[0].timestamp-tolerance", "-1s");
        rejects(negative, "timestamp-tolerance");
        var invalid = example();
        invalid.setProperty("graxa-dlq.dlqs[0].timestamp-tolerance", "soon");
        rejects(invalid, "'soon' is not a valid duration");
    }

    @Test void rejectsNonPositiveLimits() {
        for (var setting : java.util.List.of("audit.retention", "audit.eviction-interval", "access.refresh-interval",
                "ui.default-range", "ui.message-display-limit", "ui.pretty-print-limit")) {
            var values = example();
            values.setProperty("graxa-dlq." + setting, setting.endsWith("limit") ? "0B" : "0s");
            rejects(values, setting);
        }
    }
}
