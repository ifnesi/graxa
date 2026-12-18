package io.graxa.dlq;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.PropertiesPropertySource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.Resource;

import java.util.Arrays;
import java.util.List;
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
            assertThat(config.kafka().label()).isEqualTo("graxa-dlq");
            assertThat(config.identity().localUser()).isNull();
            // Safe by default: nothing can be re-driven until an operator lists the targets.
            assertThat(config.dlqs()).allSatisfy(d -> assertThat(d.allowedTargets()).isEmpty());
        });
    }

    @Test void kafkaSectionIsOptional() {
        var values = example();
        values.stringPropertyNames().stream()
                .filter(k -> k.startsWith("graxa-dlq.kafka."))
                .forEach(values::remove);
        runner(values).run(c -> {
            assertThat(c).hasNotFailed();
            var config = c.getBean(DlqProperties.class);
            assertThat(config.kafka().label()).isEqualTo("the app's Kafka principal");
        });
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
            // Optional settings: a fixed local user and the ACL hint label.
            if (List.of("localUser", "kafka").contains(field.getName())) return Stream.empty();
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

    @Test void rejectsNonPositiveLimits() {
        for (var setting : java.util.List.of("audit.retention", "audit.eviction-interval", "access.refresh-interval",
                "ui.default-range", "ui.message-display-limit", "ui.pretty-print-limit")) {
            var values = example();
            values.setProperty("graxa-dlq." + setting, setting.endsWith("limit") ? "0B" : "0s");
            rejects(values, setting);
        }
        assertThat(new DlqProperties.Kafka(" ").label()).isEqualTo("the app's Kafka principal");
    }
}
