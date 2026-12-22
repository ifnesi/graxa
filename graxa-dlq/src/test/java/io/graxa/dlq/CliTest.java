package io.graxa.dlq;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.management.ObjectName;
import java.io.ByteArrayOutputStream;
import java.lang.management.ManagementFactory;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;

class CliTest {
    private static final Path DEFAULTS = Path.of("config/application.yaml");
    @TempDir Path dir;
    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();

    private int run(String... args) {
        return Cli.run(args, Map.of(), new PrintStream(out, true, UTF_8), new PrintStream(err, true, UTF_8));
    }

    private Path file(String name, String text) throws Exception {
        return Files.writeString(dir.resolve(name), text);
    }

    @Test void helpGoesToStdoutAndMistakesExitTwoOnStderr() {
        assertThat(run("-h")).isEqualTo(Cli.OK);
        out.reset();
        assertThat(run("--help")).isEqualTo(Cli.OK);
        assertThat(out.toString(UTF_8)).startsWith("Gx DLQ Manager " + Cli.version() + ", command line\n\nUsage: graxa-dlq.sh <command>");
        assertThat(Cli.version()).matches("v\\d+\\.\\d+\\.\\d+.*");
        // The top-level help lists every command and every option, its own and the common ones.
        assertThat(out.toString(UTF_8)).contains("Options of every command:", "--command-config <file>", "--bootstrap-server <list>",
                "Options of unarchive:", "Configuration (later ones win):", "GRAXA_DLQ_*", "GRAXA_KAFKA_<NAME>",
                "___ is -", "config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider",
                "GRAXA_SKIP_BUILD set to any nonempty value (even 0)", "JAVA_OPTS", "graxa-dlq.sh --help | -h", "Exit codes:");
        for (var command : Cli.COMMANDS)
            command.options().lines().forEach(line -> assertThat(out.toString(UTF_8)).contains(line));
        out.reset();
        assertThat(run("redrive", "--help")).isEqualTo(Cli.OK);   // a command's help: its options, the common ones, the settings
        assertThat(out.toString(UTF_8)).contains("--again", "--command-config <file>", "Configuration (later ones win):", "Exit codes:");
        assertThat(run()).isEqualTo(Cli.USAGE);
        assertThat(run("nope")).isEqualTo(Cli.USAGE);
        assertThat(err.toString(UTF_8)).contains("Unknown command: nope");
    }

    @Test void anInvalidWriterIsAUsageError() {
        assertThat(run("messages", "--writer", "nope", "--bootstrap-server", "localhost:1")).isEqualTo(Cli.USAGE);
        assertThat(err.toString(UTF_8)).contains("--writer: one of queues, connect, streams, other, ambiguous, unknown");
    }

    @Test void optionsComeFromTheCommandsUsage() {
        String own = "  --last <n>m|h|d   the window\n  --execute         act\n";
        var options = Cli.Options.parse(new String[]{"--last", "1h", "--execute", "--json", "--dlq", "d"}, own);
        assertThat(options.value("last")).isEqualTo("1h");
        assertThat(options.value("dlq")).isEqualTo("d");
        assertThat(options.flag("execute")).isTrue();
        assertThat(options.flag("json")).isTrue();
        for (var wrong : List.of(new String[]{"--nope"}, new String[]{"--last"}, new String[]{"stray"},
                new String[]{"--config", "--execute"},
                new String[]{"--json", "--json"}, new String[]{"--last", "1h", "--last", "2h"}))
            assertThatThrownBy(() -> Cli.Options.parse(wrong, own)).isInstanceOf(Cli.UsageException.class);
    }

    @Test void kafkaFlagsWinOverTheFileWhichReplacesTheVariables() throws Exception {
        var env = Map.of("GRAXA_KAFKA_BOOTSTRAP_SERVERS", "env:9092", "GRAXA_KAFKA_SECURITY_PROTOCOL", "SASL_SSL");
        assertThat(CliSession.kafka(env, null, null)).containsEntry("bootstrap.servers", "env:9092")
                .containsEntry("security.protocol", "SASL_SSL");
        var file = file("client.properties", "bootstrap.servers=file:9092\nclient.id=cli\n");
        assertThat(CliSession.kafka(env, file, null)).containsEntry("bootstrap.servers", "file:9092")
                .containsEntry("client.id", "cli").doesNotContainKey("security.protocol");
        assertThat(CliSession.kafka(env, file, "flag:9092")).containsEntry("bootstrap.servers", "flag:9092");
        assertThatThrownBy(() -> CliSession.kafka(Map.of(), null, null)).isInstanceOf(Cli.UsageException.class)
                .hasMessageContaining("--bootstrap-server");
        assertThatThrownBy(() -> CliSession.kafka(Map.of(), dir.resolve("missing"), null))
                .isInstanceOf(Cli.UsageException.class).hasMessageContaining("Cannot read");
        assertThatThrownBy(() -> CliSession.kafka(Map.of("GRAXA_KAFKA_CONFIG_FILE", dir.resolve("gone").toString()), null, null))
                .isInstanceOf(Cli.UsageException.class).hasMessageStartingWith("Invalid Kafka client configuration");
    }

    @Test void theRemovedKafkaPrincipalIsAUsageErrorAndKafkaVariablesAreNot() throws Exception {
        var leftover = file("old.yaml", "graxa-dlq:\n  kafka:\n    principal: graxa-dlq\n");
        assertThatThrownBy(() -> CliSession.config(Map.of(), DEFAULTS, leftover)).isInstanceOf(Cli.UsageException.class)
                .hasMessageContaining("graxa-dlq.kafka.principal was removed in v0.3.0");
        assertThatThrownBy(() -> CliSession.config(Map.of("GRAXA_DLQ_KAFKA_PRINCIPAL", "x"), DEFAULTS, null))
                .isInstanceOf(Cli.UsageException.class).hasMessageContaining("removed in v0.3.0");
        assertThat(CliSession.config(Map.of("GRAXA_KAFKA_SASL_MECHANISM", "PLAIN", "GRAXA_KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
                DEFAULTS, null).dlqs()).isNotEmpty();
        assertThat(run("messages", "--config", leftover.toString(), "--bootstrap-server", "localhost:1")).isEqualTo(Cli.USAGE);
        assertThat(err.toString(UTF_8)).contains("graxa-dlq.kafka.principal was removed in v0.3.0");
    }

    @Test void aNegativeTimestampToleranceIsAConfigurationError() throws Exception {
        var negative = file("negative.yaml", "graxa-dlq:\n  dlqs:\n    - topic: graxa.dlq\n      timestamp-tolerance: -5m\n");
        assertThatThrownBy(() -> CliSession.config(Map.of(), DEFAULTS, negative)).isInstanceOf(Cli.UsageException.class)
                .hasMessageContaining("timestamp-tolerance must not be negative");
    }

        @Test void theQueuesForKafkaConfigOverTheDefaultsReplacesTheirLists() {
        var config = CliSession.config(Map.of(), DEFAULTS, Path.of("../queues-for-kafka/application.yaml"));
        assertThat(config.transactionalId()).isEqualTo("graxa-dlq-qfk");
        assertThat(config.audit().topic()).isEqualTo("qfk.dlq-audit");
        assertThat(config.dlqs()).extracting(DlqProperties.Dlq::topic).containsExactly("dlq.qfk.orders");
        assertThat(config.ui().pageSize()).as("from the defaults").isEqualTo(100);
        assertThat(CliSession.dlq(config, null).topic()).isEqualTo("dlq.qfk.orders");
        assertThatThrownBy(() -> CliSession.dlq(config, "other")).isInstanceOf(Cli.UsageException.class)
                .hasMessageContaining("configured: dlq.qfk.orders");
        assertThat(CliSession.config(Map.of(), DEFAULTS, null).dlqs()).extracting(DlqProperties.Dlq::topic).containsExactly("graxa.dlq");
    }

    @Test void placeholdersResolveAndInvalidOrMalformedConfigIsAUsageError() throws Exception {
        var placeholder = file("p.yaml", "graxa-dlq:\n  transactional-id: ${graxa-dlq.audit.topic}-writer\n");
        assertThat(CliSession.config(Map.of(), DEFAULTS, placeholder).transactionalId()).isEqualTo("graxa.dlq-audit-writer");
        var fromEnv = file("e.yaml", "graxa-dlq:\n  transactional-id: ${DLQ_ID}\n");
        assertThat(CliSession.config(Map.of("DLQ_ID", "shared"), DEFAULTS, fromEnv).transactionalId()).isEqualTo("shared");
        assertThat(CliSession.config(Map.of("GRAXA_DLQ_TRANSACTIONAL_ID", "env-wins"), DEFAULTS, placeholder)
                .transactionalId()).as("environment over files, as in the app").isEqualTo("env-wins");
        var documents = file("docs.yaml", "graxa-dlq:\n  transactional-id: first\n---\ngraxa-dlq:\n  transactional-id: second\n");
        assertThat(CliSession.config(Map.of(), DEFAULTS, documents).transactionalId()).as("a later document wins").isEqualTo("second");
        var blank = file("blank.yaml", "graxa-dlq:\n  transactional-id: \" \"\n");
        assertThatThrownBy(() -> CliSession.config(Map.of(), DEFAULTS, blank)).isInstanceOf(Cli.UsageException.class)
                .hasMessageStartingWith("Invalid configuration");
        var malformed = file("bad.yaml", "graxa-dlq: [unclosed\n");
        assertThatThrownBy(() -> CliSession.config(Map.of(), DEFAULTS, malformed)).isInstanceOf(Cli.UsageException.class)
                .hasMessageStartingWith("Cannot read the configuration");
        assertThatThrownBy(() -> CliSession.config(Map.of(), DEFAULTS, dir.resolve("missing.yaml")))
                .isInstanceOf(Cli.UsageException.class).hasMessageContaining("Cannot read");
    }

    @Test void aSessionBuildsTheServicesWithoutConnectingAndClosesThem() {
        var options = Cli.Options.parse(new String[]{"--bootstrap-server", "localhost:1"}, "");
        try (var session = new CliSession(options, Map.of())) {
            assertThat(session.dlq.topic()).isEqualTo("graxa.dlq");
            assertThat(session.redrive()).as("created once, its producer only on a write").isSameAs(session.redrive());
        }
    }

    @Test void invalidKafkaPropertiesAreAUsageErrorAndCloseWhatWasOpened() throws Exception {
        var server = ManagementFactory.getPlatformMBeanServer();
        var clients = new ObjectName("kafka.*:type=app-info,*");   // one per open Kafka client
        int before = server.queryNames(clients, null).size();
        // Only the producer reads linger.ms: the audit reader, Admin and pool are open when it fails.
        var producerOnly = file("linger.properties", "bootstrap.servers=localhost:1\nlinger.ms=soon\n");
        var options = Cli.Options.parse(new String[]{"--command-config", producerOnly.toString()}, "");
        assertThatThrownBy(() -> new CliSession(options, Map.of())).isInstanceOf(Cli.UsageException.class)
                .hasMessageStartingWith("Invalid Kafka client configuration");
        assertThat(server.queryNames(clients, null)).as("everything opened was closed").hasSize(before);
        var consumerToo = file("protocol.properties", "bootstrap.servers=localhost:1\nsecurity.protocol=NOPE\n");
        assertThatThrownBy(() -> new CliSession(Cli.Options.parse(new String[]{"--command-config", consumerToo.toString()}, ""),
                Map.of())).isInstanceOf(Cli.UsageException.class);
        var malformed = file("escape.properties", "bootstrap.servers=\\uZZZZ\n");
        assertThatThrownBy(() -> CliSession.kafka(Map.of(), malformed, null)).isInstanceOf(Cli.UsageException.class);
    }
}
