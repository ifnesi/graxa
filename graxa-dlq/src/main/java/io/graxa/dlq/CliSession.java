package io.graxa.dlq;

import io.graxa.common.ClientConfig;
import jakarta.validation.Validation;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.KafkaException;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.bind.PropertySourcesPlaceholdersResolver;
import org.springframework.boot.context.properties.bind.validation.ValidationBindHandler;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.validation.beanvalidation.SpringValidatorAdapter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The DLQ Manager's services for one command, built with their own constructors from the same
 * configuration as the web app, and closed at the end. No Spring context, no background threads.
 */
final class CliSession implements AutoCloseable {
    /** The launcher names the defaults file: graxa-dlq/config/application.yaml, /app/config/ in the image. */
    static final String DEFAULTS = "graxa.dlq.defaults";
    static final String CALLER = "your Kafka principal";

    final DlqProperties config;
    final DlqProperties.Dlq dlq;
    final AuditService audit;
    final AccessService access;
    final DlqBrowser browser;
    final HistoryService history;
    final Clock clock;
    final Statuses statuses;
    private final Map<String, Object> client;
    private final Deque<AutoCloseable> opened = new ArrayDeque<>();   // closed in reverse
    private RedriveService redrive;

    /** A command's work on an open session. */
    interface Body {
        int run(CliSession session, Cli.Options options, PrintStream out, PrintStream err);
    }

    /** A command that opens a session for {@code body} and closes it after. */
    static Cli.Runner runner(Body body) {
        return (options, env, out, err) -> {
            try (var session = new CliSession(options, env)) {
                return body.run(session, options, out, err);
            }
        };
    }

    /** Opens the audit reader, an Admin client and the consumer pool; the producer waits for a write. */
    CliSession(Cli.Options options, Map<String, String> env) {
        config = config(env, Path.of(System.getProperty(DEFAULTS, "config/application.yaml")), path(options.value("config")));
        dlq = dlq(config, options.value("dlq"));
        client = kafka(env, path(options.value("command-config")), options.value("bootstrap-server"));
        clock = Clock.systemUTC();
        statuses = new Statuses(config, this::time);
        try {
            audit = new AuditService(config.audit(), clock, KafkaClients.consumer(client));
            opened.push(audit::stop);
            var admin = Admin.create(KafkaClients.settings(client));
            opened.push(admin);
            access = new AccessService(admin, config, clock, audit);
            var consumers = new ConsumerPool(config.ui().consumerPoolSize(), () -> KafkaClients.consumer(client));
            opened.push(consumers::close);
            browser = new DlqBrowser(config, consumers, audit, access);
            history = new HistoryService(audit, access, config);
            checkProducer(client, config);
        } catch (RuntimeException failure) {
            try {
                close();
            } catch (RuntimeException closing) {
                failure.addSuppressed(closing);
            }
            if (failure instanceof KafkaException) throw new Cli.UsageException("Invalid Kafka client configuration: "
                    + rootMessage(failure), failure);
            throw failure;
        }
    }

    /** Tests: services built by the caller, nothing to close. */
    CliSession(DlqProperties config, DlqProperties.Dlq dlq, AuditService audit, AccessService access, DlqBrowser browser,
               HistoryService history, RedriveService redrive, Clock clock) {
        this.config = config;
        this.dlq = dlq;
        this.audit = audit;
        this.access = access;
        this.browser = browser;
        this.history = history;
        this.redrive = redrive;
        this.clock = clock;
        statuses = new Statuses(config, this::time);
        client = null;
    }

    /** A time as the page shows it, in {@code ui.display-zone}. */
    String time(Instant value) {
        return Statuses.time(value, config.ui().displayZone());
    }

    /**
     * The audit, then the access check, as the web app has them. Without Read on the audit topic,
     * or on {@code topic}, the command stops (exit 2); an incomplete check is a warning.
     */
    AccessService.Snapshot load(String topic, PrintStream err) {
        audit.catchUp();
        var check = access.refresh();
        if (!check.ready() || check.failedAt() != null)
            err.println("Warning: " + check.incompleteReason(time(check.failedAt())));
        if (topic != null && check.ready() && !check.permission(topic).read())
            throw new Cli.Denied("No Read access to " + topic + ": ask an admin for a Read ACL for " + CALLER);
        return check;
    }

    /**
     * The producer is opened only by a write: check its settings now, so most mistakes are a usage
     * error up front. KafkaProducer checks a few more; those come back as Kind.CONFIGURATION.
     */
    private static void checkProducer(Map<String, Object> client, DlqProperties config) {
        var settings = KafkaClients.producerSettings(client, config);
        settings.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        settings.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        new ProducerConfig(settings);
    }

    /** Opens no producer until an action writes; a dry run never does. */
    RedriveService redrive() {
        if (redrive == null) {
            redrive = new RedriveService(config, audit, access, browser, clock,
                    () -> KafkaClients.producer(client, config));
            opened.push(redrive::close);
        }
        return redrive;
    }

    /** Closes everything opened, newest first, each one even when an earlier one fails. */
    @Override public void close() {
        RuntimeException failure = null;
        while (!opened.isEmpty()) {
            try {
                opened.pop().close();
            } catch (Exception closing) {
                if (closing instanceof InterruptedException) Thread.currentThread().interrupt();
                if (failure == null) failure = new IllegalStateException("Closing the Kafka clients failed", closing);
                else failure.addSuppressed(closing);
            }
        }
        if (failure != null) throw failure;
    }

    /** Kafka client properties: the flags, then {@code --command-config}, else the GRAXA_KAFKA_* variables. */
    static Map<String, Object> kafka(Map<String, String> env, Path commandConfig, String bootstrap) {
        Map<String, Object> client;
        try {
            client = new HashMap<>(commandConfig == null ? ClientConfig.kafka(env)
                    : ClientConfig.kafka(Map.of(ClientConfig.KAFKA_FILE, readable(commandConfig).toString())));
        } catch (IllegalStateException | IllegalArgumentException | KafkaException unreadable) {   // a file, a malformed one, a secret
            throw new Cli.UsageException("Invalid Kafka client configuration: " + rootMessage(unreadable), unreadable);
        }
        if (bootstrap != null) client.put("bootstrap.servers", bootstrap);
        var servers = client.get("bootstrap.servers");
        if (servers == null || servers.toString().isBlank())
            throw new Cli.UsageException("No Kafka cluster: give --bootstrap-server, bootstrap.servers in"
                    + " --command-config, or GRAXA_KAFKA_BOOTSTRAP_SERVERS");
        return client;
    }

    /**
     * The web app's configuration, in its order: environment variables (GRAXA_DLQ_TRANSACTIONAL_ID ...),
     * then {@code override}, then {@code defaults}; a list replaces a lower one, a later YAML document
     * an earlier one; placeholders resolved, validated like the app's. ACL hints name the caller, not
     * the app's principal.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static DlqProperties config(Map<String, String> env, Path defaults, Path override) {
        var sources = new MutablePropertySources();
        sources.addLast(new SystemEnvironmentPropertySource("environment", (Map) env));
        var loader = new YamlPropertySourceLoader();
        try {
            for (var file : override == null ? List.of(defaults) : List.of(override, defaults))
                loader.load(file.toString(), new FileSystemResource(readable(file))).reversed().forEach(sources::addLast);
        } catch (IOException | RuntimeException malformed) {
            if (malformed instanceof Cli.UsageException) throw (Cli.UsageException) malformed;
            throw new Cli.UsageException("Cannot read the configuration: " + malformed.getMessage(), malformed);
        }
        var binder = new Binder(ConfigurationPropertySources.from(sources), new PropertySourcesPlaceholdersResolver(sources));
        try (var factory = Validation.buildDefaultValidatorFactory()) {
            var bound = binder.bind("graxa-dlq", Bindable.of(DlqProperties.class),
                            new ValidationBindHandler(new SpringValidatorAdapter(factory.getValidator())))
                    .orElseThrow(() -> new Cli.UsageException("No graxa-dlq settings in " + defaults));
            return new DlqProperties(new DlqProperties.Kafka(CALLER), bound.audit(), bound.transactionalId(),
                    bound.identity(), bound.ui(), bound.branding(), bound.access(), bound.dlqs());
        } catch (RuntimeException invalid) {
            if (invalid instanceof Cli.UsageException) throw invalid;
            throw new Cli.UsageException("Invalid configuration: " + rootMessage(invalid), invalid);
        }
    }

    /** The DLQ named by {@code --dlq}, or the only one configured. */
    static DlqProperties.Dlq dlq(DlqProperties config, String topic) {
        if (topic == null) {
            if (config.dlqs().size() == 1) return config.dlqs().getFirst();
            throw new Cli.UsageException("Several DLQs are configured: give --dlq " + topics(config));
        }
        try {
            return config.dlq(topic);
        } catch (IllegalArgumentException unconfigured) {
            throw new Cli.UsageException(unconfigured.getMessage() + " (configured: " + topics(config) + ")");
        }
    }

    private static String topics(DlqProperties config) {
        return String.join(", ", config.dlqs().stream().map(DlqProperties.Dlq::topic).toList());
    }

    private static Path path(String value) { return value == null ? null : Path.of(value); }

    private static Path readable(Path file) {
        if (!Files.isReadable(file)) throw new Cli.UsageException("Cannot read " + file);
        return file;
    }

    private static String rootMessage(Throwable failure) {
        var cause = failure;
        while (cause.getCause() != null) cause = cause.getCause();
        return cause.getMessage();
    }
}
