package io.graxa.dlq;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.ConsoleAppender;
import org.slf4j.LoggerFactory;

import org.apache.kafka.common.errors.AuthorizationException;

import java.io.IOException;
import java.io.PrintStream;
import java.time.*;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.regex.Pattern;

/**
 * The Gx DLQ Manager from a shell, like Kafka's command-line tools:
 * {@code graxa-dlq.sh <command> [options]}. It parses the arguments and prints; everything else is
 * the DLQ Manager's own services, built by {@link CliSession}. Data goes to stdout, everything
 * else to stderr.
 */
public final class Cli {
    static final int OK = 0, FAILED = 1, USAGE = 2, UNREACHABLE = 3;

    /** A command: what it does, its own options, and how it runs. */
    record Command(String name, String summary, String options, Runner runner) {}

    interface Runner {
        int run(Options options, Map<String, String> env, PrintStream out, PrintStream err) throws Exception;
    }

    /** A required permission is missing: exit 2 with the ACL to ask for. */
    static final class Denied extends RuntimeException {
        Denied(String message) { super(message); }
    }

    /** A wrong argument or configuration: exit 2 with the reason. */
    static final class UsageException extends RuntimeException {
        UsageException(String message) { super(message); }
        UsageException(String message, Throwable cause) { super(message, cause); }
    }

    static final List<Command> COMMANDS = List.of(MessagesCommand.COMMAND, HistoryCommand.COMMAND,
            ActionCommand.REDRIVE, ActionCommand.ARCHIVE, ActionCommand.UNARCHIVE);

    /** The time window options of a listing: see {@link Window}. */
    static final String WINDOW = """
              --last <n>m|h|d            the window up to now (default: ui.default-range)
              --from <time>              ISO-8601 instant, or a local date-time in ui.display-zone
              --to <time>                the window's end (default: now)
            """;

    /** Every command's options: listed in its usage and parsed from this text, like its own. */
    static final String COMMON = """
              --config <file>            the web app's application.yaml (DLQs, audit topic,
                                         transactional ID), over the defaults; needed by --execute
              --command-config <file>    Kafka client properties: bootstrap.servers and credentials,
                                         as for Kafka's tools; without it, GRAXA_KAFKA_* variables
              --bootstrap-server <list>  overrides bootstrap.servers
              --dlq <topic>              the DLQ, when more than one is configured
              --json                     JSON Lines on stdout
              --help
            """;

    private Cli() {}

    public static void main(String[] args) {
        quietLogging();
        System.exit(run(args, System.getenv(), System.out, System.err));
    }

    static int run(String[] args, Map<String, String> env, PrintStream out, PrintStream err) {
        return run(args, COMMANDS, env, out, err);
    }

    static int run(String[] args, List<Command> commands, Map<String, String> env, PrintStream out, PrintStream err) {
        if (args.length == 0 || args[0].equals("--help") || args[0].equals("-h")) {
            (args.length == 0 ? err : out).print(usage());
            return args.length == 0 ? USAGE : OK;
        }
        var command = commands.stream().filter(c -> c.name().equals(args[0])).findFirst().orElse(null);
        if (command == null) {
            err.println("Unknown command: " + args[0] + ". Run graxa-dlq.sh --help");
            return USAGE;
        }
        try {
            var options = Options.parse(Arrays.copyOfRange(args, 1, args.length), command.options());
            if (options.flag("help")) {
                out.print(usage(command));
                return OK;
            }
            return command.runner().run(options, env, out, err);
        } catch (UsageException wrong) {
            err.println(wrong.getMessage());
            err.println("Run graxa-dlq.sh " + command.name() + " --help");
            return USAGE;
        } catch (Denied denied) {
            err.println(denied.getMessage());
            return USAGE;
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            for (Throwable cause = failure; cause != null; cause = cause.getCause())
                if (cause instanceof AuthorizationException denied) {   // Kafka refused a read: a missing ACL
                    err.println("No access: " + denied.getMessage() + " (ask an admin for the ACL for " + CliSession.CALLER + ")");
                    return USAGE;
                }
            err.println(command.name() + " failed: " + failure);
            return UNREACHABLE;
        }
    }

    /** Where the settings come from, and the launcher's own: in every usage. */
    private static final String SETTINGS = """

            Configuration (later ones win):
              DLQ Manager  the defaults (graxa-dlq/config/application.yaml; /app/config/ in the image),
                           then --config, then GRAXA_DLQ_* variables (GRAXA_DLQ_TRANSACTIONAL_ID ...)
              Kafka        GRAXA_KAFKA_CONFIG_FILE (a properties file), then GRAXA_KAFKA_<NAME> variables
                           (in NAME, _ is ., __ is _ and ___ is -: GRAXA_KAFKA_SASL_MECHANISM is
                           sasl.mechanism); --command-config replaces both; --bootstrap-server wins over all
              Secrets      never on the command line. Kafka config providers keep them out of the files
                           and variables: config.providers=file and
                           config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider,
                           then a value such as ${file:/secrets/kafka.properties:password}

            Launcher graxa-dlq.sh: needs JDK 21 outside the image. In the repository it first builds
            graxa-dlq.jar (quick when up to date); GRAXA_SKIP_BUILD set to any nonempty value (even 0)
            skips that. JAVA_OPTS: extra JVM options.
            """;

    private static final String EXIT_CODES = """

            Exit codes: 0 done; 1 a record failed or its outcome is unknown; 2 usage, configuration
            or permission error (a record skipped for a permission too); 3 Kafka unreachable or
            another failure.
            """;

    /** Everything: the commands, the options of every command, then each command's own. */
    static String usage() {
        var text = new StringBuilder("Gx DLQ Manager " + version() + ", command line\n\n").append("""
                Usage: graxa-dlq.sh <command> [options]
                       graxa-dlq.sh --help | -h

                Commands:
                """);
        COMMANDS.forEach(c -> text.append(String.format("  %-10s %s%n", c.name(), c.summary())));
        text.append("\nOptions of every command:\n").append(COMMON);
        COMMANDS.forEach(c -> text.append("\nOptions of ").append(c.name()).append(":\n").append(c.options()));
        return text.append(SETTINGS).append(EXIT_CODES).toString();
    }

    /** The jar's version (META-INF/build-info.properties, as the web UI shows it), else "dev". */
    static String version() {
        try (var in = Cli.class.getResourceAsStream("/META-INF/build-info.properties")) {
            if (in == null) return "dev";
            var build = new Properties();
            build.load(in);
            String version = build.getProperty("build.version");
            return version == null ? "dev" : "v" + version;
        } catch (IOException unreadable) {
            return "dev";
        }
    }

    static String usage(Command command) {
        return "Usage: graxa-dlq.sh " + command.name() + " [options]\n\n" + command.summary() + "\n\n"
                + command.options() + COMMON + SETTINGS + EXIT_CODES;
    }

    /** The time window of a listing: {@code --last}, or {@code --from} / {@code --to}, else {@code ui.default-range} up to now. */
    /** untilNow: the window ends at the current time (--last, or no --to). */
    record Window(Instant from, Instant to, boolean untilNow) {
        private static final Pattern LAST = Pattern.compile("(\\d+)([mhd])");

        /** Both ends as Kafka timestamps (epoch milliseconds), or a usage error. */
        Window {
            try {
                from.toEpochMilli();
                to.toEpochMilli();
            } catch (ArithmeticException tooFar) {
                throw new UsageException("The time window is out of range");
            }
        }

        static Window of(Options options, DlqProperties config, Clock clock) {
            String last = options.value("last"), from = options.value("from"), to = options.value("to");
            var zone = config.ui().displayZone();
            var now = clock.instant();
            if (last != null) {
                if (from != null || to != null) throw new UsageException("--last cannot be combined with --from or --to");
                var m = LAST.matcher(last);
                if (!m.matches()) throw new UsageException("--last: a number and m, h or d, for example 15m");
                try {
                    long n = Long.parseLong(m.group(1));
                    var length = switch (m.group(2)) {
                        case "m" -> Duration.ofMinutes(n);
                        case "h" -> Duration.ofHours(n);
                        default -> Duration.ofDays(n);
                    };
                    return new Window(now.minus(length), now, true);
                } catch (NumberFormatException | ArithmeticException | DateTimeException tooLong) {
                    throw new UsageException("--last: too long");
                }
            }
            var end = to == null ? now : instant("--to", to, zone);
            Instant start;
            try {
                start = from == null ? end.minus(config.ui().defaultRange()) : instant("--from", from, zone);
            } catch (DateTimeException | ArithmeticException tooEarly) {   // --to near Instant.MIN: no room for the default range
                throw new UsageException("The time window is out of range");
            }
            if (start.isAfter(end)) throw new UsageException("--from is after --to");
            return new Window(start, end, to == null);
        }

        /** An ISO-8601 instant (2026-12-20T10:00:00Z), else a local date-time in {@code zone} (2026-12-20T10:00). */
        private static Instant instant(String option, String value, ZoneId zone) {
            try {
                return Instant.parse(value);
            } catch (DateTimeParseException notAnInstant) {
                try {
                    return LocalDateTime.parse(value.replace(' ', 'T')).atZone(zone).toInstant();
                } catch (DateTimeParseException invalid) {
                    throw new UsageException(option + ": an ISO-8601 time, for example 2026-12-20T10:00:00Z or 2026-12-20T10:00");
                }
            }
        }
    }

    /** {@code --name}, a positive number, else {@code otherwise}. */
    static int positive(Options options, String name, int otherwise) {
        String value = options.value(name);
        if (value == null) return otherwise;
        try {
            int n = Integer.parseInt(value);
            if (n > 0) return n;
        } catch (NumberFormatException notANumber) {
            // reported below
        }
        throw new UsageException("--" + name + ": a positive number");
    }

    /** One of {@code type}'s constants, named in lower case without underscores. */
    static <E extends Enum<E>> E choice(Options options, String name, Class<E> type, E otherwise) {
        String value = options.value(name);
        if (value == null) return otherwise;
        for (var constant : type.getEnumConstants())
            if (constant.name().replace("_", "").equalsIgnoreCase(value)) return constant;
        throw new UsageException("--" + name + ": one of " + String.join(", ", Arrays.stream(type.getEnumConstants())
                .map(c -> c.name().replace("_", "").toLowerCase(Locale.ROOT)).toList()));
    }

    /** Columns padded to their widest cell, two spaces apart; one line per row, control characters escaped. */
    static void table(PrintStream out, List<String> header, List<List<String>> rows) {
        var all = new ArrayList<List<String>>();
        all.add(header);
        rows.forEach(row -> all.add(row.stream().map(Cli::escape).toList()));
        var widths = new int[header.size()];
        for (var row : all)
            for (int i = 0; i < row.size(); i++) widths[i] = Math.max(widths[i], row.get(i).length());
        for (var row : all) {
            var line = new StringBuilder();
            for (int i = 0; i < row.size(); i++)
                line.append(i == row.size() - 1 ? row.get(i) : String.format("%-" + widths[i] + "s  ", row.get(i)));
            out.println(line.toString().stripTrailing());
        }
    }

    /** {@code \n}, {@code \t} and other control characters as escapes, so a cell stays on its line. */
    static String escape(String cell) {
        var text = new StringBuilder();
        cell.chars().forEach(c -> text.append(c == '\n' ? "\\n" : c == '\t' ? "\\t" : c == '\r' ? "\\r"
                : Character.isISOControl(c) ? String.format("\\u%04x", c) : Character.toString(c)));
        return text.toString();
    }

    /** Parsed {@code --name value} options and {@code --flag}s; an unknown or repeated one is a usage error. */
    record Options(Map<String, String> values, Set<String> flags) {
        /** {@code help}: the command's own options as its usage lists them, "  --name <value>" or "  --name". */
        static Options parse(String[] args, String help) {
            var valued = new HashSet<String>();
            var flagged = new HashSet<String>();
            for (var line : (COMMON + help).lines().toList()) {
                var words = line.strip().split("\\s+");
                if (!words[0].startsWith("--")) continue;
                (words.length > 1 && words[1].startsWith("<") ? valued : flagged).add(words[0].substring(2));
            }
            var values = new HashMap<String, String>();
            var flags = new HashSet<String>();
            for (int i = 0; i < args.length; i++) {
                if (!args[i].startsWith("--")) throw new UsageException("Unexpected argument: " + args[i]);
                String name = args[i].substring(2);
                boolean repeated;
                if (valued.contains(name)) {
                    if (i + 1 == args.length || args[i + 1].startsWith("--"))
                        throw new UsageException("--" + name + " needs a value");
                    repeated = values.put(name, args[++i]) != null;
                } else if (flagged.contains(name)) repeated = !flags.add(name);
                else throw new UsageException("Unknown option: --" + name);
                if (repeated) throw new UsageException("--" + name + " given twice");
            }
            return new Options(values, flags);
        }

        String value(String name) { return values.get(name); }
        boolean flag(String name) { return flags.contains(name); }
    }

    /** Warnings and errors only, on stderr: stdout carries nothing but the command's output. */
    private static void quietLogging() {
        var context = (LoggerContext) LoggerFactory.getILoggerFactory();
        context.reset();
        var encoder = new PatternLayoutEncoder();
        encoder.setContext(context);
        encoder.setPattern("%level %logger{0}: %msg%n");
        encoder.start();
        var console = new ConsoleAppender<ILoggingEvent>();
        console.setContext(context);
        console.setTarget("System.err");
        console.setEncoder(encoder);
        console.start();
        var root = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        root.setLevel(Level.WARN);
        root.addAppender(console);
        context.getLogger("org.apache.kafka").setLevel(Level.ERROR);   // reconnect warnings say nothing new
    }
}
