package io.graxa.dlq;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.ConsoleAppender;
import org.slf4j.LoggerFactory;

import java.io.PrintStream;
import java.util.*;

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

    /** A wrong argument or configuration: exit 2 with the reason. */
    static final class UsageException extends RuntimeException {
        UsageException(String message) { super(message); }
        UsageException(String message, Throwable cause) { super(message, cause); }
    }

    static final List<Command> COMMANDS = List.of();

    /** Every command's options: listed in its usage and parsed from this text, like its own. */
    static final String COMMON = """
              --config <file>            the DLQ Manager's application.yaml (DLQs, audit topic,
                                         transactional ID), over the defaults
              --command-config <file>    Kafka client properties; without it, GRAXA_KAFKA_* variables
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
        if (args.length == 0 || args[0].equals("--help") || args[0].equals("-h")) {
            (args.length == 0 ? err : out).print(usage());
            return args.length == 0 ? USAGE : OK;
        }
        var command = COMMANDS.stream().filter(c -> c.name().equals(args[0])).findFirst().orElse(null);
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
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            err.println(command.name() + " failed: " + failure);
            return UNREACHABLE;
        }
    }

    static String usage() {
        var text = new StringBuilder("""
                Usage: graxa-dlq.sh <command> [options]

                Commands:
                """);
        COMMANDS.forEach(c -> text.append(String.format("  %-10s %s%n", c.name(), c.summary())));
        return text.append("""

                Run graxa-dlq.sh <command> --help for its options.
                """).toString();
    }

    static String usage(Command command) {
        return "Usage: graxa-dlq.sh " + command.name() + " [options]\n\n" + command.summary() + "\n\n"
                + command.options() + COMMON + """

                Exit codes: 0 done; 1 a record failed or its outcome is unknown; 2 usage, configuration
                or permission error; 3 Kafka unreachable or another failure.
                """;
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
