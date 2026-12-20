package io.graxa.dlq;

import io.graxa.dlq.AuditRecord.Action;
import io.graxa.dlq.RedriveService.Kind;
import io.graxa.dlq.RedriveService.Outcome;
import io.graxa.dlq.RedriveService.Result;

import java.io.PrintStream;
import java.util.*;

import static io.graxa.dlq.DlqMessage.Location;

/**
 * {@code graxa-dlq.sh redrive}, {@code archive} and {@code unarchive}: the web UI's actions on the DLQ records named by
 * {@code --offsets}, through {@link RedriveService}. A dry run unless {@code --execute}.
 */
final class ActionCommand {
    private static final String ACT = """
              --offsets <p:o,...>        the DLQ records, as partition:offset (see messages)
              --execute                  act; without it, a dry run that writes nothing
              --user <name>              who acts, in the audit and History (default: cli:<OS user>)
            """;

    static final Cli.Command REDRIVE = new Cli.Command("redrive",
            "Re-drive DLQ records to their source topics, as the web UI does. A dry run unless --execute.", ACT + """
              --again                    also records re-driven before (never archived ones)
            """, CliSession.runner(ActionCommand::redrive));

    static final Cli.Command ARCHIVE = new Cli.Command("archive",
            "Archive DLQ records, as the web UI does. A dry run unless --execute.", ACT + """
              --note <text>              why (up to ui.archive-note-limit characters)
            """, CliSession.runner(ActionCommand::archive));

    static final Cli.Command UNARCHIVE = new Cli.Command("unarchive",
            "Unarchive DLQ records (re-drive details are kept), as the web UI does. A dry run unless --execute.", ACT,
            CliSession.runner(ActionCommand::unarchive));

    private ActionCommand() {}

    static int redrive(CliSession session, Cli.Options options, PrintStream out, PrintStream err) {
        return run(session, options, Action.REDRIVE, out, err);
    }

    static int archive(CliSession session, Cli.Options options, PrintStream out, PrintStream err) {
        return run(session, options, Action.ARCHIVE, out, err);
    }

    static int unarchive(CliSession session, Cli.Options options, PrintStream out, PrintStream err) {
        return run(session, options, Action.UNARCHIVE, out, err);
    }

    private static int run(CliSession session, Cli.Options options, Action action, PrintStream out, PrintStream err) {
        var offsets = offsets(options.value("offsets"));
        boolean execute = options.flag("execute"), again = options.flag("again");
        String note = options.value("note");
        if (execute && options.value("config") == null)
            throw new Cli.UsageException("--execute needs --config: the web app's application.yaml, so every writer"
                    + " to the audit uses its transactional ID");
        String user = options.value("user");
        if (user == null && execute) {   // a dry run records no one
            String os = System.getProperty("user.name");   // "?" in a container whose user has no name
            if (os == null || os.isBlank() || os.equals("?"))
                throw new Cli.UsageException("--execute needs --user here: the OS user has no name");
            user = "cli:" + os;
        }
        if (user != null && user.isBlank()) throw new Cli.UsageException("--user: a name");
        var service = session.redrive();
        String topic = session.dlq.topic();

        // Batches of ui.page-size, as the UI selects them; the first batch that fails ends the run.
        var results = new LinkedHashMap<Location, Result>();
        int size = session.config.ui().pageSize();
        for (int from = 0; from < offsets.size(); from += size) {
            var batch = offsets.subList(from, Math.min(offsets.size(), from + size));
            try {
                results.putAll(!execute ? service.preview(action, topic, batch, again, note)
                        : action == Action.REDRIVE ? service.redrive(topic, batch, again, user)
                        : service.archive(topic, batch, action == Action.ARCHIVE, user, note));
            } catch (IllegalArgumentException wrong) {   // the note limit, as the UI checks it
                throw new Cli.UsageException(wrong.getMessage(), wrong);
            }
            if (batch.stream().map(results::get).anyMatch(ActionCommand::failed)) break;
        }

        var done = execute ? done(action) : "would " + action.toString().toLowerCase(Locale.ROOT);
        var rows = new ArrayList<List<String>>();
        var counts = new LinkedHashMap<String, Integer>();
        int code = Cli.OK;
        for (var location : offsets) {
            var result = results.get(location);
            String outcome = result == null ? "not attempted" : switch (result.outcome()) {
                case OK -> done;
                case SKIPPED -> "skipped";
                case FAILED -> "failed";
                case UNKNOWN -> "unknown";
            };
            counts.merge(outcome, 1, Integer::sum);
            if (result != null) code = Math.max(code, exitCode(result));
            String reason = result == null ? "-" : Objects.requireNonNullElse(result.reason(), "-");
            if (options.flag("json")) {
                var json = new LinkedHashMap<String, Object>();
                json.put("action", action.name());
                json.put("dryRun", !execute);
                json.put("partition", location.partition());
                json.put("offset", location.offset());
                json.put("outcome", result == null ? "NOT_ATTEMPTED" : result.outcome().name());
                json.put("kind", result == null || result.kind() == null ? null : result.kind().name());
                json.put("reason", result == null ? null : result.reason());
                out.println(AuditRecord.JSON.writeValueAsString(json));
            } else rows.add(List.of(location.partition() + ":" + location.offset(), outcome, reason));
        }
        if (!options.flag("json")) Cli.table(out, List.of("PARTITION:OFFSET", "OUTCOME", "REASON"), rows);
        var summary = new StringJoiner(", ");
        counts.forEach((outcome, n) -> summary.add(n + " " + outcome));
        err.println((execute ? "" : "Dry run: ") + summary + (execute ? "." : ". Add --execute to act."));
        return code;
    }

    /** 2 for a missing permission or an invalid setting, 3 for an unreachable Kafka, 1 for any other failure. */
    static int exitCode(Result result) {
        if (result.kind() == Kind.PERMISSION || result.kind() == Kind.CONFIGURATION) return Cli.USAGE;
        if (result.kind() == Kind.UNREACHABLE) return Cli.UNREACHABLE;
        return failed(result) ? Cli.FAILED : Cli.OK;
    }

    /** Failed, or perhaps not done: it ends the run. */
    private static boolean failed(Result result) {
        return result.outcome() == Outcome.FAILED || result.outcome() == Outcome.UNKNOWN;
    }

    /** {@code 0:12,1:7}: distinct DLQ locations, in the order given. */
    static List<Location> offsets(String value) {
        if (value == null) throw new Cli.UsageException("--offsets is required, for example --offsets 0:12,1:7");
        var locations = new LinkedHashSet<Location>();
        for (var item : value.split(",", -1)) {
            var parts = item.strip().split(":", -1);
            Location location;
            try {
                if (parts.length != 2) throw new IllegalArgumentException(item);
                location = new Location(Integer.parseInt(parts[0]), Long.parseLong(parts[1]));
            } catch (IllegalArgumentException invalid) {   // NumberFormatException included
                throw new Cli.UsageException("--offsets: partition:offset pairs, for example 0:12,1:7 (not \"" + item + "\")");
            }
            if (!locations.add(location)) throw new Cli.UsageException("--offsets: " + item.strip() + " given twice");
        }
        return List.copyOf(locations);
    }

    private static String done(Action action) {
        return switch (action) {
            case REDRIVE -> "re-driven";
            case ARCHIVE -> "archived";
            case UNARCHIVE -> "unarchived";
        };
    }
}
