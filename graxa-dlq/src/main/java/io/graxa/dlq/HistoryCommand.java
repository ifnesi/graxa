package io.graxa.dlq;

import java.io.PrintStream;
import java.util.List;
import java.util.Objects;

import static java.nio.charset.StandardCharsets.UTF_8;

/** {@code graxa-dlq.sh history}: the latest action per DLQ record, from the audit, newest first, like the History tab. */
final class HistoryCommand {
    static final Cli.Command COMMAND = new Cli.Command("history",
            "List the latest action on each DLQ record (re-drive, archive, unarchive), newest first.", Cli.WINDOW + """
              --user <text>              only actions by users containing this text
              --target-topic <text>      only records last re-driven to a topic containing this text
                                         (an archive or unarchive keeps the earlier re-drive's target)
              --action <action>          only redrive, archive or unarchive
              --max <n>                  actions to print (default: ui.page-size)
            """, CliSession.runner(HistoryCommand::run));

    private HistoryCommand() {}

    static int run(CliSession session, Cli.Options options, PrintStream out, PrintStream err) {
        var window = Cli.Window.of(options, session.config, session.clock);
        var action = Cli.choice(options, "action", AuditRecord.Action.class, null);
        int max = Cli.positive(options, "max", session.config.ui().pageSize());
        session.load(null, err);
        var matching = session.history.matching(session.dlq.topic(), window.from(), window.to(), options.value("user"),
                options.value("target-topic"), action);
        var rows = matching.subList(0, Math.min(max, matching.size()));
        if (matching.size() > rows.size())
            err.println("Showing " + rows.size() + " of " + matching.size() + ": raise --max or narrow the window to see more.");
        if (options.flag("json")) {
            rows.forEach(r -> out.println(new String(r.json(), UTF_8)));
            return Cli.OK;
        }
        Cli.table(out, List.of("TIME (" + session.config.ui().displayZone() + ")", "ACTION", "BY", "KEY", "REASON",
                "RE-DRIVES", "DLQ PARTITION:OFFSET", "TARGET · PARTITION · OFFSET"), rows.stream().map(r -> List.of(
                session.time(r.actionAt()), r.action().toString(), Objects.requireNonNullElse(r.actionBy(), "-"),
                Objects.requireNonNullElse(r.key(), "-"), Objects.requireNonNullElse(r.reason(), "-"),
                Integer.toString(r.redrives()), r.dlqPartition() + ":" + r.dlqOffset(),
                r.redriven() ? r.targetTopic() + " · " + r.targetPartition() + " · " + r.targetOffset() : "-")).toList());
        return Cli.OK;
    }
}
