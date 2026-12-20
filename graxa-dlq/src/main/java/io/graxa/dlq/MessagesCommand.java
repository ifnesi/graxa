package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.PrintStream;
import java.time.Instant;
import java.util.*;

/** {@code graxa-dlq.sh messages}: a DLQ's records with the web UI's status, as a table or JSON Lines. */
final class MessagesCommand {
    static final Cli.Command COMMAND = new Cli.Command("messages",
            "List a DLQ's records in time order with the web UI's status, reason, source and re-drives.", Cli.WINDOW + """
              --status <status>          all (default), pending, archived, redriven or blocked
              --reason <reason>          only this reason
              --source-topic <topic>     only records from this source topic
              --key <text>               only keys containing this text (not for a share group DLQ)
              --max <n>                  records to print (default: ui.page-size)
            """, CliSession.runner(MessagesCommand::run));

    private MessagesCommand() {}

    static int run(CliSession session, Cli.Options options, PrintStream out, PrintStream err) {
        var dlq = session.dlq;
        var window = Cli.Window.of(options, session.config, session.clock);
        String key = options.value("key");
        if (key != null && dlq.shareGroup())
            throw new Cli.UsageException("--key: a share group DLQ record has no key of its own");
        var status = Cli.choice(options, "status", DlqBrowser.StatusFilter.class, DlqBrowser.StatusFilter.ALL);
        int max = Cli.positive(options, "max", session.config.ui().pageSize());
        boolean json = options.flag("json");
        var check = session.load(dlq.topic(), err);
        var search = new DlqBrowser.Search(window.from(), window.to(), options.value("reason"),
                options.value("source-topic"), key, status, window.untilNow());

        // The web UI's count, then its pages in time order, until --max records.
        var index = session.browser.index(dlq.topic(), search, null);
        var rows = new ArrayList<List<String>>();
        int shown = 0;
        for (int p = 0; index.total() > 0 && p < index.starts().size() && shown < max; p++) {
            var messages = session.browser.page(dlq.topic(), search, index.bounds(p)).messages();
            messages = messages.subList(0, Math.min(messages.size(), max - shown));
            shown += messages.size();
            var originals = json ? originals(session, messages, err) : null;
            for (var message : messages) {
                var record = message.record();
                var audit = session.audit.find(dlq.topic(), record.partition(), record.offset());
                var labels = session.statuses.labels(session.statuses.status(message, check, audit), audit);
                if (json) out.println(AuditRecord.JSON.writeValueAsString(json(message, labels, audit, originals, check)));
                else rows.add(row(session, message, labels, audit));
            }
        }
        if (!json) {
            var header = new ArrayList<>(List.of("PARTITION:OFFSET", "FAILURE TIME (" + session.config.ui().displayZone() + ")", "STATUS"));
            if (!dlq.shareGroup()) header.add("KEY");
            header.addAll(List.of("REASON", "SOURCE · PARTITION · OFFSET", "RE-DRIVES"));
            Cli.table(out, header, rows);
        }
        if (index.total() > shown)
            err.println("Showing " + shown + " of " + index.total() + (index.complete() ? "" : "+")
                    + ": raise --max or narrow the window to see more.");
        if (!index.complete())
            err.println("Counted up to " + session.time(index.scannedUpTo()) + " (ui.scan-limit, "
                    + session.config.ui().scanLimit() + " records): narrow the window to see the rest.");
        if (index.cutAfter() != null) err.println(DlqBrowser.cutNote(index.cutAfter(), session::time));
        return Cli.OK;
    }

    private static List<String> row(CliSession session, DlqMessage message, List<Statuses.Status> labels, AuditRecord audit) {
        var record = message.record();
        var row = new ArrayList<>(List.of(record.partition() + ":" + record.offset(),
                session.time(Instant.ofEpochMilli(record.timestamp())),
                Statuses.text(labels)));
        if (!message.dlq().shareGroup()) row.add(Objects.requireNonNullElse(DlqMessage.text(record.key()), "-"));
        row.addAll(List.of(Objects.requireNonNullElse(message.reason(), "-"), message.sourceLocation(),
                Integer.toString(audit == null ? 0 : audit.redrives())));
        return row;
    }

    /** A share group DLQ's originals: when a source topic cannot be read, its records are unavailable with why. */
    private static Originals originals(CliSession session, List<DlqMessage> messages, PrintStream err) {
        var failures = new HashMap<DlqMessage.Location, String>();
        if (!session.dlq.shareGroup()) return new Originals(Map.of(), failures);
        var found = session.browser.originals(messages, (topic, records, failure) -> {
            String why = "Cannot read the originals from " + topic + ": " + failure.getMessage();
            err.println("Warning: " + why);
            records.forEach(location -> failures.put(location, why));
        });
        return new Originals(found, failures);
    }

    private record Originals(Map<DlqMessage.Location, ConsumerRecord<byte[], byte[]>> found,
                             Map<DlqMessage.Location, String> failures) {}

    /** One record as a JSON object: everything the drawer shows, bytes as text or {@code base64:}. */
    private static Map<String, Object> json(DlqMessage message, List<Statuses.Status> labels, AuditRecord audit,
                                            Originals originals, AccessService.Snapshot check) {
        var record = message.record();
        var json = new LinkedHashMap<String, Object>();
        json.put("partition", record.partition());
        json.put("offset", record.offset());
        json.put("timestamp", Instant.ofEpochMilli(record.timestamp()).toString());
        json.putAll(contents(record));
        json.put("status", labels.stream().map(Statuses.Status::label).toList());
        json.put("statusDetail", labels.stream().map(Statuses.Status::detail).toList());
        json.put("reason", message.reason());
        json.put("error", message.errorMessage());
        json.put("source", message.source());
        json.put("group", message.sourceHeader("group"));
        json.put("deliveries", message.sourceHeader("delivery.count"));
        json.put("audit", audit);
        if (message.dlq().shareGroup()) {
            var original = originals.found().get(message.location());
            json.put("original", original != null ? contents(original) : Map.of("unavailable",
                    Objects.requireNonNullElseGet(originals.failures().get(message.location()), () -> check.originalUnreadable(message))));
        }
        return json;
    }

    /** Key, value and headers (in order, duplicates and null values kept), bytes as text or {@code base64:}. */
    private static Map<String, Object> contents(ConsumerRecord<byte[], byte[]> record) {
        var list = new ArrayList<Map<String, Object>>();
        record.headers().forEach(h -> {
            var header = new LinkedHashMap<String, Object>();
            header.put("key", h.key());
            header.put("value", AuditRecord.encodeKey(h.value()));
            list.add(header);
        });
        var contents = new LinkedHashMap<String, Object>();
        contents.put("key", AuditRecord.encodeKey(record.key()));
        contents.put("value", AuditRecord.encodeKey(record.value()));
        contents.put("headers", list);
        return contents;
    }
}
