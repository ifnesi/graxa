package io.graxa.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.time.*;
import java.util.*;

import static io.graxa.dlq.DlqBrowserTest.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

/** messages and history on the DLQ Manager's services, mocked as in the other tests. */
class CliCommandsTest {
    private static final Instant NOW = Instant.parse("2026-12-20T12:00:00Z");
    private final DlqProperties config = config(100, 1000);
    private final AuditService audit = mock(AuditService.class);
    private final AccessService access = mock(AccessService.class);
    private final DlqBrowser browser = mock(DlqBrowser.class);
    private final HistoryService history = mock(HistoryService.class);
    private final RedriveService redrive = mock(RedriveService.class);
    private final AccessService.Permission full = new AccessService.Permission(false, true, true, true);
    private final Map<String, AccessService.Permission> permissions = new HashMap<>(Map.of("dead", full,
            "audit", full, "input", full, "locked", full, "blocked", new AccessService.Permission(false, true, true, false)));
    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();

    CliCommandsTest() {
        when(config.ui().displayZone()).thenReturn(ZoneOffset.UTC);
        when(config.ui().defaultRange()).thenReturn(Duration.ofHours(24));
        when(access.refresh()).thenAnswer(i -> new AccessService.Snapshot(NOW, null, Set.of(), true, permissions,
                Map.of(new TopicPartition("input", 0), 0L, new TopicPartition("locked", 0), 0L)));
    }

    private CliSession session(DlqProperties.Dlq dlq) {
        return new CliSession(config, dlq, audit, access, browser, history, redrive, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private Cli.Options options(Cli.Command command, String... args) {
        return Cli.Options.parse(args, command.options());
    }

    private int messages(DlqProperties.Dlq dlq, String... args) {
        return MessagesCommand.run(session(dlq), options(MessagesCommand.COMMAND, args),
                new PrintStream(out, true, UTF_8), new PrintStream(err, true, UTF_8));
    }

    private int history(String... args) {
        return HistoryCommand.run(session(DLQ), options(HistoryCommand.COMMAND, args),
                new PrintStream(out, true, UTF_8), new PrintStream(err, true, UTF_8));
    }

    /** A count of {@code total} matches in pages of {@code messages}; {@code limit}: where the scan limit stopped it. */
    private void page(List<DlqMessage> messages, int pages, int total, Instant limit) {
        var starts = Collections.nCopies(pages, Map.<Integer, Long>of());
        when(browser.index(eq("dead"), any(DlqBrowser.Search.class), isNull())).thenReturn(new DlqBrowser.Index(starts, total,
                limit == null ? Map.of() : Map.of(0, 3L), limit, Set.of(), Map.of()));
        when(browser.page(eq("dead"), any(DlqBrowser.Search.class), any(DlqBrowser.Bounds.class)))
                .thenReturn(new DlqBrowser.Page(messages, Map.of(), null));
    }

    @Test void messagesPrintsTheUiStatusesAsATableAndFiltersLikeTheUi() {
        var first = message(0, 1, 10, "input");
        var headers = message(0, 2, 20, "blocked").record().headers().remove("app.errors.reason")
                .add("app.errors.reason", "two\nlines\u0007".getBytes(UTF_8));
        var second = new DlqMessage(DLQ, new ConsumerRecord<>("dead", 0, 2, 20L, TimestampType.CREATE_TIME, 1, 1,
                "k".getBytes(UTF_8), "v".getBytes(UTF_8), headers, Optional.empty()));
        when(audit.find("dead", 0, 1)).thenReturn(AuditRecord.initial(first).withArchive(true, "alice", NOW, "later"));
        page(List.of(first, second), 1, 2, null);
        assertThat(messages(DLQ, "--from", "1970-01-01T00:00", "--to", "1970-01-01T00:01", "--status", "blocked",
                "--reason", "bad", "--source-topic", "input", "--writer", "other")).isEqualTo(Cli.OK);
        var lines = out.toString(UTF_8).lines().toList();
        assertThat(lines.getFirst()).startsWith("PARTITION:OFFSET").contains("RECORD TIME (Z)", "STATUS", "KEY", "WRITER", "RE-DRIVES");
        assertThat(lines.get(1)).startsWith("0:1").contains("1970-01-01 00:00:00.010", "Archived", "key-1", "Other", "bad", "input · - · -");
        assertThat(lines).hasSize(3);
        assertThat(lines.get(2)).startsWith("0:2").contains("No write access", "two\\nlines\\u0007");
        assertThat(err.toString(UTF_8)).isEmpty();
        var search = new DlqBrowser.Search(Instant.EPOCH, Instant.ofEpochSecond(60), "bad", "input", null,
                DlqBrowser.StatusFilter.BLOCKED, false, DlqMessage.Writer.OTHER);
        verify(browser).index("dead", search, null);
        verify(browser).page(eq("dead"), eq(search), any(DlqBrowser.Bounds.class));
        verifyNoInteractions(redrive);
        // A window up to now is never bounded by timestamp-tolerance: --last, or no --to.
        for (var upToNow : List.of(new String[]{"--last", "15m"}, new String[]{"--from", "1970-01-01T00:00"})) {
            clearInvocations(browser);
            var args = new ArrayList<>(List.of(upToNow));
            args.addAll(List.of("--writer", "streams"));
            assertThat(messages(DLQ, args.toArray(String[]::new))).isEqualTo(Cli.OK);
            verify(browser).index(eq("dead"), argThat(s -> s.untilNow() && s.writer() == DlqMessage.Writer.STREAMS), isNull());
        }
    }

    @Test void jsonShowsTheOriginalOnlyForQueuesForKafkaRecords() {
        var queues = share(1, "input", 3);
        var copy = GraxaDlqTest.copy(2, "input", 4);
        page(List.of(queues, copy), 1, 2, null);
        when(browser.originals(eq(List.of(queues, copy)), any())).thenReturn(Map.of(queues.location(),
                new DlqBrowser.Original(null, "No original at input · 0 · 3")));
        assertThat(messages(GraxaDlqTest.NO_PREFIX, "--json")).isEqualTo(Cli.OK);
        var lines = out.toString(UTF_8).lines().map(AuditRecord.JSON::readTree).toList();
        assertThat(lines.get(0).get("original").get("unavailable").asString()).isEqualTo("No original at input · 0 · 3");
        assertThat(lines.get(1).has("original")).as("a copy is its own original").isFalse();
    }

    @Test void keyAndWriterColumnsAndTheKeyFilterForEveryDlq() {
        var headers = new RecordHeaders().add("__connect.errors.topic", "input".getBytes(UTF_8));
        var connect = new DlqMessage(DLQ, new ConsumerRecord<>("dead", 0, 1, 10L, TimestampType.CREATE_TIME, 1, 1,
                "key-1".getBytes(UTF_8), "v".getBytes(UTF_8), headers, Optional.empty()));
        page(List.of(connect, share(2, "input", 3)), 1, 2, null);
        assertThat(messages(DLQ, "--last", "1d", "--key", "key")).isEqualTo(Cli.OK);
        var lines = out.toString(UTF_8).lines().toList();
        assertThat(lines.getFirst()).contains("KEY", "WRITER");
        assertThat(lines.get(1)).contains("key-1", "Connect");
        assertThat(lines.get(2)).contains("Queues for Kafka").contains(" - ");   // a header-only record: no key of its own
    }

    @Test void messagesJsonKeepsBytesHeadersAndTheAuditEntry() {
        byte[] binary = {(byte) 0xFF, 0, 1};
        var headers = new RecordHeaders().add("app.errors.topic", "input".getBytes(UTF_8))
                .add("app.errors.reason", "bad".getBytes(UTF_8)).add("dup", "a".getBytes(UTF_8)).add("dup", null)
                .add("bin", binary);
        var message = new DlqMessage(DLQ, new ConsumerRecord<>("dead", 0, 7, 10L, TimestampType.CREATE_TIME, 1, 3,
                "k".getBytes(UTF_8), binary, headers, Optional.empty()));
        var target = new org.apache.kafka.clients.producer.RecordMetadata(new org.apache.kafka.common.TopicPartition("input", 0), 0, 0, 0, 0, 0);
        when(audit.find("dead", 0, 7)).thenReturn(AuditRecord.initial(message).withRedrive(target, "k".getBytes(UTF_8), "bob", NOW));
        page(List.of(message), 1, 1, null);
        assertThat(messages(DLQ, "--json", "--last", "1d")).isEqualTo(Cli.OK);
        var lines = out.toString(UTF_8).lines().toList();
        assertThat(lines).hasSize(1);
        JsonNode json = AuditRecord.JSON.readTree(lines.getFirst());
        assertThat(json.get("value").asString()).isEqualTo("base64:/wAB");
        assertThat(json.get("key").asString()).isEqualTo("k");
        assertThat(json.get("headers")).hasSize(5);
        assertThat(json.get("headers").get(3).get("key").asString()).isEqualTo("dup");
        assertThat(json.get("headers").get(3).get("value").isNull()).isTrue();
        assertThat(json.get("headers").get(4).get("value").asString()).startsWith("base64:");
        assertThat(json.get("status").get(0).asString()).isEqualTo("Re-driven");
        assertThat(json.get("audit").get("redrivenBy").asString()).isEqualTo("bob");
        assertThat(json.has("original")).isFalse();
        assertThat(json.get("writer").asString()).isEqualTo("Other");
    }

    @Test void shareGroupMessagesShowTheOriginalOrWhyNot() {
        var found = share(1, "input", 3);
        var gone = share(2, "input", 4);
        var locked = share(3, "locked", 5);
        page(List.of(found, gone, locked), 1, 3, null);
        // A failed read of one source topic leaves only its originals unavailable, and the command succeeds.
        when(browser.originals(eq(List.of(found, gone, locked)), any())).thenAnswer(i -> {
            String why = i.<DlqBrowser.ReadFailure>getArgument(1).failed("locked",
                    new org.apache.kafka.common.errors.TopicAuthorizationException(Set.of("locked")));
            return Map.of(found.location(), new DlqBrowser.Original(original(3), null),
                    gone.location(), new DlqBrowser.Original(null, "No original at input · 0 · 4"),
                    locked.location(), new DlqBrowser.Original(null, why));
        });
        assertThat(messages(SHARE, "--json")).isEqualTo(Cli.OK);
        var lines = out.toString(UTF_8).lines().map(AuditRecord.JSON::readTree).toList();
        assertThat(lines.get(0).get("original").get("value").asString()).isEqualTo("order 3");
        assertThat(lines.get(1).get("original").get("unavailable").asString()).isEqualTo("No original at input · 0 · 4");
        assertThat(lines.get(2).get("original").get("unavailable").asString()).startsWith("Cannot read the originals from locked");
        assertThat(err.toString(UTF_8)).startsWith("Warning: Cannot read the originals from locked");
        assertThat(lines.get(0).get("key").isNull()).as("the DLQ record's own key, apart from the original's").isTrue();
        assertThat(lines.get(0).get("writer").asString()).isEqualTo("Queues for Kafka");

        out.reset();
        clearInvocations(browser);
        assertThat(messages(SHARE)).isEqualTo(Cli.OK);
        assertThat(out.toString(UTF_8).lines().findFirst().orElseThrow()).contains("KEY");
        verify(browser, never()).originals(anyCollection(), any());
    }

    @Test void messagesStopsAtMaxOrTheScanLimitAndSaysSo() {
        page(List.of(message(0, 1, 10, "input"), message(0, 2, 20, "input")), 2, 4, null);
        assertThat(messages(DLQ, "--max", "3")).isEqualTo(Cli.OK);
        assertThat(out.toString(UTF_8).lines()).hasSize(4);
        assertThat(err.toString(UTF_8)).isEqualTo("Showing 3 of 4: raise --max or narrow the window to see more.\n");
        verify(browser, times(2)).page(eq("dead"), any(DlqBrowser.Search.class), any(DlqBrowser.Bounds.class));
        err.reset();
        clearInvocations(browser);
        page(List.of(), 1, 0, Instant.ofEpochMilli(30));
        assertThat(messages(DLQ)).isEqualTo(Cli.OK);
        assertThat(err.toString(UTF_8)).isEqualTo("Counted up to 1970-01-01 00:00:00.030 (ui.scan-limit, 1000 records):"
                + " narrow the window to see the rest.\n");
        verify(browser, never()).page(any(), any(), any(DlqBrowser.Bounds.class));
        err.reset();
        when(browser.index(eq("dead"), any(DlqBrowser.Search.class), isNull())).thenReturn(new DlqBrowser.Index(
                List.of(Map.of()), 0, Map.of(), null, Set.of(), Map.of(0, 5L), Map.of(0, 5L), Instant.ofEpochMilli(45)));
        assertThat(messages(DLQ)).isEqualTo(Cli.OK);
        assertThat(err.toString(UTF_8)).isEqualTo("Read each partition up to its first record stamped after"
                + " 1970-01-01 00:00:00.045 (the end of the range plus timestamp-tolerance): a record written after"
                + " that one is not counted, even if stamped earlier.\n");
        for (var wrong : List.of(new String[]{"--max", "0"}, new String[]{"--status", "lost"},
                new String[]{"--last", "1w"}, new String[]{"--last", "1h", "--from", "2026-12-20T10:00"},
                new String[]{"--from", "2026-12-20T13:00", "--to", "2026-12-20T12:30"}, new String[]{"--from", "noon"},
                new String[]{"--last", "9999999999999999999999d"}, new String[]{"--last", "999999999999999d"},
                new String[]{"--last", "200000000000d"},
                new String[]{"--to", "-1000000000-01-01T00:00:00Z"}))
            assertThatThrownBy(() -> messages(DLQ, wrong)).isInstanceOf(Cli.UsageException.class);
    }

    @Test void requiredReadIsCheckedAndAnIncompleteCheckWarns() {
        page(List.of(), 1, 0, null);
        permissions.put("dead", new AccessService.Permission(false, true, false, false));
        assertThatThrownBy(() -> messages(DLQ)).isInstanceOf(Cli.Denied.class)
                .hasMessage("No Read access to dead: ask an admin for a Read ACL for your Kafka principal");
        permissions.put("dead", full);
        when(access.refresh()).thenReturn(new AccessService.Snapshot(NOW, NOW, Set.of("input"), true, permissions, Map.of()));
        assertThat(messages(DLQ)).isEqualTo(Cli.OK);
        assertThat(err.toString(UTF_8)).startsWith("Warning: Access check incomplete for input");
        var order = inOrder(audit, access);
        order.verify(audit).catchUp();
        order.verify(access).refresh();
    }

    @Test void historyPrintsTheLatestActionsAndPassesTheFilters() {
        var row = new AuditRecord("dead", 0, 1, "key-1", "bad", "input", 0, 9, 2, "bob", NOW);
        var archived = AuditRecord.initial(message(0, 2, 20, "input")).withArchive(true, "alice", NOW, null);
        when(history.matching(eq("dead"), any(), any(), eq("bo"), eq("in"), eq(AuditRecord.Action.REDRIVE)))
                .thenReturn(List.of(row));
        assertThat(history("--user", "bo", "--target-topic", "in", "--action", "redrive")).isEqualTo(Cli.OK);
        var lines = out.toString(UTF_8).lines().toList();
        assertThat(lines.getFirst()).startsWith("TIME (Z)").contains("ACTION", "TARGET · PARTITION · OFFSET");
        assertThat(lines.get(1)).contains("2026-12-20 12:00:00.000", "Re-drive", "bob", "key-1", "0:1", "input · 0 · 9");
        verify(history).matching("dead", NOW.minus(Duration.ofHours(24)), NOW, "bo", "in", AuditRecord.Action.REDRIVE);

        out.reset();
        when(history.matching(eq("dead"), any(), any(), isNull(), isNull(), isNull())).thenReturn(List.of(row, archived));
        assertThat(history("--json", "--max", "1")).isEqualTo(Cli.OK);
        assertThat(out.toString(UTF_8).lines().toList()).containsExactly(new String(row.json(), UTF_8));
        assertThat(err.toString(UTF_8)).contains("Showing 1 of 2");
        verifyNoInteractions(redrive);
    }

    @Test void kafkaRefusingAReadIsExitTwo() {
        var command = new Cli.Command("probe", "", "", (options, env, o, e) -> {
            throw new org.apache.kafka.common.KafkaException(new org.apache.kafka.common.errors.TopicAuthorizationException(Set.of("audit")));
        });
        var stderr = new ByteArrayOutputStream();
        int code = Cli.run(new String[]{"probe"}, List.of(command), Map.of(), new PrintStream(out, true, UTF_8),
                new PrintStream(stderr, true, UTF_8));
        assertThat(code).isEqualTo(Cli.USAGE);
        assertThat(stderr.toString(UTF_8)).startsWith("No access:").contains("audit");
    }
}
