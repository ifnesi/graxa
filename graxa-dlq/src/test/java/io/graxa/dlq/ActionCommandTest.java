package io.graxa.dlq;

import io.graxa.dlq.AuditRecord.Action;
import io.graxa.dlq.RedriveService.Kind;
import io.graxa.dlq.RedriveService.Outcome;
import io.graxa.dlq.RedriveService.Result;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;

import static io.graxa.dlq.DlqBrowserTest.DLQ;
import static io.graxa.dlq.DlqBrowserTest.config;
import static io.graxa.dlq.DlqMessage.Location;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

/** redrive and archive on a mocked RedriveService: dry run, batches, the stop rule, exit codes. */
class ActionCommandTest {
    private static final Result OK = new Result(Outcome.OK, null, null);
    private final DlqProperties config = config(2, 1000);
    private final RedriveService redrive = mock(RedriveService.class);
    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();

    private int run(Cli.Command command, String... args) {
        var session = new CliSession(config, DLQ, mock(AuditService.class), mock(AccessService.class), mock(DlqBrowser.class),
                mock(HistoryService.class), redrive, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        var options = Cli.Options.parse(args, command.options());
        var stdout = new PrintStream(out, true, UTF_8);
        var stderr = new PrintStream(err, true, UTF_8);
        return command == ActionCommand.REDRIVE ? ActionCommand.redrive(session, options, stdout, stderr)
                : command == ActionCommand.ARCHIVE ? ActionCommand.archive(session, options, stdout, stderr)
                : ActionCommand.unarchive(session, options, stdout, stderr);
    }

    private static Location at(long offset) { return new Location(0, offset); }

    @Test void aDryRunPreviewsInBatchesAndWritesNothing() {
        var archived = new Result(Outcome.SKIPPED, Statuses.ARCHIVED_BLOCK, Kind.INELIGIBLE);
        when(redrive.preview(Action.REDRIVE, "dead", List.of(at(1), at(2)), true, null)).thenReturn(Map.of(at(1), OK, at(2), archived));
        when(redrive.preview(Action.REDRIVE, "dead", List.of(at(3)), true, null)).thenReturn(Map.of(at(3), OK));
        assertThat(run(ActionCommand.REDRIVE, "--offsets", "0:1, 0:2,0:3", "--again")).isEqualTo(Cli.OK);
        assertThat(out.toString(UTF_8).lines().toList()).containsExactly(
                "PARTITION:OFFSET  OUTCOME         REASON",
                "0:1               would re-drive  -",
                "0:2               skipped         " + Statuses.ARCHIVED_BLOCK,
                "0:3               would re-drive  -");
        assertThat(err.toString(UTF_8)).isEqualTo("Dry run: 2 would re-drive, 1 skipped. Add --execute to act.\n");
        verify(redrive, never()).redrive(any(), any(), anyBoolean(), any());
    }

    @Test void executeStopsAtTheFirstFailedBatchAndSaysWhatWasNotAttempted() {
        var failed = new Result(Outcome.FAILED, "Re-drive failed (KafkaException)", Kind.ERROR);
        when(redrive.redrive("dead", List.of(at(1), at(2)), false, "ops")).thenReturn(Map.of(at(1), OK, at(2), OK));
        when(redrive.redrive(eq("dead"), eq(List.of(at(3), at(4))), eq(false), any())).thenReturn(Map.of(at(3), failed, at(4), failed));
        assertThat(run(ActionCommand.REDRIVE, "--offsets", "0:1,0:2,0:3,0:4,0:5", "--user", "ops", "--execute", "--config", "app.yaml"))
                .isEqualTo(Cli.FAILED);
        assertThat(out.toString(UTF_8)).contains("0:3               failed         Re-drive failed (KafkaException)",
                "0:5               not attempted  -");
        assertThat(err.toString(UTF_8)).isEqualTo("2 re-driven, 2 failed, 1 not attempted.\n");
        verify(redrive, times(2)).redrive(any(), any(), anyBoolean(), any());
        verify(redrive, never()).preview(any(), any(), any(), anyBoolean(), any());
    }

    @Test void anUnknownOutcomeStopsTheRunToo() {
        var unknown = new Result(Outcome.UNKNOWN, RedriveService.UNKNOWN_REASON, Kind.ERROR);
        when(redrive.archive("dead", List.of(at(1), at(2)), true, "ops", null)).thenReturn(Map.of(at(1), unknown, at(2), unknown));
        assertThat(run(ActionCommand.ARCHIVE, "--offsets", "0:1,0:2,0:3", "--user", "ops", "--execute", "--config", "app.yaml"))
                .isEqualTo(Cli.FAILED);
        assertThat(err.toString(UTF_8)).isEqualTo("2 unknown, 1 not attempted.\n");
        verify(redrive, times(1)).archive(any(), any(), anyBoolean(), any(), any());
    }

    @Test void archiveAndUnarchiveDryRunsAndExecutionsCarryTheNoteAndTheUser() {
        when(redrive.preview(Action.ARCHIVE, "dead", List.of(at(1)), false, "dup")).thenReturn(Map.of(at(1), OK));
        assertThat(run(ActionCommand.ARCHIVE, "--offsets", "0:1", "--note", "dup", "--json")).isEqualTo(Cli.OK);
        assertThat(out.toString(UTF_8)).isEqualTo("{\"action\":\"ARCHIVE\",\"dryRun\":true,\"partition\":0,\"offset\":1,"
                + "\"outcome\":\"OK\",\"kind\":null,\"reason\":null}\n");
        assertThat(err.toString(UTF_8)).isEqualTo("Dry run: 1 would archive. Add --execute to act.\n");

        out.reset();
        err.reset();
        when(redrive.archive("dead", List.of(at(1)), true, "ops", "dup")).thenReturn(Map.of(at(1), OK));
        assertThat(run(ActionCommand.ARCHIVE, "--offsets", "0:1", "--note", "dup", "--user", "ops", "--execute",
                "--config", "app.yaml", "--json")).isEqualTo(Cli.OK);
        assertThat(out.toString(UTF_8)).startsWith("{\"action\":\"ARCHIVE\",\"dryRun\":false,");
        assertThat(err.toString(UTF_8)).isEqualTo("1 archived.\n");

        err.reset();
        when(redrive.preview(Action.UNARCHIVE, "dead", List.of(at(1)), false, null)).thenReturn(Map.of(at(1), OK));
        assertThat(run(ActionCommand.UNARCHIVE, "--offsets", "0:1")).isEqualTo(Cli.OK);
        assertThat(err.toString(UTF_8)).isEqualTo("Dry run: 1 would unarchive. Add --execute to act.\n");

        err.reset();
        when(redrive.archive("dead", List.of(at(1)), false, "ops", null)).thenReturn(Map.of(at(1), OK));
        assertThat(run(ActionCommand.UNARCHIVE, "--offsets", "0:1", "--user", "ops", "--execute", "--config", "app.yaml"))
                .isEqualTo(Cli.OK);
        assertThat(err.toString(UTF_8)).isEqualTo("1 unarchived.\n");
        verify(redrive).archive("dead", List.of(at(1)), false, "ops", null);
    }

    @Test void missingPermissionsAndAnUnreachableKafkaHaveTheirOwnExitCodes() {
        assertThat(ActionCommand.exitCode(OK)).isEqualTo(Cli.OK);
        assertThat(ActionCommand.exitCode(new Result(Outcome.SKIPPED, "Re-driven before", Kind.REPEAT))).isEqualTo(Cli.OK);
        assertThat(ActionCommand.exitCode(new Result(Outcome.SKIPPED, "No write access", Kind.PERMISSION))).isEqualTo(Cli.USAGE);
        assertThat(ActionCommand.exitCode(new Result(Outcome.FAILED, "bad setting", Kind.CONFIGURATION))).isEqualTo(Cli.USAGE);
        assertThat(ActionCommand.exitCode(new Result(Outcome.FAILED, "timed out", Kind.UNREACHABLE))).isEqualTo(Cli.UNREACHABLE);
        assertThat(ActionCommand.exitCode(new Result(Outcome.UNKNOWN, RedriveService.UNKNOWN_REASON, Kind.ERROR))).isEqualTo(Cli.FAILED);

        // The highest wins: a permission skip and a failure in one run exit 2.
        when(redrive.preview(Action.REDRIVE, "dead", List.of(at(1), at(2)), false, null)).thenReturn(Map.of(
                at(1), new Result(Outcome.SKIPPED, "No write access", Kind.PERMISSION),
                at(2), new Result(Outcome.FAILED, "Re-drive failed", Kind.ERROR)));
        assertThat(run(ActionCommand.REDRIVE, "--offsets", "0:1,0:2")).isEqualTo(Cli.USAGE);
    }

    @Test void wrongArgumentsAreUsageErrors() {
        when(redrive.preview(any(), any(), any(), anyBoolean(), any())).thenThrow(new IllegalArgumentException("Archive note exceeds 500 characters"));
        for (var wrong : List.of(new String[]{}, new String[]{"--offsets", "0:1,0:1"}, new String[]{"--offsets", "0:x"},
                new String[]{"--offsets", "0:1,"}, new String[]{"--offsets", "-1:3"}, new String[]{"--offsets", "1"},
                new String[]{"--offsets", "0:1", "--execute"}, new String[]{"--offsets", "0:1", "--undo"},
                new String[]{"--offsets", "0:1", "--user", " "}, new String[]{"--offsets", "0:1", "--note", "long"}))
            assertThatThrownBy(() -> run(ActionCommand.ARCHIVE, wrong)).as(String.join(" ", wrong)).isInstanceOf(Cli.UsageException.class);
        var os = System.getProperty("user.name");
        try {
            System.setProperty("user.name", "carol");   // without --user, the audit names the OS user
            doReturn(Map.of(at(1), OK)).when(redrive).redrive("dead", List.of(at(1)), false, "cli:carol");
            assertThat(run(ActionCommand.REDRIVE, "--offsets", "0:1", "--execute", "--config", "app.yaml")).isEqualTo(Cli.OK);
            System.setProperty("user.name", "?");   // a container user without a name
            assertThatThrownBy(() -> run(ActionCommand.REDRIVE, "--offsets", "0:1", "--execute", "--config", "app.yaml"))
                    .isInstanceOf(Cli.UsageException.class).hasMessage("--execute needs --user here: the OS user has no name");
            doReturn(Map.of(at(1), OK)).when(redrive).preview(Action.REDRIVE, "dead", List.of(at(1)), false, null);
            assertThat(run(ActionCommand.REDRIVE, "--offsets", "0:1")).isEqualTo(Cli.OK);   // a dry run needs no user
        } finally {
            System.setProperty("user.name", os);
        }
        assertThatThrownBy(() -> run(ActionCommand.REDRIVE, "--offsets", "0:1", "--note", "n"))
                .isInstanceOf(Cli.UsageException.class).hasMessage("Unknown option: --note");
        assertThatThrownBy(() -> run(ActionCommand.UNARCHIVE, "--offsets", "0:1", "--note", "n"))
                .isInstanceOf(Cli.UsageException.class).hasMessage("Unknown option: --note");
    }
}
