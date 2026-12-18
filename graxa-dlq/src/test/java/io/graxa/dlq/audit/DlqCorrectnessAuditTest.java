package io.graxa.dlq;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import static io.graxa.dlq.DlqBrowserTest.config;
import static io.graxa.dlq.DlqBrowserTest.message;
import static io.graxa.dlq.DlqMessage.Location;
import static io.graxa.dlq.RedriveService.Outcome.OK;
import static io.graxa.dlq.RedriveService.Outcome.SKIPPED;
import static io.graxa.dlq.RedriveService.Outcome.UNKNOWN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DlqCorrectnessAuditTest {
    private final DlqProperties config = config(10, 10, 10);
    private final Instant now = Instant.parse("2026-12-17T12:00:00Z");
    private final Clock clock = Clock.fixed(now, ZoneOffset.UTC);
    private final Location location = new Location(0, 1);
    private final AccessService access = mock(AccessService.class);
    private final DlqBrowser browser = mock(DlqBrowser.class);

    DlqCorrectnessAuditTest() {
        var full = new AccessService.Permission(false, true, true, true);
        var permissions = Map.of("dead", full, "audit", full, "input", full);
        var snapshot = new AccessService.Snapshot(now, null, Set.of(), true, permissions, Map.of());
        when(access.refresh()).thenReturn(snapshot);
        when(access.snapshot()).thenReturn(snapshot);
        when(browser.read(eq("dead"), anyCollection()))
                .thenReturn(Map.of(location, message(0, 1, 10, "input")));
    }

    @Test void committedRedriveStaysDeduplicatedBeforeAuditMarkerIsVisible() {
        var delayed = delayedAudit();
        var service = service(delayed.audit(), delayed.producer());
        assertThat(redrive(service)).isEqualTo(OK);
        var retry = redrive(service);
        assertThat(delayed.producer().history().stream().filter(r -> r.topic().equals("input")).count())
                .as("target copies after two requests with again=false (second result: %s)", retry)
                .isOne();
        assertThat(retry).isEqualTo(SKIPPED);
    }

    @Test void archivePreservesRedriveBeforeAuditMarkerIsVisible() {
        var delayed = delayedAudit();
        var service = service(delayed.audit(), delayed.producer());
        assertThat(redrive(service)).isEqualTo(OK);
        var result = service.archive("dead", List.of(location), true, "bob", null);
        assertThat(result.get(location).outcome()).isEqualTo(OK);
        var archive = AuditRecord.parse(delayed.producer().history().getLast().value());
        assertThat(archive.archived()).isTrue();
        assertThat(archive.redriven()).as("latest audit row retains the prior re-drive").isTrue();
    }

    private DelayedAudit delayedAudit() {
        var partition = new TopicPartition("audit", 0);
        var consumer = new MockConsumer<byte[], byte[]>("earliest");
        consumer.updatePartitions("audit", List.of(new PartitionInfo("audit", 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, 0L));
        var audit = new AuditService(new DlqProperties.Audit("audit", Duration.ofDays(14), Duration.ofMinutes(1)),
                clock, consumer);
        var producer = new TestProducer() {
            @Override public synchronized void commitTransaction() {
                if (commitCount() == 1) {
                    // The first marker becomes visible after the second request has read the audit state.
                    var row = history().stream().filter(r -> r.topic().equals("audit")).findFirst().orElseThrow();
                    consumer.updateEndOffsets(Map.of(partition, 1L));
                    consumer.schedulePollTask(() ->
                            consumer.addRecord(new ConsumerRecord<>("audit", 0, 0, row.key(), row.value())));
                }
                super.commitTransaction();
            }
        };
        return new DelayedAudit(audit, producer);
    }

    @Test void commitTimeoutDoesNotCallUnboundedCloseUnderActionLock() {
        var audit = mock(AuditService.class);
        var unboundedCloseUnderLock = new AtomicBoolean();
        var producer = new TestProducer() {
            @Override public synchronized void commitTransaction() {
                throw new TimeoutException("commit response missing");
            }

            @Override public void close() {
                unboundedCloseUnderLock.set(Thread.holdsLock(service));
                super.close();
            }
        };
        var service = service(audit, producer);
        producer.service = service;
        assertThat(redrive(service)).isEqualTo(UNKNOWN);
        assertThat(unboundedCloseUnderLock).as("close() invoked while holding the action monitor").isFalse();
    }

    @Test void interruptedCommitCanHaveCommittedAndShouldReportUnknown() {
        var producer = new TestProducer() {
            @Override public synchronized void commitTransaction() {
                super.commitTransaction();
                throw new InterruptException(new InterruptedException("interrupted awaiting response"));
            }
        };
        var service = service(mock(AuditService.class), producer);
        RedriveService.Outcome outcome;
        try {
            outcome = redrive(service);
        } finally {
            Thread.interrupted();
        }
        assertThat(producer.history()).extracting(r -> r.topic()).containsExactly("input", "audit");
        assertThat(outcome).isEqualTo(UNKNOWN);
    }

    @Test void laterOffsetInsideTimeRangeSurvivesAnAboveRangeTimestamp() {
        var partition = new TopicPartition("dead", 0);
        var consumer = new MockConsumer<byte[], byte[]>("earliest");
        consumer.updatePartitions("dead", List.of(new PartitionInfo("dead", 0, null, null, null)));
        consumer.updateEndOffsets(Map.of(partition, 3L));
        consumer.schedulePollTask(() -> {
            consumer.addRecord(message(0, 0, 10, "input").record());
            consumer.addRecord(message(0, 1, 50, "input").record());
            consumer.addRecord(message(0, 2, 20, "input").record());
        });
        var reader = new DlqBrowser(config, new ConsumerPool(1, () -> consumer), mock(AuditService.class), access);
        var search = new DlqBrowser.Search(Instant.ofEpochMilli(10), Instant.ofEpochMilli(40), null, null, null);
        var page = reader.page("dead", search, Map.of(0, 0L));
        assertThat(page.messages()).extracting(m -> m.record().offset()).containsExactly(0L, 2L);
    }

    private RedriveService service(AuditService audit, Producer<byte[], byte[]> producer) {
        return new RedriveService(config, audit, access, browser, clock, () -> producer);
    }

    private RedriveService.Outcome redrive(RedriveService service) {
        return service.redrive("dead", List.of(location), false, "alice").get(location).outcome();
    }

    private record DelayedAudit(AuditService audit, TestProducer producer) {}

    private static class TestProducer extends MockProducer<byte[], byte[]> {
        RedriveService service;

        TestProducer() {
            super(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        }
    }
}
