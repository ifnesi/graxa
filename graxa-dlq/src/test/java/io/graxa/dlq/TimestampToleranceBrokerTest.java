package io.graxa.dlq;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Pins what timestamp-tolerance relies on, on a real broker: offsetsForTimes finds the first record
 * stamped after a past window's end plus the tolerance, so a search of that window reads up to it and
 * no further. Without the tolerance, the same search reads past the window until the scan limit.
 * Needs docker-compose's broker (GRAXA_TEST_BOOTSTRAP_SERVERS, default localhost:9092): run with
 * -PbrokerTest=true.
 */
@Tag("broker")
class TimestampToleranceBrokerTest {
    private final Map<String, Object> client = Map.of("bootstrap.servers",
            System.getenv().getOrDefault("GRAXA_TEST_BOOTSTRAP_SERVERS", "localhost:9092"));
    private final String topic = "tolerance-test-" + UUID.randomUUID().toString().substring(0, 8);

    @Test void aPastWindowIsReadToItsEndPlusTheToleranceNotToTheEndOfTheTopic() throws Exception {
        // A day ago: 10 records a second apart, one written late but stamped inside the window, then
        // 200 records an hour later.
        var start = Instant.ofEpochMilli(Instant.now().minus(Duration.ofDays(1)).toEpochMilli());   // Kafka keeps milliseconds
        var pool = new ConsumerPool(1, () -> KafkaClients.consumer(client));
        try {
            try (var admin = Admin.create(client)) {
                admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
                try {
                    try (var producer = new KafkaProducer<>(client, new ByteArraySerializer(), new ByteArraySerializer())) {
                        for (int i = 0; i < 10; i++) send(producer, start.plusSeconds(i));
                        send(producer, start.plusSeconds(5));   // late, within the tolerance
                        for (int i = 0; i < 200; i++) send(producer, start.plus(Duration.ofHours(1)).plusSeconds(i));
                        producer.flush();
                    }
                    var window = new DlqBrowser.Search(start, start.plusSeconds(9), null, null, null);

                    var bounded = browser(pool, Duration.ofMinutes(5)).index(topic, window, null);
                    assertThat(bounded.complete()).as("the scan stops at the first record an hour later").isTrue();
                    assertThat(bounded.total()).isEqualTo(11);
                    assertThat(bounded.cutoff()).isEqualTo(Map.of(0, 11L));
                    assertThat(bounded.cutAfter()).isEqualTo(start.plusSeconds(9).plus(Duration.ofMinutes(5)));

                    var exact = browser(pool, null).index(topic, window, null);
                    assertThat(exact.complete()).as("without a tolerance the scan limit stops it").isFalse();
                    assertThat(exact.total()).isEqualTo(11);
                    assertThat(exact.cutAfter()).isNull();
                } finally {
                    admin.deleteTopics(List.of(topic)).all().get();
                }
            }
        } finally {
            pool.close();
        }
    }

    private void send(KafkaProducer<byte[], byte[]> producer, Instant time) throws Exception {
        producer.send(new ProducerRecord<>(topic, 0, time.toEpochMilli(), null, time.toString().getBytes(UTF_8))).get();
    }

    /** A browser over this test's topic, scanning at most 50 records per count. */
    private DlqBrowser browser(ConsumerPool pool, Duration tolerance) {
        var dlq = new DlqProperties.Dlq(topic, null, List.of(), DlqProperties.ValueFormat.TEXT, List.of(), null, false,
                tolerance);
        var config = mock(DlqProperties.class);
        var ui = mock(DlqProperties.Ui.class);
        when(ui.pageSize()).thenReturn(100);
        when(ui.scanLimit()).thenReturn(50);
        when(config.ui()).thenReturn(ui);
        when(config.dlqs()).thenReturn(List.of(dlq));
        when(config.dlq(anyString())).thenCallRealMethod();
        return new DlqBrowser(config, pool, mock(AuditService.class), mock(AccessService.class));
    }
}
