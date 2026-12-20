package io.graxa.dlq;

import io.graxa.common.ClientConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
class KafkaClients {
    @Bean Clock clock() { return Clock.systemUTC(); }

    @Bean Admin admin() {
        return Admin.create(settings());
    }

    /** Kafka client properties from GRAXA_KAFKA_* / GRAXA_KAFKA_CONFIG_FILE, passed through unchanged. */
    static Map<String, Object> settings() {
        return settings(ClientConfig.kafka());
    }

    static Map<String, Object> settings(Map<String, Object> client) {
        ClientConfig.require(client, "bootstrap.servers", ClientConfig.KAFKA_PREFIX);
        return new HashMap<>(client);
    }

    static Consumer<byte[], byte[]> consumer() {
        return consumer(ClientConfig.kafka());
    }

    static Consumer<byte[], byte[]> consumer(Map<String, Object> client) {
        return new KafkaConsumer<>(consumerSettings(client), new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    /** The app's reading guarantees override anything in the client properties. */
    static Map<String, Object> consumerSettings(Map<String, Object> client) {
        var settings = settings(client);
        settings.put("isolation.level", "read_committed");
        settings.put("enable.auto.commit", false);
        settings.put("auto.offset.reset", "earliest");
        settings.put("allow.auto.create.topics", false);
        return settings;
    }

    static Producer<byte[], byte[]> producer(DlqProperties config) {
        return producer(ClientConfig.kafka(), config);
    }

    static Producer<byte[], byte[]> producer(Map<String, Object> client, DlqProperties config) {
        return new KafkaProducer<>(producerSettings(client, config), new ByteArraySerializer(), new ByteArraySerializer());
    }

    /** Re-drive is transactional and idempotent whatever the client properties say. */
    static Map<String, Object> producerSettings(Map<String, Object> client, DlqProperties config) {
        var settings = settings(client);
        settings.put("acks", "all");
        settings.put("enable.idempotence", true);
        settings.put("transactional.id", config.transactionalId());
        return settings;
    }

    static Duration transactionTimeout() {
        return Duration.ofMillis((Integer) ProducerConfig.configDef().defaultValues()
                .get(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG));
    }

    static Duration consumerTimeout(String key) {
        return Duration.ofMillis((Integer) ConsumerConfig.configDef().defaultValues().get(key));
    }
}
