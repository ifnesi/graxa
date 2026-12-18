package io.graxa.convert;

import io.graxa.common.ClientConfig;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.avro.Schema;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.function.Function;

/**
 * graxa-convert: one Kafka Streams topology built from routes.yaml. Per route:
 *   from (UTF-8 XML bytes) → convert with the subject's latest schema → to (Avro)
 *                     ↘ not convertible → DLQ topic (original XML, unchanged)
 * Stateless: no state stores, no repartition topics.
 *
 * Configuration (environment):
 *   GRAXA_ROUTES_FILE (default /config/routes.yaml), GRAXA_PROCESSING_GUARANTEE (default exactly_once_v2),
 *   GRAXA_PRODUCER_MAX_REQUEST_SIZE, GRAXA_REPLICATION_FACTOR,
 *   Kafka: GRAXA_KAFKA_* / GRAXA_KAFKA_CONFIG_FILE, Schema Registry: GRAXA_SR_* / GRAXA_SR_CONFIG_FILE
 */
public final class App {

    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws Exception {
        Path stateFile = Path.of("/tmp/graxa-state");
        publishState(stateFile, KafkaStreams.State.CREATED);
        Routes routes = Routes.load(env("GRAXA_ROUTES_FILE", "/config/routes.yaml"));

        Map<String, Object> sr = new HashMap<>(ClientConfig.schemaRegistry());
        String url = ClientConfig.require(sr, "schema.registry.url", ClientConfig.SR_PREFIX);
        log.info("Schema Registry client {}", ClientConfig.redacted(sr));
        // Schemas are managed outside the app; never register from the app.
        SchemaRegistryClient client = new CachedSchemaRegistryClient(url, 100, sr, Map.of());
        Topology topology = topology(routes, client, sr, XmlToAvro::parse);

        int limit = producerMaxRequestSize();
        Properties p = streamSettings(routes.applicationId(), System.getenv("GRAXA_PROCESSING_GUARANTEE"), limit,
                Integer.parseInt(env("GRAXA_REPLICATION_FACTOR", "-1")));
        kafkaConnection(p);
        var dlq = new ConfigResource(ConfigResource.Type.TOPIC, routes.dlqTopic());
        try (Admin admin = Admin.create(p)) {
            var config = admin.describeConfigs(java.util.List.of(dlq)).all().get().get(dlq);
            checkDlqLimit(dlq.name(), Integer.parseInt(config.get(TopicConfig.MAX_MESSAGE_BYTES_CONFIG).value()), limit);
        }

        KafkaStreams streams = new KafkaStreams(topology, p);
        streams.setUncaughtExceptionHandler(App::onStreamFailure);
        CountDownLatch done = new CountDownLatch(1);
        streams.setStateListener((now, before) -> {
            publishState(stateFile, now);
            log.info("state {} → {}", before, now);
            if (now == KafkaStreams.State.ERROR || now == KafkaStreams.State.NOT_RUNNING) done.countDown();
        });
        Runtime.getRuntime().addShutdownHook(new Thread(() -> { streams.close(); done.countDown(); }));
        streams.start();
        done.await();
        System.exit(exitCode(streams.state()));
    }

    static void publishState(Path file, KafkaStreams.State state) {
        try {
            Files.writeString(file, state.name() + "\n");
        } catch (IOException e) {
            log.error("Cannot publish Streams state to {}", file, e);
        }
    }

    static Properties streamSettings(String applicationId, String guarantee, int requestSize) {
        return streamSettings(applicationId, guarantee, requestSize, -1);
    }

    static Properties streamSettings(String applicationId, String guarantee, int requestSize, int replicationFactor) {
        var p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        // Local tests may use at_least_once with a user without transactional ACLs.
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG,
                guarantee == null || guarantee.isBlank() ? StreamsConfig.EXACTLY_ONCE_V2 : guarantee);
        p.put(StreamsConfig.producerPrefix(ProducerConfig.MAX_REQUEST_SIZE_CONFIG), requestSize);
        // -1: the broker default. The app is stateless, so this only matters if a future topology adds state.
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, replicationFactor);
        return p;
    }

    static StreamThreadExceptionResponse onStreamFailure(Throwable failure) {
        log.error("stream thread died, shutting down so Kubernetes restarts the pod", failure);
        return StreamThreadExceptionResponse.SHUTDOWN_APPLICATION;
    }

    static int exitCode(KafkaStreams.State state) {
        return state == KafkaStreams.State.ERROR ? 1 : 0;
    }

    static Topology topology(Routes routes, SchemaRegistryClient client, Map<String, Object> config,
                             Function<String, XmlToAvro.Document> parse) throws Exception {
        return topology(routes, client, config, parse, new GenericAvroSerde(client));
    }

    static Topology topology(Routes routes, SchemaRegistryClient client, Map<String, Object> config,
                             Function<String, XmlToAvro.Document> parse, GenericAvroSerde avro) throws Exception {
        Map<String, Object> sr = new HashMap<>(config);
        sr.put("auto.register.schemas", false);
        sr.put("use.latest.version", false);
        avro.configure(sr, false);
        StreamsBuilder builder = new StreamsBuilder();
        Map<String, Schema> schemas = new HashMap<>();
        for (Routes.Route r : routes.routes()) {
            var targets = new ArrayList<RouteProcessor.Target>();
            boolean drops = false;
            for (Routes.Destination d : r.destinations()) {
                String subject = d.to() + "-value";
                if (!schemas.containsKey(subject)) {
                    var metadata = client.getLatestSchemaMetadata(subject);
                    schemas.put(subject, new Schema.Parser().parse(metadata.getSchema()));
                    log.info("subject {} version {} id {}", subject, metadata.getVersion(), metadata.getId());
                }
                try {
                    var target = RouteProcessor.Target.prepare(d, schemas.get(subject));
                    drops |= target.converter().dropsUnknownFields();
                    targets.add(target);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException(r.from() + " -> " + d.to() + ": " + e.getMessage(), e);
                }
            }
            if (drops) log.info("Route {} will drop unknown XML fields for destinations in drop mode", r.from());
            KStream<String, byte[]> in = builder.stream(r.from(), Consumed.with(Serdes.String(), Serdes.ByteArray()));
            var processor = new RouteProcessor(r, targets);
            KStream<String, DeadLetter.Result> converted = in.mapValues(
                    xml -> processor.processBytes(xml, parse, null), Named.as("convert-" + r.from()));
            for (String topic : targets.stream().map(RouteProcessor.Target::topic).distinct().sorted().toList()) {
                KStream<String, DeadLetter.Result> ok = converted.filter((k, v) -> v.error() == null && topic.equals(v.target()));
                // A key taken from the XML replaces the input key. Stateless: selectKey adds no repartition topic.
                if (processor.derivesKeys())
                    ok = ok.selectKey((k, v) -> v.key() == null ? k : v.key(), Named.as("key-" + r.from() + "-" + topic));
                ok.mapValues(DeadLetter.Result::avro).to(topic, Produced.with(Serdes.String(), avro));
            }
            converted.filter((k, v) -> v.error() != null, Named.as("failed-" + r.from()))
                    .processValues(() -> new DeadLetter(routes.applicationId()), Named.as("dlq-headers-" + r.from()))
                    .to(routes.dlqTopic(), Produced.with(Serdes.String(), Serdes.ByteArray()));
        }
        return builder.build();
    }

    static int producerMaxRequestSize() {
        return Integer.parseInt(env("GRAXA_PRODUCER_MAX_REQUEST_SIZE", "1179648"));
    }

    static void checkDlqLimit(String topic, int topicLimit, int producerLimit) {
        if (topicLimit < producerLimit)
            throw new IllegalStateException("DLQ " + topic + " max.message.bytes " + topicLimit
                    + " is below producer max.request.size " + producerLimit);
    }

    /** Kafka client properties from GRAXA_KAFKA_* and GRAXA_KAFKA_CONFIG_FILE (see ClientConfig). */
    static void kafkaConnection(Properties p) {
        kafkaConnection(p, ClientConfig.kafka());
    }

    static void kafkaConnection(Properties p, Map<String, Object> client) {
        ClientConfig.require(client, "bootstrap.servers", ClientConfig.KAFKA_PREFIX);
        log.info("Kafka client {}", ClientConfig.redacted(client));
        p.putAll(client);
    }

    private static String env(String name, String def) {
        String v = System.getenv(name);
        if (v != null && !v.isBlank()) return v;
        if (def != null) return def;
        throw new IllegalStateException("environment variable " + name + " is required");
    }
}
