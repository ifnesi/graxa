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
import java.util.function.ToIntFunction;
import java.nio.charset.StandardCharsets;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;

/**
 * graxa-convert: one Kafka Streams topology built from routes.yaml. Per route:
 *   from (UTF-8 XML bytes) → convert with the subject's latest schema → to (Avro)
 *                     ↘ not convertible → DLQ topic (original XML, unchanged)
 * Stateless: no state stores, no repartition topics.
 *
 * Configuration (environment):
 *   GRAXA_ROUTES_FILE (default /config/routes.yaml), GRAXA_STATE_FILE (default /tmp/graxa-state, read by the probes),
 *   GRAXA_PROCESSING_GUARANTEE (default exactly_once_v2),
 *   GRAXA_PRODUCER_MAX_REQUEST_SIZE, GRAXA_REPLICATION_FACTOR,
 *   Kafka: GRAXA_KAFKA_* / GRAXA_KAFKA_CONFIG_FILE, Schema Registry: GRAXA_SR_* / GRAXA_SR_CONFIG_FILE
 */
public final class App {

    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws Exception {
        Path stateFile = Path.of(env("GRAXA_STATE_FILE", "/tmp/graxa-state"));
        publishState(stateFile, KafkaStreams.State.CREATED);
        Routes routes = Routes.load(env("GRAXA_ROUTES_FILE", "/config/routes.yaml"));

        Map<String, Object> sr = new HashMap<>(ClientConfig.schemaRegistry());
        String url = ClientConfig.require(sr, "schema.registry.url", ClientConfig.SR_PREFIX);
        log.info("Schema Registry client {}", ClientConfig.redacted(sr));
        // Schemas are managed outside the app; never register from the app.
        SchemaRegistryClient client = new CachedSchemaRegistryClient(url, 100, sr, Map.of());

        int limit = producerMaxRequestSize();
        Properties p = streamSettings(routes.applicationId(), System.getenv("GRAXA_PROCESSING_GUARANTEE"), limit,
                Integer.parseInt(env("GRAXA_REPLICATION_FACTOR", "-1")));
        kafkaConnection(p);
        Map<String, Integer> limits = new HashMap<>();
        try (Admin admin = Admin.create(p)) {
            var dlq = new ConfigResource(ConfigResource.Type.TOPIC, routes.dlqTopic());
            var config = admin.describeConfigs(java.util.List.of(dlq)).all().get().get(dlq);
            checkDlqLimit(dlq.name(), Integer.parseInt(config.get(TopicConfig.MAX_MESSAGE_BYTES_CONFIG).value()), limit,
                    routes.copyRecord());
            for (var d : routes.routes().stream().flatMap(r -> r.destinations().stream()).toList())
                limits.computeIfAbsent(d.to(), topic -> outputLimit(admin, topic, limit));
        }
        Topology topology = topology(routes, client, sr, XmlToAvro::parse, new GenericAvroSerde(client),
                topic -> limits.getOrDefault(topic, limit));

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

    /**
     * The most bytes one record may have on a destination: the producer's limit, or the topic's if lower.
     * Without permission to read the topic's config, the producer's limit is used (and a lower topic limit
     * then fails the send, stopping the app, rather than losing the message).
     */
    static int outputLimit(Admin admin, String topic, int producerLimit) {
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        try {
            var config = admin.describeConfigs(java.util.List.of(resource)).all().get().get(resource);
            return Math.min(producerLimit, Integer.parseInt(config.get(TopicConfig.MAX_MESSAGE_BYTES_CONFIG).value()));
        } catch (Exception e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            log.warn("Cannot read max.message.bytes of {} ({}); using max.request.size {}", topic, e.getMessage(), producerLimit);
            return producerLimit;
        }
    }

    static Topology topology(Routes routes, SchemaRegistryClient client, Map<String, Object> config,
                             Function<String, XmlToAvro.Document> parse) throws Exception {
        return topology(routes, client, config, parse, new GenericAvroSerde(client));
    }

    static Topology topology(Routes routes, SchemaRegistryClient client, Map<String, Object> config,
                             Function<String, XmlToAvro.Document> parse, GenericAvroSerde avro) throws Exception {
        int limit = producerMaxRequestSize();
        return topology(routes, client, config, parse, avro, topic -> limit);
    }

    static Topology topology(Routes routes, SchemaRegistryClient client, Map<String, Object> config,
                             Function<String, XmlToAvro.Document> parse, GenericAvroSerde avro,
                             ToIntFunction<String> limits) throws Exception {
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
                    var target = RouteProcessor.Target.prepare(d, schemas.get(subject), limits.applyAsInt(d.to()));
                    drops |= target.converter().dropsUnknownFields();
                    targets.add(target);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException(r.from() + " -> " + d.to() + ": " + e.getMessage(), e);
                }
            }
            if (drops) log.info("Route {} will drop unknown XML fields for destinations in drop mode", r.from());
            // Keys are bytes: an input key is passed on exactly as it arrived, whatever its encoding.
            KStream<byte[], byte[]> in = builder.stream(r.from(), Consumed.with(Serdes.ByteArray(), Serdes.ByteArray()));
            var processor = new RouteProcessor(r, targets);
            KStream<byte[], DeadLetter.Result> converted = in.processValues(
                    () -> new Convert(processor, parse, avro.serializer(), limits), Named.as("convert-" + r.from()));
            for (String topic : targets.stream().map(RouteProcessor.Target::topic).distinct().sorted().toList()) {
                KStream<byte[], DeadLetter.Result> ok = converted.filter((k, v) -> v.error() == null && topic.equals(v.target()));
                // A key taken from the XML replaces the input key. Stateless: selectKey adds no repartition topic.
                if (processor.derivesKeys())
                    ok = ok.selectKey((k, v) -> v.key() == null ? k : v.key().getBytes(StandardCharsets.UTF_8),
                            Named.as("key-" + r.from() + "-" + topic));
                ok.mapValues(DeadLetter.Result::value).to(topic, Produced.with(Serdes.ByteArray(), Serdes.ByteArray()));
            }
            converted.filter((k, v) -> v.error() != null, Named.as("failed-" + r.from()))
                    .process(() -> new DeadLetter(routes.applicationId(), routes.copyRecord()), Named.as("dlq-headers-" + r.from()))
                    .to(routes.dlqTopic(), Produced.with(Serdes.ByteArray(), Serdes.ByteArray()));
        }
        return builder.build();
    }

    /**
     * Converts, then serializes the Avro record here rather than in the sink, so a record too large for its
     * destination goes to the DLQ (OUTPUT_TOO_LARGE) instead of failing the send and stopping the stream.
     * Serializer errors (Schema Registry unreachable) still stop the app: they are not the message's fault.
     */
    static final class Convert implements FixedKeyProcessor<byte[], byte[], DeadLetter.Result> {
        /** Room for the record batch and record framing around key, value and headers. */
        static final int OVERHEAD = 128;
        private final RouteProcessor processor;
        private final Function<String, XmlToAvro.Document> parse;
        private final Serializer<GenericRecord> serializer;
        private final ToIntFunction<String> limits;
        private FixedKeyProcessorContext<byte[], DeadLetter.Result> context;

        Convert(RouteProcessor processor, Function<String, XmlToAvro.Document> parse,
                Serializer<GenericRecord> serializer, ToIntFunction<String> limits) {
            this.processor = processor;
            this.parse = parse;
            this.serializer = serializer;
            this.limits = limits;
        }

        @Override public void init(FixedKeyProcessorContext<byte[], DeadLetter.Result> context) { this.context = context; }

        @Override
        public void process(FixedKeyRecord<byte[], byte[]> record) {
            DeadLetter.Result result = processor.processBytes(record.value(), parse, null);
            if (result.error() == null) {
                byte[] value = serializer.serialize(result.target(), record.headers(), result.avro());
                byte[] key = result.key() != null ? result.key().getBytes(StandardCharsets.UTF_8) : record.key();
                long size = size(key, value, record.headers());
                int limit = limits.applyAsInt(result.target());
                result = size > limit
                        ? new DeadLetter.Result(null, result.target(), record.value(), new ConversionException(
                                ConversionException.Reason.OUTPUT_TOO_LARGE, "Avro record of " + size
                                + " bytes exceeds the " + limit + " bytes " + result.target() + " accepts"))
                        : new DeadLetter.Result(result.avro(), result.target(), null, null, result.key(), value);
            }
            context.forward(record.withValue(result));
        }

        static long size(byte[] key, byte[] value, Headers headers) {
            long size = OVERHEAD + (key == null ? 0 : key.length) + (value == null ? 0 : value.length);
            for (Header h : headers)
                size += 10 + h.key().getBytes(StandardCharsets.UTF_8).length + (h.value() == null ? 0 : h.value().length);
            return size;
        }
    }

    static int producerMaxRequestSize() {
        return Integer.parseInt(env("GRAXA_PRODUCER_MAX_REQUEST_SIZE", "1179648"));
    }

    /**
     * A DLQ record must always fit. A copy can be as large as any record the producer sends, so the
     * DLQ must take max.request.size; a record of headers only takes at most
     * {@link DeadLetter#HEADER_ONLY_MAX} bytes, which both limits must allow.
     */
    static void checkDlqLimit(String topic, int topicLimit, int producerLimit, boolean copyRecord) {
        if (copyRecord) {
            if (topicLimit < producerLimit)
                throw new IllegalStateException("DLQ " + topic + " max.message.bytes " + topicLimit
                        + " is below producer max.request.size " + producerLimit + " (dlqCopyRecord: true)");
            return;
        }
        int need = DeadLetter.HEADER_ONLY_MAX;
        if (topicLimit < need)
            throw new IllegalStateException("DLQ " + topic + " max.message.bytes " + topicLimit
                    + " is below the " + need + " bytes a DLQ record of headers only can take");
        if (producerLimit < need)
            throw new IllegalStateException("Producer max.request.size " + producerLimit
                    + " is below the " + need + " bytes a DLQ record of headers only can take");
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
