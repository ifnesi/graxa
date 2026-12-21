package io.graxa.convert;

import com.fasterxml.jackson.core.JsonPointer;
import org.apache.avro.Schema;

import java.util.List;
import java.util.Set;
import java.util.function.Function;

/** The same prepared converters and message decision for Kafka Streams and offline runs. */
final class RouteProcessor {
    /**
     * avro and target on success, error on failure (target: where it was going, if known).
     * key: the output key taken from the XML, or null to keep the input key.
     * value: the serialized Avro record, once checked against the target's size limit (App.Convert).
     */
    record Result(org.apache.avro.generic.GenericRecord avro, String target, ConversionException error, String key,
                  byte[] value) {
        static Result failed(String target, ConversionException error) { return new Result(null, target, error, null, null); }
    }

    private static final int MESSAGE_LIMIT = 1024;

    /** The error's detail, at most 1,024 UTF-8 bytes (dry runs report it beside the reason). */
    static String message(ConversionException error) {
        byte[] bytes = error.detail().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        if (bytes.length <= MESSAGE_LIMIT) return error.detail();
        int limit = MESSAGE_LIMIT;
        while (limit > 0 && (bytes[limit] & 0xc0) == 0x80) limit--;
        return new String(bytes, 0, limit, java.nio.charset.StandardCharsets.UTF_8);
    }

    record Target(String topic, XmlToAvro converter, Key key) {
        Target(String topic, XmlToAvro converter) { this(topic, converter, null); }

        static Target prepare(Routes.Destination d, Schema schema) {
            return prepare(d, schema, App.producerMaxRequestSize());
        }

        /** outputLimit bounds the unknown fields kept in memory; nothing larger could be written anyway. */
        static Target prepare(Routes.Destination d, Schema schema, int outputLimit) {
            return new Target(d.to(), new XmlToAvro(schema, d.recordPath(), d.rename(), d.unknownFields(),
                    !Boolean.FALSE.equals(d.emptyAsNull()), outputLimit), Key.of(d.key(), d.keySeparator()));
        }
    }

    /** The output key from XML values; null means the input key, unchanged. */
    record Key(List<JsonPointer> pointers, String separator) {
        static final String DEFAULT_SEPARATOR = ":";

        static Key of(List<String> key, String separator) {
            if (key == null || key.equals(List.of(Routes.INPUT_KEY))) return null;
            return new Key(key.stream().map(JsonPointer::compile).toList(),
                    separator == null ? DEFAULT_SEPARATOR : separator);
        }

        String extract(XmlToAvro.Document document) {
            var parts = new java.util.ArrayList<String>(pointers.size());
            for (var pointer : pointers)
                parts.add(document.scalar(pointer, "key", ConversionException.Reason.KEY_MISSING,
                        ConversionException.Reason.KEY_REPEATED));
            return String.join(separator, parts);
        }
    }

    /** Optional per-file details. Live processing does not allocate a trace. */
    static final class Trace {
        String selector;
        Integer index;
        Set<String> unknown = Set.of();
        String captureField;
        String key;
    }

    private final boolean direct;
    private final Routing routing;
    private final List<Target> targets;

    RouteProcessor(Routes.Route route, List<Target> targets) {
        this.direct = route.cases() == null;
        this.routing = route.routing();
        this.targets = List.copyOf(targets);
    }

    /** True if any destination of the route derives its key from the XML. */
    boolean derivesKeys() { return targets.stream().anyMatch(t -> t.key() != null); }

    Result process(String xml, Function<String, XmlToAvro.Document> parse, Trace trace) {
        return processBytes(xml == null ? null : xml.getBytes(java.nio.charset.StandardCharsets.UTF_8), parse, trace);
    }

    Result processBytes(byte[] original, Function<String, XmlToAvro.Document> parse, Trace trace) {
        Target target = direct ? targets.getFirst() : null;
        try {
            var document = parse.apply(XmlToAvro.decode(original));
            if (!direct) {
                int index = routing.select(document, trace == null ? null : value -> trace.selector = value).index();
                if (trace != null) trace.index = index;
                target = targets.get(index);
            }
            if (trace != null) trace.captureField = target.converter().captureField();
            var record = target.converter().convert(document, trace == null ? null : paths -> trace.unknown = paths);
            String key = target.key() == null ? null : target.key().extract(document);
            if (trace != null) trace.key = key;
            return new Result(record, target.topic(), null, key, null);
        } catch (ConversionException e) {
            return Result.failed(target == null ? null : target.topic(), e);
        } catch (RuntimeException | StackOverflowError e) {
            // One message must never stop the stream: anything unexpected goes to the DLQ too.
            var error = new ConversionException(ConversionException.Reason.VALUE_INVALID,
                    "Conversion failed: " + e);
            error.initCause(e);
            return Result.failed(target == null ? null : target.topic(), error);
        }
    }
}
