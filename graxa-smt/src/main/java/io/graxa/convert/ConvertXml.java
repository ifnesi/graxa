package io.graxa.convert;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import io.confluent.connect.avro.AvroData;
import org.apache.avro.Schema;
import org.apache.avro.SchemaNormalization;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.components.Versioned;
import org.apache.kafka.connect.transforms.Transformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * Kafka Connect SMT: converts an XML value (or key) to a structured one with the graxa-convert core.
 * With {@code xsd.file}, the output is a Struct typed by the XSD-derived schema; without it, a
 * schemaless Map. Use {@link Value} or {@link Key}, as with Connect's own transformations.
 */
public abstract class ConvertXml<R extends ConnectRecord<R>> implements Transformation<R>, Versioned {
    public static final String XSD_FILE = "xsd.file";
    public static final String XSD_ROOT = "xsd.root";
    public static final String RECORD_PATH = "record.path";
    public static final String UNKNOWN_FIELDS = "unknown.fields";

    /** Characters (UTF-16 units) of captured unknown fields; the core's outputLimit. */
    static final int OUTPUT_LIMIT = 1_048_576;

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(XSD_FILE, ConfigDef.Type.STRING, null, (name, value) -> {
                        if (value == null) return;
                        if (((String) value).isBlank()) throw new ConfigException(name, value, "must not be empty");
                        try { Path.of((String) value); }
                        catch (InvalidPathException e) { throw new ConfigException(name, value, "not a valid path: " + e.getMessage()); }
                    }, ConfigDef.Importance.HIGH,
                    "Path of the XSD on every worker. Gives typed output; without it, the output is a schemaless map.")
            .define(XSD_ROOT, ConfigDef.Type.STRING, null, ConfigDef.Importance.MEDIUM,
                    "The XSD's root element. Needed when the XSD has several possible roots. Typed mode only.")
            .define(RECORD_PATH, ConfigDef.Type.STRING, "", (name, value) -> {
                        if (value == null || !Routes.validPointer((String) value)) throw new ConfigException(name, value, "not a valid JSON Pointer");
                    }, ConfigDef.Importance.MEDIUM,
                    "JSON Pointer to the record, relative to the contents of the document root.")
            .define(UNKNOWN_FIELDS, ConfigDef.Type.STRING, "drop", (name, value) -> {
                        if (value == null || !Routes.validMode((String) value)) throw new ConfigException(name, value, "must be drop, strict or capture:<field>");
                    }, ConfigDef.Importance.LOW,
                    "Elements the XSD doesn't declare: drop, strict or capture:<field>. Typed mode only.");

    private static final Logger log = LoggerFactory.getLogger(ConvertXml.class);
    private static final String VERSION = loadVersion();

    /** Typed mode: built once per configure(). */
    record Typed(String root, XmlToAvro converter, org.apache.kafka.connect.data.Schema schema, AvroData avroData) {}

    private Typed typed;
    private String recordPath;
    private JsonPointer recordPointer;

    @Override
    public void configure(Map<String, ?> props) {
        close();
        var config = new AbstractConfig(CONFIG_DEF, props, false);
        String xsd = config.getString(XSD_FILE);
        recordPath = config.getString(RECORD_PATH);
        recordPointer = JsonPointer.compile(recordPath);
        List<String> lines = new ArrayList<>();
        if (xsd == null) {
            // Present in the connector's config, not merely defaulted.
            for (String typedOnly : List.of(XSD_ROOT, UNKNOWN_FIELDS))
                if (props.containsKey(typedOnly))
                    throw new ConfigException(typedOnly, props.get(typedOnly), "applies only with " + XSD_FILE);
            lines.add("schemaless mode, " + RECORD_PATH + " '" + recordPath + "'");
        } else {
            typed = typed(Path.of(xsd), config.getString(XSD_ROOT), config.getString(UNKNOWN_FIELDS), lines);
        }
        lines.forEach(line -> log.info("{}", line));
    }

    private Typed typed(Path xsd, String root, String mode, List<String> lines) {
        // The same fixed choices as suggest-schema --xsd --required-from-xsd (arrays for wildcards).
        var inference = new SchemaInference(false, false, Set.of(), mode, Set.of(), Set.of(), true);
        String documentRoot;
        Schema avro;
        XmlToAvro converter;
        try {
            documentRoot = SuggestSchema.declareXsd(inference, xsd, true, root, recordPointer);
            lines.addAll(inference.report);   // only the XSD's lines so far
            avro = new Schema.Parser().parse(inference.suggest(null, null).toString());
            converter = new XmlToAvro(avro, recordPath, inference.rename, mode, false, OUTPUT_LIMIT);
        } catch (IllegalArgumentException e) {
            throw new ConfigException(settingNames(e.getMessage()));
        }
        var avroData = new AvroData(16);
        lines.addFirst("typed mode, root " + documentRoot + ", " + RECORD_PATH + " '" + recordPath + "', "
                + UNKNOWN_FIELDS + " " + mode + ", record " + avro.getFullName()
                + ", schema fingerprint " + String.format("%016x", SchemaNormalization.parsingFingerprint64(avro)));
        return new Typed(documentRoot, converter, avroData.toConnectSchema(avro), avroData);
    }

    /** The core speaks in suggest-schema's options; the connector config uses these settings. */
    private static String settingNames(String message) {
        return message.replace("--xsd ", XSD_FILE + " ").replace("--root", XSD_ROOT).replace("--record-path", RECORD_PATH);
    }

    /**
     * Converts the operating side (value or key); a null passes through. Everything else in the record
     * is unchanged. A failure throws DataException("REASON: message"), for Connect's errors.* handling.
     */
    @Override
    public R apply(R record) {
        Object input = operatingValue(record);
        if (input == null) return record;
        try {
            XmlToAvro.Document document = XmlToAvro.parse(xml(input));
            if (typed == null) return newRecord(record, null, schemaless(document.recordAt(recordPointer), recordPointer));
            if (!typed.root().equals(document.root()))
                throw new ConversionException(ConversionException.Reason.SHAPE_INVALID,
                        "expected root <" + typed.root() + ">, found <" + document.root() + ">");
            GenericRecord avro = typed.converter().convert(document);
            SchemaAndValue connect = typed.avroData().toConnectData(avro.getSchema(), avro);
            return newRecord(record, connect.schema(), connect.value());
        } catch (ConversionException e) {
            throw new DataException(e.reason() + ": " + e.getMessage(), e);
        }
    }

    /**
     * Schemaless mode (plan section 4.6): the selected node of the core's tree, which must be an object,
     * as Map/List/String/null; element text (Jackson's key "") becomes "#text". Deliberately lossy.
     */
    private static Map<String, Object> schemaless(JsonNode node, JsonPointer path) {
        if (!node.isObject())
            throw new ConversionException(ConversionException.Reason.SHAPE_INVALID,
                    "expected an element with fields at recordPath " + path + ", found " + (node.isArray() ? "a repeated element" : "a value without fields"));
        return object(node);
    }

    private static Map<String, Object> object(JsonNode node) {
        var map = new LinkedHashMap<String, Object>();
        node.properties().forEach(field -> map.put(field.getKey().isEmpty() ? "#text" : field.getKey(), plain(field.getValue())));
        return map;
    }

    private static Object plain(JsonNode node) {
        if (node.isObject()) return object(node);
        if (node.isArray()) {
            var list = new ArrayList<>(node.size());
            node.forEach(item -> list.add(plain(item)));
            return list;
        }
        return node.isNull() ? null : node.asText();
    }

    /** The XML text of a String, byte[] or ByteBuffer, whatever its Connect schema says. */
    private static String xml(Object input) {
        if (input instanceof String text) return text;
        if (input instanceof byte[] bytes) return XmlToAvro.decode(bytes);
        if (input instanceof ByteBuffer buffer) {
            // A copy of the remaining bytes: the caller's buffer, position and array stay untouched.
            var bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return XmlToAvro.decode(bytes);
        }
        throw new ConversionException(ConversionException.Reason.SHAPE_INVALID,
                "expected XML as String, byte[] or ByteBuffer, found " + input.getClass().getName());
    }

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    @Override
    public void close() {
        typed = null;
    }

    @Override
    public String version() {
        return VERSION;
    }

    /** Typed-mode state, or null in schemaless mode. */
    Typed typed() { return typed; }

    private static String loadVersion() {
        try (InputStream in = ConvertXml.class.getResourceAsStream("graxa-smt.properties")) {
            var properties = new Properties();
            if (in != null) properties.load(in);
            return properties.getProperty("version", "unknown");
        } catch (IOException e) {
            return "unknown";
        }
    }

    /** Reads the operating side of the record. */
    protected abstract Object operatingValue(R record);

    /** A copy of the record with the operating side replaced; everything else unchanged. */
    protected abstract R newRecord(R record, org.apache.kafka.connect.data.Schema schema, Object value);

    /** Converts the record's value. */
    public static final class Value<R extends ConnectRecord<R>> extends ConvertXml<R> {
        @Override protected Object operatingValue(R record) { return record.value(); }

        @Override protected R newRecord(R record, org.apache.kafka.connect.data.Schema schema, Object value) {
            return record.newRecord(record.topic(), record.kafkaPartition(), record.keySchema(), record.key(),
                    schema, value, record.timestamp());
        }
    }

    /** Converts the record's key. */
    public static final class Key<R extends ConnectRecord<R>> extends ConvertXml<R> {
        @Override protected Object operatingValue(R record) { return record.key(); }

        @Override protected R newRecord(R record, org.apache.kafka.connect.data.Schema schema, Object value) {
            return record.newRecord(record.topic(), record.kafkaPartition(), schema, value,
                    record.valueSchema(), record.value(), record.timestamp());
        }
    }
}
