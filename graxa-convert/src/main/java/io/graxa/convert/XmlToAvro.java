package io.graxa.convert;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.StringReader;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.regex.Pattern;

import static io.graxa.convert.ConversionException.Reason.*;

/**
 * Converts one XML document to an Avro GenericRecord, driven by the Avro schema:
 * each Avro field takes the XML child element or attribute with the same name (or the
 * name given in {@code rename}). Nested records, arrays (repeated elements), maps,
 * enums, nullable unions and the primitive types are supported; values are parsed from
 * the element text. Missing fields take their Avro default, or null if nullable,
 * otherwise the message is rejected (and goes to the DLQ).
 */
public final class XmlToAvro {

    private static final String TEXT = "#text";
    static final Pattern INTEGER = Pattern.compile("[+-]?[0-9]+");
    static final Pattern DECIMAL = Pattern.compile("[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?");
    private static final XmlMapper XML = new XmlMapper();
    /**
     * Deeper XML goes to the DLQ (XML_MALFORMED). Real schemas nest far less. It bounds recursion, and keeps
     * schemas suggested from such samples within Jackson's and Avro's JSON nesting limit (1,000).
     */
    static final int MAX_DEPTH = 200;
    static {
        var factory = XML.getFactory().getXMLInputFactory();
        factory.setProperty(org.codehaus.stax2.XMLInputFactory2.P_LAZY_PARSING, false);
        factory.setProperty(com.ctc.wstx.api.WstxInputProperties.P_MAX_ELEMENT_DEPTH, MAX_DEPTH);
    }

    private static final Logger log = LoggerFactory.getLogger(XmlToAvro.class);
    private final String capture;
    private final boolean strict;
    private final boolean emptyAsNull;
    private final Schema schema;
    private final JsonPointer recordPath;
    private final Map<String, String> rename;
    private final int outputLimit;

    public XmlToAvro(Schema schema, String recordPath, Map<String, String> rename) {
        this(schema, recordPath, rename, null);
    }

    public XmlToAvro(Schema schema, String recordPath, Map<String, String> rename, String unknownFields) {
        this(schema, recordPath, rename, unknownFields, true);
    }

    public XmlToAvro(Schema schema, String recordPath, Map<String, String> rename, String unknownFields, boolean emptyAsNull) {
        this(schema, recordPath, rename, unknownFields, emptyAsNull, Integer.MAX_VALUE);
    }

    /** outputLimit: the most bytes of unknown fields worth collecting (the output could not be written beyond it). */
    XmlToAvro(Schema schema, String recordPath, Map<String, String> rename, String unknownFields, boolean emptyAsNull,
              int outputLimit) {
        this.emptyAsNull = emptyAsNull;
        this.outputLimit = outputLimit;
        if (!Routes.validMode(unknownFields)) throw new IllegalArgumentException("invalid unknown-fields mode: " + unknownFields);
        strict = "strict".equals(unknownFields);
        capture = unknownFields != null && unknownFields.startsWith("capture:") ? unknownFields.substring(8) : null;
        // Avro schema properties remain mutable, including those of nested fields.
        this.schema = new Schema.Parser().parse(schema.toString());
        this.recordPath = JsonPointer.compile(recordPath == null ? "" : recordPath);
        this.rename = rename == null ? Map.of() : Routes.snapshot(rename);
        validateSchema(this.schema, this.rename, unknownFields, msg -> { throw new IllegalArgumentException(msg); });
    }

    static void validateSchema(Schema schema, Map<String, String> rename, String mode, Consumer<String> error) {
        if (schema.getType() != Schema.Type.RECORD) {
            error.accept("schema must be a record: " + schema.getFullName());
            return;
        }
        if (mode != null && mode.startsWith("capture:")) {
            String name = mode.substring(8);
            Schema.Field field = schema.getField(name);
            if (field == null || !captureMap(field)) {
                var maps = schema.getFields().stream().filter(XmlToAvro::captureMap).map(Schema.Field::name).toList();
                String message = field == null ? "unknown-fields capture field missing: " + name
                        : "unknown-fields capture field " + name + " must be a map<string> or nullable map<string>";
                error.accept(message + FieldHints.suggest(name, maps));
            }
        }
        Set<String> fields = new HashSet<>();
        check(schema, schema.getName(), new HashSet<>(), fields, rename, error);
        for (var entry : rename.entrySet()) {
            String key = entry.getKey();
            if (!fields.contains(key)) error.accept("unknown rename field: " + key + FieldHints.suggest(key, fields));
            String xmlName = entry.getValue();
            if (xmlName == null || xmlName.isBlank() || !xmlName.equals(xmlName.trim()))
                error.accept("rename " + key + ": XML name must be non-blank, without spaces around it");
            else if (xmlName.contains("#") && !TEXT.equals(xmlName))
                error.accept("rename " + key + ": only #text is supported as a reserved XML name");
        }
    }

    private static boolean captureMap(Schema.Field field) {
        Schema type = field.schema();
        if (type.getType() == Schema.Type.UNION && type.getTypes().size() == 2
                && nullable(type))
            type = type.getTypes().getFirst().getType() == Schema.Type.NULL
                    ? type.getTypes().getLast() : type.getTypes().getFirst();
        return type.getType() == Schema.Type.MAP && type.getValueType().getType() == Schema.Type.STRING;
    }

    private static boolean scalar(Schema type) {
        return switch (type.getType()) {
            case RECORD, ARRAY, MAP -> false;
            case UNION -> type.getTypes().stream().allMatch(XmlToAvro::scalar);
            default -> true;
        };
    }

    private static void check(Schema s, String path, Set<String> records, Set<String> fields,
                              Map<String, String> rename, Consumer<String> error) {
        String problem = Logical.problem(s);
        if (problem != null) error.accept(path + ": " + problem);
        switch (s.getType()) {
            case RECORD -> {
                if (!records.add(s.getFullName())) return;
                for (Schema.Field f : s.getFields()) {
                    fields.add(f.name());
                    if (TEXT.equals(rename.get(f.name())) && !scalar(f.schema()))
                        error.accept(path + "." + f.name() + ": #text requires a scalar field");
                    check(f.schema(), path + "." + f.name(), records, fields, rename, error);
                }
            }
            case ARRAY -> check(s.getElementType(), path + "[]", records, fields, rename, error);
            case MAP -> check(s.getValueType(), path + "{}", records, fields, rename, error);
            case UNION -> s.getTypes().forEach(branch -> check(branch, path, records, fields, rename, error));
        }
    }

    String captureField() { return capture; }

    boolean dropsUnknownFields() { return capture == null && !strict; }

    record Document(String root, JsonNode tree, XmlContent.Node content) {
        JsonNode recordAt(JsonPointer path) {
            JsonNode node = tree.at(path);
            if (node.isMissingNode()) throw new ConversionException(RECORD_PATH_NOT_FOUND, "recordPath " + path + " not found");
            return node;
        }

        String selector(JsonPointer pointer) {
            if (pointer == null) return root;
            return scalar(pointer, "selector", SELECTOR_MISSING, SELECTOR_REPEATED);
        }

        /** One trimmed, nonblank scalar at the pointer: an attribute, or an element's own text. */
        String scalar(JsonPointer pointer, String what,
                      ConversionException.Reason missing, ConversionException.Reason repeated) {
            JsonNode n = tree;
            for (JsonPointer p = pointer; !p.matches(); p = p.tail()) {
                if (n.isArray()) throw new ConversionException(repeated, "repeated " + what + " " + pointer);
                n = n.path(p.getMatchingProperty());
            }
            if (n.isArray()) throw new ConversionException(repeated, "repeated " + what + " " + pointer);
            if (n.isObject() && n.has("")) n = n.get("");
            if (n.isObject()) throw new ConversionException(SHAPE_INVALID, "expected scalar " + what + " " + pointer);
            if (n.isMissingNode() || n.isNull() || n.asText().isBlank())
                throw new ConversionException(missing, "missing " + what + " " + pointer);
            return n.asText().trim();
        }
    }

    static String decode(byte[] value) {
        if (value == null) return null;
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value)).toString();
        } catch (CharacterCodingException e) {
            throw new ConversionException(XML_MALFORMED, "Invalid UTF-8 byte sequence in XML input");
        }
    }

    static Document parse(String xml) {
        if (xml == null) throw new ConversionException(XML_MALFORMED, "null XML");
        try {
            if (xml.startsWith("\uFEFF")) xml = xml.substring(1);
            var reader = XML.getFactory().getXMLInputFactory().createXMLStreamReader(new StringReader(xml));
            String encoding = reader.getCharacterEncodingScheme();
            if (encoding != null && !encoding.equalsIgnoreCase("UTF-8") && !encoding.equalsIgnoreCase("UTF8"))
                throw new ConversionException(XML_MALFORMED, "Expected UTF-8 XML, declaration specifies " + preview(encoding));
            while (!reader.isStartElement()) reader.next();
            String root = reader.getLocalName();
            var content = new XmlContent(reader);
            try (var parser = XML.getFactory().createParser(content)) {
                JsonNode tree = XML.readTree(parser);
                // Consume the tail too, so a second root or trailing garbage is rejected.
                while (reader.hasNext()) reader.next();
                return new Document(root, tree, content.root);
            }
        } catch (ConversionException e) {
            throw e;
        } catch (IOException | javax.xml.stream.XMLStreamException | RuntimeException e) {
            throw new ConversionException(XML_MALFORMED, "XML parsing failed: " + e);
        }
    }

    public GenericRecord convert(String xml) { return convert(parse(xml)); }

    GenericRecord convert(Document document) {
        return convert(document, null);
    }

    private record Reads(XmlContent.Node root, List<String> keys) {
        boolean attributesOnly(JsonNode node, String key) {
            return node.isObject() && !node.has("") && root.at(JsonPointer.compile(key)).attributesOnly();
        }
    }

    GenericRecord convert(Document document, Consumer<Set<String>> observed) {
        JsonNode node = document.recordAt(recordPath);
        if (node.isArray()) throw new ConversionException(SHAPE_INVALID, schema.getName() + ": expected an element with children");
        // Keep a per-message log so a failed union branch can roll back its reads.
        var consumed = new Reads(document.content().at(recordPath), new ArrayList<>());
        GenericRecord result = record(schema, node, schema.getName(), "", consumed);
        if (observed == null && dropsUnknownFields() && !log.isDebugEnabled()) return result;
        Map<String, String> extras = new TreeMap<>();
        // Each captured path repeats its ancestors, so a small, deep XML can expand enormously: stop at the limit.
        boolean complete = consumed.root.collect("", "", new HashSet<>(consumed.keys), extras, new long[]{outputLimit});
        if (observed != null) observed.accept(extras.keySet());
        // Incomplete means at least one unknown value did not even fit: strict must reject it too.
        if (strict && (!extras.isEmpty() || !complete))
            throw new ConversionException(UNKNOWN_FIELDS, message(extras.keySet(), complete));
        if (capture != null && !complete) throw new ConversionException(OUTPUT_TOO_LARGE,
                "Unknown fields for " + capture + " exceed " + outputLimit + " bytes");
        if (capture != null) result.put(capture, extras);
        else if (!strict) log.debug("{} dropped {} unknown fields", schema.getFullName(), extras.size());
        return result;
    }

    private static String message(Set<String> paths, boolean complete) {
        if (!complete) return paths.isEmpty() ? "Unknown fields: larger than the output limit"
                : "Unknown fields: too many to list, starting with " + message(paths, true).substring(16);
        StringBuilder result = new StringBuilder("Unknown fields: ");
        int remaining = paths.size();
        for (String path : paths) {
            String entry = (remaining == paths.size() ? "" : ", ") + path;
            String suffix = remaining == 1 ? "" : " … and " + (remaining - 1) + " more";
            if ((result.toString() + entry + suffix).getBytes(StandardCharsets.UTF_8).length > 1024)
                return result + " … and " + remaining + " more";
            result.append(entry);
            remaining--;
        }
        return result.toString();
    }

    static String preview(String t) {
        return t.codePointCount(0, t.length()) <= 100 ? t : t.substring(0, t.offsetByCodePoints(0, 100)) + "…";
    }

    private Object value(Schema s, JsonNode n, String path, String key, Reads consumed) {
        if (n.isNull()) {
            if (nullable(s)) return null;
            throw new ConversionException(VALUE_INVALID, path + ": null is not permitted");
        }
        switch (s.getType()) {
            case RECORD: return record(s, n, path, key, consumed);
            case UNION: return union(s, n, path, key, consumed);
            case ARRAY: {
                List<Object> list = new ArrayList<>();
                if (n.isMissingNode()) return list;
                if (n.isArray()) {
                    for (JsonNode e : n)
                        list.add(value(s.getElementType(), e, path + "[]", key + "/" + list.size(), consumed));
                } else list.add(value(s.getElementType(), n, path + "[]", key, consumed));   // a single repeated element
                return list;
            }
            case MAP: {
                Map<String, Object> m = new HashMap<>();
                if (n.isTextual() && n.asText().isEmpty()) {
                    consumed.keys.add(key);
                    return m;
                }
                if (!n.isObject()) throw new ConversionException(SHAPE_INVALID, path + ": expected map element");
                // Text next to attributes/children (Jackson's "" key) is not a map entry.
                if (n.has("")) throw new ConversionException(SHAPE_INVALID, path + ": expected map entries without text");
                n.properties().forEach(e -> m.put(e.getKey(), value(s.getValueType(), e.getValue(),
                        path + "." + preview(e.getKey()), key + "/" + e.getKey(), consumed)));
                return m;
            }
            default: {
                consumed.keys.add(key);
                if (consumed.attributesOnly(n, key)) n = XML.getNodeFactory().textNode("");
            }
        }
        if (s.getLogicalType() != null) return Logical.convert(s, text(n, path), path);
        switch (s.getType()) {
            case ENUM: {
                String t = text(n, path).trim();
                if (!s.hasEnumSymbol(t)) throw new ConversionException(VALUE_INVALID, path + ": \"" + preview(t) + "\" is not one of " + s.getEnumSymbols());
                return new GenericData.EnumSymbol(s, t);
            }
            case STRING: return text(n, path);
            case INT: return number(path, "int", text(n, path), Integer::valueOf);
            case LONG: return number(path, "long", text(n, path), Long::valueOf);
            case FLOAT: return number(path, "float", text(n, path), Float::valueOf);
            case DOUBLE: return number(path, "double", text(n, path), Double::valueOf);
            case BOOLEAN: {
                String t = text(n, path).trim().toLowerCase();
                if (t.equals("true") || t.equals("1")) return true;
                if (t.equals("false") || t.equals("0")) return false;
                throw new ConversionException(VALUE_INVALID, path + ": not a boolean (true/false/1/0): \"" + preview(t) + "\"");
            }
            case BYTES: return ByteBuffer.wrap(text(n, path).getBytes(StandardCharsets.UTF_8));
            case NULL: return null;
            default: throw new IllegalStateException(path + ": unsupported Avro type " + s.getType());
        }
    }

    private GenericRecord record(Schema s, JsonNode n, String path, String key, Reads consumed) {
        // Jackson represents a text-only element as a scalar and stores text beside attributes under "".
        boolean textRecord = n != null && n.isTextual() && ((key.isEmpty() && !dropsUnknownFields())
                || s.getFields().stream().anyMatch(f -> TEXT.equals(rename.get(f.name()))));
        // An empty element (<detail/>) is a record whose fields are all absent, not a text value.
        boolean empty = !textRecord && n != null && n.isTextual() && n.asText().isEmpty();
        if (!textRecord && !empty && (n == null || !n.isObject()))
            throw new ConversionException(SHAPE_INVALID, path + ": expected an element with children");
        if (empty) consumed.keys.add(key);
        GenericRecord r = new GenericData.Record(s);
        for (Schema.Field f : s.getFields()) {
            if (key.isEmpty() && f.name().equals(capture)) continue;
            String xmlName = rename.getOrDefault(f.name(), f.name());
            String p = path + "." + f.name();
            boolean ownText = TEXT.equals(xmlName);
            JsonNode child = ownText ? (n.isTextual() ? n : n.get("")) : n.get(xmlName);
            if (ownText && child != null && !child.isValueNode())
                throw new ConversionException(SHAPE_INVALID, p + ": mixed text and elements");
            if (child == null) {
                if (f.hasDefaultValue()) r.put(f.name(), GenericData.get().getDefaultValue(f));
                else if (nullable(f.schema())) r.put(f.name(), null);
                else throw new ConversionException(FIELD_MISSING, p + ": missing (element/attribute '" + xmlName + "')");
            } else {
                r.put(f.name(), value(f.schema(), child, p, ownText ? key : key + "/" + xmlName, consumed));
            }
        }
        return r;
    }

    private Object union(Schema s, JsonNode n, String path, String key, Reads consumed) {
        if (nullable(s)) {
            if (emptyAsNull && ((n.isTextual() && n.asText().isEmpty())
                    || (scalar(s) && consumed.attributesOnly(n, key)))
                    && s.getTypes().stream().noneMatch(t -> t.getType() == Schema.Type.MAP)) {
                consumed.keys.add(key);
                return null;
            }
        }
        ConversionException last = null;
        for (Schema branch : s.getTypes()) {
            if (branch.getType() == Schema.Type.NULL) continue;
            int mark = consumed.keys.size();
            try { return value(branch, n, path, key, consumed); }
            catch (ConversionException e) {
                consumed.keys.subList(mark, consumed.keys.size()).clear();
                last = e;
            }
        }
        throw last != null ? last : new ConversionException(VALUE_INVALID, path + ": no matching union branch");
    }

    static long parseTimestamp(String raw, String logical) {
        return Logical.epoch(OffsetDateTime.parse(raw.trim()).toInstant(), "timestamp-millis".equals(logical));
    }

    /** Parses a number; a bad value names the field: "Event.value: not a double: \"abc\"". */
    private static <T> T number(String path, String type, String text, java.util.function.Function<String, T> parse) {
        String t = text.trim();
        try {
            boolean integral = type.equals("int") || type.equals("long");
            if (!(integral ? INTEGER : DECIMAL).matcher(t).matches()) throw new NumberFormatException();
            T parsed = parse.apply(t);
            if (parsed instanceof Float f && !Float.isFinite(f) || parsed instanceof Double d && !Double.isFinite(d))
                throw new NumberFormatException();
            return parsed;
        } catch (NumberFormatException e) {
            throw new ConversionException(VALUE_INVALID, path + ": not a " + type + ": \"" + preview(t) + "\"");
        }
    }

    private static boolean nullable(Schema s) {
        return s.getType() == Schema.Type.NULL
                || (s.getType() == Schema.Type.UNION && s.getTypes().stream().anyMatch(t -> t.getType() == Schema.Type.NULL));
    }

    /** Element text; for an element with attributes Jackson puts the text under "". */
    private static String text(JsonNode n, String path) {
        if (n == null || n.isMissingNode()) throw new ConversionException(FIELD_MISSING, path + ": missing");
        if (n.isValueNode()) return n.asText();
        if (n.isObject() && n.has("")) {
            // Text split by child elements (<d>left<b/>right</d>) comes as an array: ambiguous.
            if (!n.get("").isValueNode()) throw new ConversionException(SHAPE_INVALID, path + ": mixed text and elements");
            return n.get("").asText();
        }
        throw new ConversionException(SHAPE_INVALID, path + ": expected a value, found " + n.getNodeType());
    }
}
