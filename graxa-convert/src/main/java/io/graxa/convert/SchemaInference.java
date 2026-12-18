package io.graxa.convert;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.time.DateTimeException;
import java.util.*;
import java.util.regex.Pattern;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;

/** Accumulate observations before choosing scalar, record and array shapes. */
final class SchemaInference {
    private static final Set<String> IDS = Set.of("uid", "id", "version", "mmsi", "imo", "callsign");
    private static final Pattern NAME = Pattern.compile("[A-Za-z_][A-Za-z_0-9]*");
    private static final Pattern DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
    private final boolean timestamps;
    private final boolean required;
    private final Set<String> strings;
    private final String capture;
    private final Set<String> arrays, singles, usedOverrides = new HashSet<>();
    private final boolean requiredFromXsd;
    private final Set<String> literalNames = new HashSet<>();
    private final Set<String> records = new HashSet<>();
    final Map<String, String> rename = new LinkedHashMap<>();
    final List<String> report = new ArrayList<>();
    private Field root;
    private int samples;

    SchemaInference(boolean timestamps, boolean required, Set<String> strings, String mode) {
        this(timestamps, required, strings, mode, Set.of(), Set.of(), false);
    }

    SchemaInference(boolean timestamps, boolean required, Set<String> strings, String mode,
                    Set<String> arrays, Set<String> singles, boolean requiredFromXsd) {
        this.timestamps = timestamps;
        this.required = required;
        this.strings = strings;
        this.arrays = arrays;
        this.singles = singles;
        this.requiredFromXsd = requiredFromXsd;
        capture = mode.startsWith("capture:") ? mode.substring(8) : null;
        if (capture != null) literalNames.add(capture);
    }

    /** Seed the fields from an XSD: its types, repetition and optionality win over samples. */
    void declare(XsdModel.Node record) {
        root = new Field(record.name, record);
    }

    void observe(XmlToAvro.Document document, JsonPointer path) {
        JsonNode node = document.recordAt(path);
        if (node.isArray()) throw new IllegalArgumentException("recordPath " + path + " selects multiple values, add an index");
        String name = document.root();
        for (var step = path; !step.matches(); step = step.tail()) {
            if (step.getMatchingIndex() < 0 && !step.getMatchingProperty().isEmpty()) name = step.getMatchingProperty();
        }
        if (root == null) root = new Field(name);
        if (!root.name.equals(name))
            throw new IllegalArgumentException("conflicting roots: " + root.name + " and " + name);
        samples++;
        root.observe(node);
    }

    private final class Field {
        final String name;
        final XsdModel.Node decl;   // null: known from samples only
        final Map<String, Integer> undeclared = new TreeMap<>();
        final Map<String, Field> children = new LinkedHashMap<>();
        final Set<String> types = new LinkedHashSet<>();
        final Set<String> examples = new LinkedHashSet<>();
        final boolean identifier;
        int lastSample, present, occurrences, parents;
        int textPresent, lastText, textCount, textPosition, nonEmptyText;
        boolean repeated;

        Field(String name) {
            this(name, null);
        }

        Field(String name, XsdModel.Node decl) {
            this.name = name;
            this.decl = decl;
            // An XSD type is authoritative; the identifier heuristic only guards sample-inferred types.
            identifier = strings.contains(name) || (decl == null && (IDS.contains(name) || name.endsWith("Id")
                    || name.endsWith("_id") || name.endsWith("Version") || name.endsWith("_version")));
            if (NAME.matcher(name).matches()) literalNames.add(name);
            if (decl != null) decl.children.forEach((key, child) -> children.put(key, new Field(key, child)));
        }

        void observe(JsonNode node) {
            if (lastSample != samples) present++;
            lastSample = samples;
            parents++;
            if (node.isArray()) {
                repeated = true;
                node.forEach(this::single);
            } else single(node);
        }

        void single(JsonNode node) {
            occurrences++;
            if (node.isValueNode()) text(node);
            else node.properties().forEach(entry -> {
                if (entry.getKey().isEmpty()) text(entry.getValue());
                else {
                    Field child = children.get(entry.getKey());
                    if (child == null) {
                        // Where the XSD is closed, an unexpected name stays unknown (drop, capture or strict).
                        if (decl != null && !decl.open()) {
                            undeclared.merge(entry.getKey(), 1, Integer::sum);
                            return;
                        }
                        child = new Field(entry.getKey());
                        children.put(entry.getKey(), child);
                    }
                    child.observe(entry.getValue());
                }
            });
        }

        void text(JsonNode node) {
            if (decl != null && decl.type == null && decl.textType == null && !decl.open()) {
                if (!node.isValueNode() || !node.asText().isBlank()) undeclared.merge("#text", 1, Integer::sum);
                return;
            }
            if (!node.isValueNode()) throw new IllegalArgumentException(name + ": split mixed text is unsupported");
            if (textCount == 0) textPosition = children.size();
            if (lastText != samples) textPresent++;
            lastText = samples;
            textCount++;
            String value = node.asText();
            if (!value.isEmpty()) nonEmptyText++;
            if (examples.size() < 3) {
                examples.add(value.codePointCount(0, value.length()) > 100
                        ? value.substring(0, value.offsetByCodePoints(0, 100)) + "…" : value);
            }
            types.add(identifier ? "string" : classify(value));
        }

        String type() {
            if (decl != null && decl.type != null) return decl.type;
            if (decl != null && decl.textType != null) return decl.textType;
            if (types.isEmpty()) return "string";
            if (types.size() == 1) return types.iterator().next();
            return types.equals(Set.of("long", "double")) ? "double" : "string";
        }

        String details() {
            if (decl != null && (decl.type != null || decl.textType != null))
                return " (xsd" + (strings.contains(name) ? ", forced string" : "") + ")"
                        + (examples.isEmpty() ? "" : " examples=" + instance.pojoNode(examples));
            return (identifier ? " (forced string)" : "") + " examples=" + instance.pojoNode(examples)
                    + (types.size() > 1 ? " widened " + types + " -> " + type() : "");
        }

        String scalarType() {
            return strings.contains(name) ? "string" : type();
        }
    }

    private String classify(String raw) {
        String value = raw.trim();
        if (value.equalsIgnoreCase("true") || value.equalsIgnoreCase("false")) return "boolean";
        if (XmlToAvro.INTEGER.matcher(value).matches()) {
            try { Long.parseLong(value); return "long"; }
            catch (NumberFormatException overflow) { return "string"; }
        }
        if (XmlToAvro.DECIMAL.matcher(value).matches() && Double.isFinite(Double.parseDouble(value))) return "double";
        if (timestamps && DATE.matcher(value).matches()) {
            try { java.time.LocalDate.parse(value); return "date"; }
            catch (DateTimeException ignored) { /* ordinary text */ }
        }
        if (timestamps && value.contains("T")) {
            try { XmlToAvro.parseTimestamp(value, "timestamp-millis"); return "timestamp-millis"; }
            catch (DateTimeException | ArithmeticException ignored) { /* ordinary text */ }
        }
        return "string";
    }

    private static Set<String> union(Set<String> a, Set<String> b) {
        Set<String> all = new HashSet<>(a);
        all.addAll(b);
        return all;
    }

    static String camel(String xml) {
        if (NAME.matcher(xml).matches()) return xml;
        StringBuilder out = new StringBuilder();
        boolean upper = false;
        for (char c : xml.toCharArray()) {
            if (c > 127 || !(Character.isLetterOrDigit(c) || c == '_')) {
                upper = !out.isEmpty();
                continue;
            }
            if (out.isEmpty() && Character.isDigit(c)) out.append('_');
            out.append(upper ? Character.toUpperCase(c) : c);
            upper = false;
        }
        return out.isEmpty() ? "field" : out.toString();
    }

    private static String textName(String element) {
        String stem = camel(element.replace('_', '-'));
        // Lowercase the leading word, including acronyms (XMLNote -> xmlNote).
        int end = 0;
        while (end < stem.length() && Character.isUpperCase(stem.charAt(end))) end++;
        if (end > 1 && end < stem.length() && Character.isLowerCase(stem.charAt(end))) end--;
        return stem.substring(0, end).toLowerCase(Locale.ROOT) + stem.substring(end) + "Text";
    }

    // Renames apply globally, even across unrelated records. Reserve all literal names first.
    private String fieldName(String preferred, String xml, String path) {
        if (preferred.equals(xml) && !(path.isEmpty() && preferred.equals(capture))) return preferred;
        String name = preferred;
        for (int i = 2; literalNames.contains(name) || (rename.containsKey(name) && !rename.get(name).equals(xml)); i++)
            name = preferred + i;
        if (!name.equals(preferred)) report.add("collision: " + path + preferred + " -> " + name + " for " + xml);
        report.add("field " + path + xml + " -> " + name);
        rename.put(name, xml);
        return name;
    }

    private static final Pattern DECIMAL_TYPE = Pattern.compile("decimal\\((\\d+),(\\d+)\\)");

    private static JsonNode scalar(String type) {
        var decimal = DECIMAL_TYPE.matcher(type);
        if (decimal.matches()) return instance.objectNode().put("type", "bytes").put("logicalType", "decimal")
                .put("precision", Integer.parseInt(decimal.group(1))).put("scale", Integer.parseInt(decimal.group(2)));
        return switch (type) {
            case "timestamp-millis" -> instance.objectNode().put("type", "long").put("logicalType", type);
            case "date", "time-millis" -> instance.objectNode().put("type", "int").put("logicalType", type);
            default -> instance.textNode(type);
        };
    }

    private static ObjectNode field(String name, JsonNode type, boolean mandatory) {
        ObjectNode field = instance.objectNode().put("name", name);
        if (mandatory) field.set("type", type);
        else {
            field.putArray("type").add("null").add(type);
            field.putNull("default");
        }
        return field;
    }

    ObjectNode suggest(String name, String namespace) {
        if (root == null) throw new IllegalArgumentException("no XML samples");
        report.add("Samples: " + samples + " (first-seen order, presence per message)");
        ObjectNode result = record(root, "", name == null ? camel(root.name) : name);
        for (String override : new TreeSet<>(union(arrays, singles)))
            if (!usedOverrides.contains(override)) report.add("WARN override " + override + " matched no field");
        if (namespace != null) result.put("namespace", namespace);
        if (capture != null) {
            result.withArray("fields").add(field(capture, instance.objectNode().put("type", "map").put("values", "string"), false));
            report.add(capture + " map<string> (unknown-fields capture)");
        }
        return result;
    }

    private ObjectNode record(Field parent, String path, String stem) {
        String preferred = parent == root ? stem : Character.toUpperCase(stem.charAt(0)) + stem.substring(1);
        String recordName = preferred;
        for (int i = 2; !records.add(recordName); i++) recordName = preferred + i;
        String location = parent == root ? "<root>" : path.substring(0, path.length() - 1);
        if (!parent.name.equals(preferred)) report.add("record " + location + ": " + parent.name + " -> " + preferred);
        if (!recordName.equals(preferred)) report.add("record collision " + location + ": " + preferred + " -> " + recordName);
        ObjectNode record = instance.objectNode().put("type", "record").put("name", recordName);
        if (parent == root && parent.decl != null && parent.decl.doc != null) record.put("doc", parent.decl.doc);
        var fields = record.putArray("fields");
        String where = parent == root ? "<root>" : path.substring(0, path.length() - 1);
        parent.undeclared.forEach((xml, count) -> report.add("not in XSD " + where + " " + xml + " (" + count
                + "x, left to unknown-fields)"));
        for (Field child : parent.children.values()) {
            XsdModel.Node decl = child.decl;
            boolean complex = !child.children.isEmpty();
            boolean declaredText = decl != null && decl.complex && (decl.textType != null || decl.open() && child.nonEmptyText > 0);
            if (!complex && decl != null && decl.complex && !declaredText) {
                report.add("skipped " + path + child.name + ": the XSD declares no attributes, children or text"
                        + (decl.open() ? " and no sample filled its wildcard" : ""));
                continue;
            }
            String name = fieldName(camel(child.name), child.name, path);
            String kind = complex ? "record" : child.scalarType();
            boolean declaredArray = decl != null && decl.repeated;
            boolean repeated = child.repeated || declaredArray;
            if (arrays.contains(child.name) || singles.contains(child.name)) {
                usedOverrides.add(child.name);
                repeated = arrays.contains(child.name);
            }
            if (decl != null && child.repeated && !decl.repeated)
                report.add("samples repeat " + path + name + " but the XSD allows one" + (repeated ? "; made an array" : ""));
            if (child.repeated && !repeated)
                report.add("WARN " + path + name + " repeats in samples but --single-fields keeps one record: those samples go to the DLQ");
            report.add(path + name + " " + child.present + "/" + samples + " "
                    + (repeated ? "array<" + kind + ">" : kind) + (complex ? (decl != null ? " (xsd)" : "") : child.details()));
            JsonNode type = complex ? record(child, path + name + ".", name) : scalar(kind);
            if (repeated) type = instance.objectNode().put("type", "array").set("items", type);
            boolean mandatory = decl != null ? requiredFromXsd && decl.required
                    : required && child.present == samples && child.parents == parent.occurrences;
            ObjectNode field = field(name, type, mandatory);
            if (decl != null && decl.doc != null) field.put("doc", decl.doc);
            fields.add(field);
        }
        boolean declaredText = parent.decl != null && parent.decl.textType != null;
        // <x/> beside <x a="1"/> is an empty record, not text: only real text makes a text field.
        if (parent.nonEmptyText > 0 || declaredText) {
            String name = fieldName(textName(parent.name), "#text", path);
            String type = declaredText ? parent.decl.textType : parent.type();
            fields.insert(parent.textCount > 0 ? parent.textPosition : 0, field(name, scalar(type),
                    !declaredText && required && parent.textPresent == samples && parent.textCount == parent.occurrences));
            report.add(path + name + " " + parent.textPresent + "/" + samples + " " + type
                    + (declaredText ? " (xsd)" : parent.details()));
        }
        return record;
    }
}
