package io.graxa.convert;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Edit the base JSON in place so defaults, aliases, properties and named references survive. */
final class SchemaEvolution {
    private final List<String> report;
    private final Map<String, JsonNode> definitions = new HashMap<>();
    private final Set<String> names = new HashSet<>();

    SchemaEvolution(ObjectNode base, List<String> report) {
        this.report = report;
        index(base, "");
    }

    private void index(JsonNode type, String namespace) {
        if (type.isArray()) type.forEach(branch -> index(branch, namespace));
        if (!type.isObject()) return;
        String scope = type.path("namespace").asText(namespace);
        if (type.has("name")) {
            String full = type.get("name").asText();
            String local = full.substring(full.lastIndexOf('.') + 1);
            if (full.contains(".")) scope = full.substring(0, full.lastIndexOf('.'));
            else if (!scope.isEmpty()) full = scope + "." + full;
            names.add(local);
            definitions.put(full, type);
        }
        if (type.has("fields")) {
            for (var field : type.get("fields")) index(field.get("type"), scope);
        }
        if (type.has("items")) index(type.get("items"), scope);
        if (type.has("values")) index(type.get("values"), scope);
    }

    private static JsonNode unwrap(JsonNode type) {
        if (type.isArray() && type.size() == 2) {
            if (type.get(0).asText().equals("null")) return type.get(1);
            if (type.get(1).asText().equals("null")) return type.get(0);
        }
        return type;
    }

    private static String kind(JsonNode type) {
        if (type.isArray()) return type.toString();
        if (type.has("logicalType")) return type.get("logicalType").asText();
        return type.isTextual() ? type.asText() : type.path("type").asText();
    }

    // Inferred records are inline. Allocate fresh names when adding a whole subtree.
    private void reserve(JsonNode node, String path) {
        if (node.isObject() && node.has("fields")) {
            String stem = node.get("name").asText();
            String name = stem;
            for (int i = 2; !names.add(name); i++) name = stem + i;
            if (!name.equals(stem)) report.add("record collision " + path + ": " + stem + " -> " + name);
            ((ObjectNode) node).put("name", name);
            for (var field : node.get("fields")) reserve(field.get("type"), path + "." + field.get("name").asText());
        } else {
            node.forEach(child -> reserve(child, path));
        }
    }

    void merge(JsonNode existing, JsonNode proposed, String path) {
        merge(existing, proposed, path, "");
    }

    private void merge(JsonNode existing, JsonNode proposed, String path, String scope) {
        JsonNode old = unwrap(existing);
        if (old.isTextual()) {
            String ref = old.asText();
            if (!scope.isEmpty() && !ref.contains(".")) ref = scope + "." + ref;
            old = definitions.getOrDefault(ref, old);
            if (old.isObject() && ref.contains(".")) scope = ref.substring(0, ref.lastIndexOf('.'));
        }
        JsonNode next = unwrap(proposed);
        String kind = kind(old);
        if (!kind.equals(kind(next))) {
            report.add("incompatible " + path + ": kept " + kind + ", inferred " + kind(next));
        } else if (kind.equals("array")) {
            merge(old.get("items"), next.get("items"), path + "[]", scope);
        } else if (kind.equals("map")) {
            merge(old.get("values"), next.get("values"), path + "{}", scope);
        } else if (kind.equals("record")) {
            String record = old.get("name").asText();
            String inferred = next.get("name").asText();
            if (!record.equals(inferred))
                report.add("base record " + (path.isEmpty() ? "<root>" : path) + ": " + inferred + " -> " + record);
            scope = record.contains(".") ? record.substring(0, record.lastIndexOf('.')) : old.path("namespace").asText(scope);
            var fields = ((ObjectNode) old).withArray("fields");
            Map<String, JsonNode> byName = new HashMap<>();
            fields.forEach(f -> byName.put(f.get("name").asText(), f));
            for (var field : next.get("fields")) {
                String name = field.get("name").asText();
                String child = path.isEmpty() ? name : path + "." + name;
                JsonNode current = byName.get(name);
                if (current == null) {
                    reserve(field.get("type"), child);
                    fields.add(field);
                    report.add("added optional " + child);
                } else merge(current.get("type"), field.get("type"), child, scope);
            }
        }
    }
}
