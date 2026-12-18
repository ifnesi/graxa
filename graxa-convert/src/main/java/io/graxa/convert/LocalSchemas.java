package io.graxa.convert;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.apache.avro.Schema;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/** Resolve a Kafka subject by filename or Schema.spec.name, independently of Kubernetes naming. */
final class LocalSchemas {
    private static final ObjectMapper YAML = new ObjectMapper(YAMLFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build());
    private final Map<String, Path> files = new HashMap<>();
    private final Map<String, String> configs = new HashMap<>();
    private final Map<String, String> references = new HashMap<>();
    private final Map<String, Schema> parsed = new HashMap<>();

    LocalSchemas(Path directory, java.util.function.Consumer<String> error) throws IOException {
        if (!Files.isDirectory(directory)) throw new IOException("--schemas needs a directory: " + directory);
        try (var entries = Files.list(directory)) {
            for (Path path : entries.filter(Files::isRegularFile).sorted().toList()) {
                String filename = path.getFileName().toString();
                if (filename.endsWith(".avsc")) files.put(filename.substring(0, filename.length() - 5), path);
                if (filename.endsWith(".yaml") || filename.endsWith(".yml")) {
                    try { readYaml(path); }
                    catch (IOException e) { error.accept(e.getMessage()); }
                }
            }
        }
    }

    private void readYaml(Path path) throws IOException {
        try (var docs = YAML.readerFor(JsonNode.class).<JsonNode>readValues(path.toFile())) {
            while (docs.hasNextValue()) {
                var doc = docs.nextValue();
                if (doc == null) continue;
                switch (doc.path("kind").asText()) {
                    case "ConfigMap" -> {
                        if (doc.at("/data/schema").isTextual())
                            put(configs, doc.at("/metadata/name").asText(), doc.at("/data/schema").asText(), path);
                    }
                    case "Schema" -> {
                        if ("avro".equals(doc.at("/spec/data/format").asText("avro")))
                            put(references, doc.at("/spec/name").asText(), doc.at("/spec/data/configRef").asText(), path);
                    }
                }
            }
        } catch (IOException e) {
            throw new IOException(path + ": " + e.getMessage(), e);
        }
    }

    private static void put(Map<String, String> map, String name, String value, Path path) throws IOException {
        if (name.isBlank() || value.isBlank()) throw new IOException(path + ": missing name, configRef or schema data");
        String previous = map.putIfAbsent(name, value);
        if (previous != null && !previous.equals(value)) throw new IOException(path + ": conflicting definitions for " + name);
    }

    Schema forTopic(String topic) throws IOException {
        String subject = topic + "-value";
        if (parsed.containsKey(subject)) return parsed.get(subject);
        Path file = files.getOrDefault(subject, files.get(topic));
        Schema schema = file == null ? null : new Schema.Parser().parse(Files.readString(file));
        String ref = references.get(subject);
        if (ref != null) {
            String content = configs.get(ref);
            if (content == null) throw new IOException(subject + ": supply ConfigMap " + ref + " with data.schema");
            Schema manifest = new Schema.Parser().parse(content);
            if (schema != null && !schema.equals(manifest))
                throw new IOException("conflicting schemas for " + subject + ". Align " + file + " and ConfigMap " + ref);
            schema = manifest;
        }
        if (schema == null) throw new IOException("missing schema for " + subject + ". Supply " + subject
                + ".avsc or a Schema with spec.name " + subject + " and its ConfigMap");
        parsed.put(subject, schema);
        return schema;
    }
}
