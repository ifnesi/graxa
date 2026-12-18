package io.graxa.convert;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.EncoderFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

/** One JSON line per file, or a single summary. No Kafka client or Schema Registry needed. */
public final class DryRun {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String USAGE = "Usage: dry-run.sh routes.yaml --schemas DIR --from TOPIC [--summary] [--avro-json] <files or directories...>";

    public static void main(String[] args) {
        System.exit(run(args, System.out, System.err));
    }

    static int run(String[] args, PrintStream out, PrintStream err) {
        if (args.length == 1 && args[0].equals("--help")) {
            out.println(USAGE);
            out.println("Directories include .xml files recursively, sorted by path within each directory.");
            out.println("Input files must be UTF-8 XML. Encoding errors report XML_MALFORMED.");
            out.println("Example: scripts/dry-run.sh ../examples/routes.yaml --schemas ../examples/schemas --from logistics.shipment-events.xml sample.xml");
            return 0;
        }
        try {
            String from = null;
            Path directory = null;
            boolean summary = false, avro = false;
            List<Path> files = new ArrayList<>();
            for (int i = 1; i < args.length; i++) {
                switch (args[i]) {
                    case "--avro-json" -> avro = true;
                    case "--summary" -> summary = true;
                    case "--from" -> {
                        if (++i == args.length || from != null) throw new IllegalArgumentException(USAGE);
                        from = args[i];
                    }
                    case "--schemas" -> {
                        if (++i == args.length || directory != null) throw new IllegalArgumentException(USAGE);
                        directory = Path.of(args[i]);
                    }
                    default -> {
                        if (args[i].startsWith("--")) throw new IllegalArgumentException(USAGE);
                        files.add(Path.of(args[i]));
                    }
                }
            }
            if (from == null || directory == null || files.isEmpty()) throw new IllegalArgumentException(USAGE);
            var inputs = ValidateRoutes.prepare(args[0], directory, err);
            if (inputs.isEmpty()) return 1;
            var input = inputs.get(from);
            if (input == null) throw new IllegalArgumentException("unknown --from " + from + ". Choose one of " + inputs.keySet());
            files = XmlInputs.expand(files);
            if (files.isEmpty()) throw new IllegalArgumentException("No XML files found");
            process(input, files, summary, avro, out);
            return 0;
        } catch (IOException | IllegalArgumentException e) {
            ValidateRoutes.problem(err, "dryrun", e);
            return 1;
        }
    }

    private static void process(ValidateRoutes.Input input, List<Path> files, boolean summary, boolean avro, PrintStream out)
            throws IOException {
        Map<String, Integer> destinations = new TreeMap<>();
        Map<String, Integer> reasons = new TreeMap<>();
        Map<String, Integer> paths = new TreeMap<>();
        for (Path file : files) {
            var trace = new RouteProcessor.Trace();
            var result = input.processor().processBytes(Files.readAllBytes(file), XmlToAvro::parse, trace);
            if (summary) {
                if (result.error() == null) destinations.merge(result.target(), 1, Integer::sum);
                else reasons.merge(result.error().reason().name(), 1, Integer::sum);
                trace.unknown.forEach(path -> paths.merge(path, 1, Integer::sum));
                continue;
            }
            var line = JSON.createObjectNode().put("file", file.toString());
            if (input.route().select() != null) {
                line.put("select", input.route().select()).put("selector", trace.selector);
                if (trace.index != null) {
                    var d = input.route().cases().get(trace.index);
                    line.put("case", trace.index).set("matcher", JSON.valueToTree(matcher(d)));
                }
            }
            if (result.target() != null) line.put("to", result.target());
            if (trace.key != null) line.put("key", trace.key);
            if (result.error() != null) {
                line.put("reason", result.error().reason().name()).put("message", DeadLetter.message(result.error()));
            } else {
                JsonNode encoded = avroJson(result.avro());
                line.set("record", avro ? encoded : plain(result.avro().getSchema(), encoded));
                if (trace.captureField != null)
                    line.set("extras", JSON.valueToTree(result.avro().get(trace.captureField)));
            }
            out.println(line);
        }
        if (summary) {
            var line = JSON.createObjectNode().put("files", files.size());
            line.set("destinations", JSON.valueToTree(destinations));
            line.set("reasons", JSON.valueToTree(reasons));
            line.set("unknownFields", JSON.valueToTree(paths));
            out.println(line);
        }
    }

    private static Map<String, ?> matcher(Routes.Destination d) {
        if (d.match() != null) return Map.of("equals", d.match());
        if (d.prefix() != null) return Map.of("prefix", d.prefix());
        if (d.in() != null) return Map.of("in", d.in());
        if (d.matches() != null) return Map.of("matches", d.matches().pattern());
        return Map.of("default", true);
    }

    // Follow the writer schema so a real field named "string" is never mistaken for a union tag.
    private static JsonNode plain(Schema schema, JsonNode value) {
        if (value.isNull()) return value;
        if (schema.getLogicalType() != null) {
            // Avro JSON carries bytes as ISO-8859-1 text and dates/times as numbers.
            Object raw = schema.getType() == Schema.Type.BYTES
                    ? value.asText().getBytes(java.nio.charset.StandardCharsets.ISO_8859_1)
                    : value.isNumber() ? value.numberValue() : null;
            String shown = raw == null ? null : Logical.display(schema, raw);
            if (shown != null) return JSON.getNodeFactory().textNode(shown);
        }
        switch (schema.getType()) {
            case UNION -> {
                for (Schema branch : schema.getTypes()) {
                    String tag = branch.getFullName();
                    if (value.has(tag)) return plain(branch, value.get(tag));
                }
                throw new IllegalStateException("Unexpected Avro union encoding: " + schema);
            }
            case RECORD -> {
                var record = JSON.createObjectNode();
                for (var field : schema.getFields())
                    record.set(field.name(), plain(field.schema(), value.get(field.name())));
                return record;
            }
            case ARRAY -> {
                var array = JSON.createArrayNode();
                value.forEach(item -> array.add(plain(schema.getElementType(), item)));
                return array;
            }
            case MAP -> {
                var map = JSON.createObjectNode();
                value.properties().forEach(e -> map.set(e.getKey(), plain(schema.getValueType(), e.getValue())));
                return map;
            }
        }
        return value;
    }

    private static JsonNode avroJson(GenericRecord record) throws IOException {
        var buffer = new ByteArrayOutputStream();
        var encoder = EncoderFactory.get().jsonEncoder(record.getSchema(), buffer);
        new GenericDatumWriter<GenericRecord>(record.getSchema()).write(record, encoder);
        encoder.flush();
        return JSON.readTree(buffer.toByteArray());
    }
}
