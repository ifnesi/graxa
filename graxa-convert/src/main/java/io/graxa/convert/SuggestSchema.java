package io.graxa.convert;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.apache.avro.Schema;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

public final class SuggestSchema {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());
    private static final String USAGE = """
            Usage: suggest-schema.sh [options] <files or directories...> | --topic TOPIC [--count 500]
                   suggest-schema.sh --xsd SCHEMA.xsd [--root ELEMENT] [options] [samples as above]
              Samples must be UTF-8 XML. With --xsd, samples are optional: the XSD gives types,
              arrays and optionality; samples only fill what its wildcards leave open.
              --xsd FILE  --root ELEMENT  --required-from-xsd  --wildcard-elements array|single
              --from INPUT (files only)  --to OUTPUT  --out DIR  --base existing.avsc
              --name RECORD --namespace NAMESPACE  --record-path /Body/Order
              --select PATH (--equals VALUE | --prefix VALUE | --matches RE2_REGEX | --in A,B) ... [--default]
              Select the last case after earlier exclusions. --default selects the remaining values.
              --timestamps  --required-if-always-present  --string-fields a,b,c
              --array-fields a,b  --single-fields c,d  (XML names; override inferred or declared repetition)
              --unknown-fields drop|strict|capture:FIELD
              --cfk  also write a Confluent for Kubernetes ConfigMap + Schema manifest (<subject>.yaml)
            Example: scripts/suggest-schema.sh --timestamps --unknown-fields capture:extras \
                       --out /tmp/shipments ../examples/logistics/samples/
            Example: scripts/suggest-schema.sh --xsd ../examples/logistics/xsd/shipment-event.xsd --root ShipmentEvent \
                       --wildcard-elements single --array-fields seal --unknown-fields capture:extras \
                       --out /tmp/shipments ../examples/logistics/samples/
            """;

    public static void main(String[] args) {
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.print(USAGE);
            return;
        }
        try {
            run(args);
        } catch (Exception e) {
            System.err.println("SuggestSchema: " + e.getMessage());
            System.exit(1);
        }
    }

    private static final class Options {
        final List<Path> inputs = new ArrayList<>();
        final Set<String> strings = new HashSet<>(), arrays = new HashSet<>(), singles = new HashSet<>();
        String topic, from, to, name, namespace, mode = "drop", root;
        int count = 500;
        boolean timestamps, required, fallback, requiredFromXsd, cfk, wildcardArrays = true;
        Path xsd;
        String select;
        JsonPointer recordPath = JsonPointer.empty();
        final List<Routes.Destination> cases = new ArrayList<>();
        Routing filter;
        Path base, out;

        Options(String[] args) {
            Set<String> seen = new HashSet<>();
            for (int i = 0; i < args.length; i++) {
                String key = args[i];
                if (!key.startsWith("--")) {
                    inputs.add(Path.of(key));
                    continue;
                }
                if (Set.of("--equals", "--prefix", "--matches", "--in").contains(key)) {
                    if (++i == args.length) throw new IllegalArgumentException("missing value for " + key);
                    String value = args[i];
                    cases.add(new Routes.Destination(key.equals("--equals") ? value : null, "selected", null,
                            null, null, null, key.equals("--prefix") ? value : null,
                            key.equals("--matches") ? new Routes.CompileRegex().convert(value) : null,
                            key.equals("--in") ? List.of(value.split(",", -1)) : null, null));
                    continue;
                }
                if (!seen.add(key)) throw new IllegalArgumentException("duplicate option " + key);
                if (key.equals("--default")) { fallback = true; continue; }
                if (key.equals("--timestamps")) { timestamps = true; continue; }
                if (key.equals("--cfk")) { cfk = true; continue; }
                if (key.equals("--required-if-always-present")) { required = true; continue; }
                if (key.equals("--required-from-xsd")) { requiredFromXsd = true; continue; }
                if (++i == args.length)
                    throw new IllegalArgumentException("missing value for " + key);
                String value = args[i];
                switch (key) {
                    case "--record-path" -> {
                        if (!Routes.validPointer(value)) throw new IllegalArgumentException("--record-path invalid JSON Pointer: " + value);
                        recordPath = JsonPointer.compile(value);
                    }
                    case "--select" -> select = value;
                    case "--topic" -> topic = value;
                    case "--from" -> from = value;
                    case "--to" -> to = value;
                    case "--name" -> name = value;
                    case "--namespace" -> namespace = value;
                    case "--count" -> count = Integer.parseInt(value);
                    case "--base" -> base = Path.of(value);
                    case "--out" -> out = Path.of(value);
                    case "--unknown-fields" -> mode = value;
                    case "--string-fields" -> names(key, value, strings);
                    case "--array-fields" -> names(key, value, arrays);
                    case "--single-fields" -> names(key, value, singles);
                    case "--xsd" -> xsd = Path.of(value);
                    case "--root" -> root = value;
                    case "--wildcard-elements" -> {
                        if (!value.equals("array") && !value.equals("single"))
                            throw new IllegalArgumentException("--wildcard-elements must be array or single");
                        wildcardArrays = value.equals("array");
                    }
                    default -> throw new IllegalArgumentException("unknown option " + key);
                }
            }
            if (xsd == null && (root != null || requiredFromXsd || seen.contains("--wildcard-elements")))
                throw new IllegalArgumentException("--root, --required-from-xsd and --wildcard-elements need --xsd");
            for (String both : arrays)
                if (singles.contains(both)) throw new IllegalArgumentException(both + " is in both --array-fields and --single-fields");
            boolean samples = !inputs.isEmpty() || topic != null;
            if ((xsd == null || samples) && inputs.isEmpty() != (topic != null) || (topic != null && from != null)
                    || (topic == null && seen.contains("--count")) || count <= 0 || !Routes.validMode(mode))
                throw new IllegalArgumentException(USAGE);
            if (select != null || !cases.isEmpty() || fallback) {
                if (select == null || cases.isEmpty())
                    throw new IllegalArgumentException("supply --select and at least one matcher before selecting a case");
                if (fallback) cases.add(new Routes.Destination(null, "selected", null, null, null, null,
                        null, null, null, true));
                var route = new Routes.Route("samples", null, null, null, select, cases);
                new Routes("suggest", "dead", null, List.of(route)).validate();
                filter = route.routing();
            }
            if (from == null) from = topic == null ? "sample-xml" : topic;
            if (to == null) to = from.toLowerCase(Locale.ROOT).replace('_', '-') + "-avro";
            validateTopic(topic == null ? "--from" : "--topic", from);
            validateTopic("--to", to);
            if (from.equals(to)) throw new IllegalArgumentException("--to must differ from the input topic " + from);
            String part = "[A-Za-z_][A-Za-z_0-9]*";
            if (name != null && !name.matches(part))
                throw new IllegalArgumentException("--name '" + name + "' must match " + part);
            if (namespace != null && !namespace.matches(part + "(\\." + part + ")*"))
                throw new IllegalArgumentException("--namespace '" + namespace + "' needs dot-separated names matching " + part);
            if (base != null && (name != null || namespace != null))
                throw new IllegalArgumentException("--base preserves the record name and namespace. Omit --name and --namespace");
        }
    }

    private static void names(String option, String value, Set<String> into) {
        for (String name : value.split(",", -1)) {
            if (name.isBlank()) throw new IllegalArgumentException("empty " + option + " name");
            into.add(name.trim());
        }
    }

    private static void validateTopic(String option, String topic) {
        String problem = Routes.topicProblem(topic);
        if (problem != null) throw new IllegalArgumentException(option + " topic '" + topic + "' " + problem);
    }

    // Kafka permits empty dot segments, leading punctuation and names longer than a ConfigMap can hold.
    private static String resourceName(String subject) {
        String normalized = subject.toLowerCase(Locale.ROOT).replace('_', '-');
        var parts = normalized.split("\\.", -1);
        for (int i = 0; i < parts.length; i++) {
            if (parts[i].isEmpty() || parts[i].startsWith("-")) parts[i] = "x" + parts[i];
            if (parts[i].endsWith("-")) parts[i] += "x";
        }
        String result = String.join(".", parts);
        if (result.length() <= 246) return result;
        String suffix = UUID.nameUUIDFromBytes(subject.getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
        return result.substring(0, 209).replaceFirst("[.-]+$", "") + "-" + suffix;
    }

    static void run(String... args) throws IOException {
        var options = new Options(args);
        List<String> samples = options.topic != null ? TopicSamples.read(options.topic, options.count) : files(options.inputs);
        var outputs = generate(options, samples);
        if (options.out == null) {
            outputs.forEach((name, content) -> System.out.print("### " + name + "\n" + content));
        } else {
            Files.createDirectories(options.out);
            for (var entry : outputs.entrySet()) {
                Path target = options.out.resolve(entry.getKey());
                if (options.base != null && Files.exists(target) && Files.isSameFile(target, options.base))
                    throw new IllegalArgumentException("choose --out distinct from the base schema location");
                Files.writeString(target, entry.getValue());
            }
        }
    }

    private static List<String> files(List<Path> inputs) throws IOException {
        List<String> values = new ArrayList<>();
        for (Path file : XmlInputs.expand(inputs))
            values.add(XmlToAvro.decode(Files.readAllBytes(file)));
        return values;
    }

    private static Map<String, String> generate(Options options, List<String> samples) throws IOException {
        var inference = new SchemaInference(options.timestamps, options.required && options.base == null,
                options.strings, options.mode, options.arrays, options.singles,
                options.requiredFromXsd && options.base == null);
        String xsdRoot = null;
        if (options.xsd != null) {
            String root = options.root;
            for (int i = 0; root == null && i < samples.size(); i++) {
                try { root = XmlToAvro.parse(samples.get(i)).root(); }
                catch (ConversionException e) { /* counted below */ }
            }
            xsdRoot = declareXsd(inference, options.xsd, options.wildcardArrays, root, options.recordPath);
        }
        List<String> selected = new ArrayList<>();
        int earlier = 0;
        Map<ConversionException.Reason, Integer> skipped = new EnumMap<>(ConversionException.Reason.class);
        int malformed = 0, otherRoot = 0;
        String documentRoot = xsdRoot;
        for (int i = 0; i < samples.size(); i++) {
            String sample = samples.get(i);
            try {
                XmlToAvro.Document document;
                try {
                    document = XmlToAvro.parse(sample);
                } catch (ConversionException e) {
                    // A topic can hold a broken message; it says nothing about the structure.
                    if (malformed++ == 0) inference.report.add("WARN skipped malformed sample " + (i + 1) + ": " + e.getMessage().lines().findFirst().orElse(""));
                    continue;
                }
                if (xsdRoot != null && !xsdRoot.equals(document.root())) {
                    otherRoot++;
                    continue;
                }
                if (options.filter != null) {
                    try {
                        if (options.filter.select(document).index() != options.cases.size() - 1) {
                            earlier++;
                            continue;
                        }
                    } catch (ConversionException e) {
                        skipped.merge(e.reason(), 1, Integer::sum);
                        continue;
                    }
                }
                inference.observe(document, options.recordPath);
                if (documentRoot == null) documentRoot = document.root();
                selected.add(sample);
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("sample " + (i + 1) + ": " + e.getMessage(), e);
            }
        }
        if (malformed > 0 || otherRoot > 0) {
            String excluded = "Excluded " + (malformed + otherRoot) + " of " + samples.size() + " samples (malformed="
                    + malformed + (xsdRoot == null ? "" : ", other root than the XSD's=" + otherRoot) + ")";
            inference.report.add(excluded);
            if (options.out != null) System.err.println("WARN " + excluded);
            if (selected.isEmpty() && options.xsd == null) throw new IllegalArgumentException("no usable samples: " + excluded);
        }
        if (options.filter != null) {
            String result = "Selected " + selected.size() + " of " + samples.size() + " samples"
                    + ", excluded " + (samples.size() - selected.size()) + " (earlier cases=" + earlier
                    + ", selector outcomes=" + skipped + ")";
            if (selected.size() < 5) {
                String warning = "WARN fewer than 5 samples for this case. Review more samples before publishing.";
                result += "\n" + warning;
                if (options.out != null && !selected.isEmpty()) System.err.println(warning);
            }
            if (selected.isEmpty() && options.xsd == null) throw new IllegalArgumentException(result);
            inference.report.add(result);
        }
        ObjectNode schema = inference.suggest(options.name, options.namespace);
        if (options.base != null) {
            String raw = Files.readString(options.base);
            if (new Schema.Parser().parse(raw).getType() != Schema.Type.RECORD)
                throw new IllegalArgumentException("--base must be an Avro record");
            ObjectNode base = (ObjectNode) JSON.readTree(raw);
            new SchemaEvolution(base, inference.report).merge(base, schema, "");
            schema = base;
        }
        String avsc = JSON.writerWithDefaultPrettyPrinter().writeValueAsString(schema) + "\n";
        Schema parsed = new Schema.Parser().parse(avsc);
        if (options.base != null) {
            // An incompatible base type may have prevented addition of an entire nested record.
            Set<String> fields = new HashSet<>();
            collectFields(parsed, new HashSet<>(), fields);
            inference.rename.keySet().retainAll(fields);
        }
        inference.rename.forEach((avro, xml) -> inference.report.add("rename " + avro + " -> " + xml));
        verify(parsed, inference, options, selected);
        Map<String, Object> target = new LinkedHashMap<>();
        target.put("to", options.to);
        if (!options.recordPath.matches()) target.put("recordPath", options.recordPath.toString());
        target.put("rename", inference.rename);
        target.put("unknown-fields", options.mode);
        target.put("empty-as-null", false);
        Map<String, Object> route = new LinkedHashMap<>();
        route.put("from", options.from);
        if (options.filter == null) {
            // The schema describes one root element: any other document goes to the DLQ
            // (SELECTOR_UNKNOWN) instead of becoming a record of nulls.
            Map<String, Object> only = new LinkedHashMap<>();
            only.put("equals", documentRoot);
            only.putAll(target);
            route.put("select", "@root");
            route.put("cases", List.of(only));
            inference.report.add("route accepts only <" + documentRoot + "> documents; others go to the DLQ as SELECTOR_UNKNOWN");
        } else {
            route.putAll(target); // the caller composes the cases of a split
        }
        String subject = options.to + "-value";
        var outputs = new LinkedHashMap<String, String>();
        String resource = resourceName(subject);
        String filename = subject.length() > 250 ? resource : subject;
        if (!filename.equals(subject)) inference.report.add("file stem: " + subject + " -> " + filename);
        outputs.put(filename + ".avsc", avsc);
        if (options.cfk) {
            if (!resource.equals(subject)) inference.report.add("Kubernetes name: " + subject + " -> " + resource);
            outputs.put(filename + ".yaml", manifest(subject, avsc, resource));
        }
        outputs.put("routes.yaml", YAML.writeValueAsString(Map.of("routes", List.of(route))));
        outputs.put("report.txt", String.join("\n", inference.report) + "\n");
        return outputs;
    }

    /**
     * Loads the XSD, resolves the root (the given one, else the XSD's single candidate, else the
     * "--root is required" error), declares the structure at recordPath, and appends the XSD line and
     * the XSD's report to the inference report. Returns the resolved root. Shared with graxa-smt.
     */
    static String declareXsd(SchemaInference inference, Path xsdFile, boolean wildcardArrays,
                             String root, JsonPointer recordPath) {
        var xsd = XsdModel.load(xsdFile, wildcardArrays);
        if (root == null) {
            var roots = xsd.roots();
            if (roots.size() != 1) throw new IllegalArgumentException("--root is required: the XSD has several possible roots " + roots);
            root = roots.getFirst();
        }
        inference.declare(xsd.record(root, recordPath));
        inference.report.add("XSD " + xsdFile + " root " + root);
        inference.report.addAll(xsd.report);
        return root;
    }

    private static void collectFields(Schema schema, Set<String> seen, Set<String> fields) {
        switch (schema.getType()) {
            case RECORD -> {
                if (!seen.add(schema.getFullName())) return;
                for (Schema.Field field : schema.getFields()) {
                    fields.add(field.name());
                    collectFields(field.schema(), seen, fields);
                }
            }
            case ARRAY -> collectFields(schema.getElementType(), seen, fields);
            case MAP -> collectFields(schema.getValueType(), seen, fields);
            case UNION -> schema.getTypes().forEach(branch -> collectFields(branch, seen, fields));
        }
    }

    private static void verify(Schema schema, SchemaInference inference, Options options, List<String> samples) {
        XmlToAvro converter;
        try {
            converter = new XmlToAvro(schema, options.recordPath.toString(), inference.rename, options.mode, false);
        } catch (IllegalArgumentException e) {
            if (options.base == null) throw e;
            inference.report.add("incompatible base route: " + e.getMessage());
            return;
        }
        Map<String, Integer> failures = new LinkedHashMap<>();
        for (String sample : samples) {
            try { converter.convert(sample); }
            catch (ConversionException e) {
                failures.merge(e.reason() + " " + e.getMessage(), 1, Integer::sum);
            }
        }
        failures.forEach((problem, count) -> inference.report.add("incompatible samples (" + count + "): " + problem));
    }

    /**
     * Confluent for Kubernetes resources for the subject. No Schema Registry endpoint: CFK then uses
     * the SchemaRegistry in the namespace. Add {@code spec.schemaRegistryRest} for another one.
     */
    private static String manifest(String subject, String avsc, String resource) {
        return """
                apiVersion: v1
                kind: ConfigMap
                metadata:
                  name: schema-%3$s
                data:
                  schema: |
                %2$s---
                apiVersion: platform.confluent.io/v1beta1
                kind: Schema
                metadata:
                  name: %3$s
                  annotations:
                    platform.confluent.io/disable-hard-delete-schema: "true"
                spec:
                  name: %1$s
                  data:
                    format: avro
                    configRef: schema-%3$s
                  compatibilityLevel: BACKWARD
                """.formatted(subject, avsc.indent(4), resource);
    }
}
