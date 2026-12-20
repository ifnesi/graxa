package io.graxa.convert;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.util.StdConverter;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.google.re2j.Pattern;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * dlqCopyRecord: as a share group's errors.deadletterqueue.copy.record.enable (KIP-1191). Unset or
 * false, a DLQ record carries only the DLQ headers, and the Gx DLQ Manager reads the original from
 * the input topic; true, it also carries the input key, value and headers.
 */
public record Routes(String applicationId, String dlqTopic, Boolean dlqCopyRecord, List<Route> routes) {
    public Routes { routes = snapshot(routes); }

    /** Whether DLQ records copy the input record (default false). */
    public boolean copyRecord() { return Boolean.TRUE.equals(dlqCopyRecord); }

    // Keep missing values and null entries for route-specific validation diagnostics.
    private static <T> List<T> snapshot(List<T> values) {
        return values == null ? null : Collections.unmodifiableList(new ArrayList<>(values));
    }

    static Map<String, String> snapshot(Map<String, String> values) {
        return values == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(values));
    }

    static final class CompileRegex extends StdConverter<String, Pattern> {
        @Override public Pattern convert(String value) {
            try {
                return Pattern.compile(value);
            } catch (com.google.re2j.PatternSyntaxException e) {
                String detail = e.getDescription().contains("missing closing ]") ? "Unclosed character class" : e.getMessage();
                throw new IllegalArgumentException("Invalid RE2 regex: " + detail, e);
            }
        }
    }

    public record Destination(@JsonProperty("equals") String match, String to, String recordPath, Map<String, String> rename,
                              @JsonProperty("unknown-fields") String unknownFields,
                              @JsonProperty("empty-as-null") Boolean emptyAsNull,
                              String prefix, @JsonDeserialize(converter = CompileRegex.class) Pattern matches, List<String> in,
                              @JsonProperty("default") Boolean fallback,
                              @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY) List<String> key,
                              @JsonProperty("key-separator") String keySeparator) {
        public Destination {
            rename = snapshot(rename);
            in = snapshot(in);
            key = snapshot(key);
        }

        public Destination(String match, String to, String recordPath, Map<String, String> rename,
                           String unknownFields, Boolean emptyAsNull, String prefix, Pattern matches,
                           List<String> in, Boolean fallback) {
            this(match, to, recordPath, rename, unknownFields, emptyAsNull, prefix, matches, in, fallback, null, null);
        }

        public Destination(String match, String to, String recordPath, Map<String, String> rename,
                           String unknownFields, Boolean emptyAsNull) {
            this(match, to, recordPath, rename, unknownFields, emptyAsNull, null, null, null, null);
        }

        public Destination(String match, String to, String recordPath, Map<String, String> rename, String unknownFields) {
            this(match, to, recordPath, rename, unknownFields, null);
        }

        public Destination(String match, String to, String recordPath, Map<String, String> rename) {
            this(match, to, recordPath, rename, null);
        }
    }

    public record Route(String from, String to, String recordPath, Map<String, String> rename,
                        String select, List<Destination> cases,
                        @JsonProperty("unknown-fields") String unknownFields,
                        @JsonProperty("empty-as-null") Boolean emptyAsNull,
                        @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY) List<String> key,
                        @JsonProperty("key-separator") String keySeparator) {
        public Route {
            rename = snapshot(rename);
            cases = snapshot(cases);
            key = snapshot(key);
        }

        public Route(String from, String to, String recordPath, Map<String, String> rename,
                     String select, List<Destination> cases, String unknownFields, Boolean emptyAsNull) {
            this(from, to, recordPath, rename, select, cases, unknownFields, emptyAsNull, null, null);
        }

        public Route(String from, String to, String recordPath, Map<String, String> rename,
                     String select, List<Destination> cases, String unknownFields) {
            this(from, to, recordPath, rename, select, cases, unknownFields, null);
        }

        public Route(String from, String to, String recordPath, Map<String, String> rename,
                     String select, List<Destination> cases) {
            this(from, to, recordPath, rename, select, cases, null);
        }

        String context(int index) {
            return present(from) ? "route " + from : "routes[" + index + "]";
        }

        Routing routing() {
            return new Routing(select, cases);
        }

        List<Destination> destinations() {
            return cases != null ? cases : List.of(new Destination(null, to, recordPath, rename, unknownFields, emptyAsNull,
                    null, null, null, null, key, keySeparator));
        }
    }

    private static final Consumer<String> FAIL_FAST = message -> { throw new IllegalArgumentException(message); };

    public static Routes load(String path) throws IOException {
        return load(path, null, LoggerFactory.getLogger(Routes.class)::warn);
    }

    // Startup fails fast. Offline callers collect diagnostics and may inspect valid
    // destinations, but must never process records if the list contains errors.
    static Routes load(String path, List<String> errors, Consumer<String> warn) throws IOException {
        var violations = new ArrayList<ValidationMessage>();
        Routes routes = read(path, errors == null ? null : errors::add, violations);
        Consumer<String> report = errors == null ? FAIL_FAST : errors::add;
        routes.validate(report, warn);
        // Prefer specific route diagnostics for structure. Retain raw type errors
        // even if Jackson bound a number as a string or a null as an absent field.
        boolean structureValid = errors == null || errors.isEmpty();
        violations.stream().filter(v -> structureValid || v.getType().equals("type"))
                .map(v -> "routes.schema.json " + v.getMessage()).distinct().forEach(report);
        return routes;
    }

    private static Routes read(String path, Consumer<String> errors, List<ValidationMessage> violations) throws IOException {
        // Duplicate keys (e.g. two "to:") are an error, not "last one wins".
        var yaml = YAMLFactory.builder().configure(StreamReadFeature.STRICT_DUPLICATE_DETECTION, errors == null).build();
        if (errors != null) reportDuplicates(yaml, path, errors);
        var mapper = new ObjectMapper(yaml);
        mapper.coercionConfigFor(Boolean.class)
                .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.String, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.EmptyString, CoercionAction.Fail);
        JsonNode config = mapper.readTree(new File(path));
        require(config != null && config.isObject(), "expected a routes configuration object");
        try (var stream = Routes.class.getResourceAsStream("/routes.schema.json")) {
            if (stream == null) throw new IOException("Missing routes.schema.json in jar");
            var grammar = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(stream);
            violations.addAll(grammar.validate(config));
        }
        for (var route : config.path("routes")) {
            var cases = route.path("cases");
            for (int i = 0; i < cases.size(); i++) {
                String context = "route " + route.path("from").asText() + " cases[" + i + "] ";
                var item = cases.path(i);
                // Binding to a record otherwise treats an explicit null like an absent key.
                for (String key : List.of("equals", "prefix", "matches", "in", "default"))
                    checkInput(!item.path(key).isNull(), context + key + " cannot be null", errors);
                if (item.has("matches"))
                    checkInput(item.get("matches").isTextual() && !item.get("matches").asText().isBlank(),
                            context + "matches needs a nonblank regex", errors);
            }
        }
        // For offline diagnostics, discard only the offending value and continue binding.
        // A recovered config always has errors and can never be used to process messages.
        while (true) {
            try {
                return mapper.treeToValue(config, Routes.class);
            } catch (JsonMappingException e) {
                var parts = e.getPath();
                if (parts.isEmpty()) throw e;
                JsonNode node = config;
                StringBuilder where = new StringBuilder();
                for (var part : parts) {
                    if (part.getFieldName() != null) where.append(' ').append(part.getFieldName());
                    else where.append('[').append(part.getIndex()).append(']');
                    if (part == parts.getLast()) break;
                    node = part.getFieldName() == null ? node.path(part.getIndex()) : node.path(part.getFieldName());
                    if (parts.size() > 2 && part == parts.get(1) && node.hasNonNull("from"))
                        where = new StringBuilder("route ").append(node.get("from").asText());
                }
                String message = where.toString().trim() + ": " + e.getOriginalMessage();
                if (errors == null) throw new IOException(message, e);
                errors.accept(message);
                var last = parts.getLast();
                if (node instanceof ObjectNode obj && last.getFieldName() != null && obj.has(last.getFieldName())) {
                    if (last.getFieldName().equals("matches") && parts.size() == 5) obj.put("matches", "a^");
                    else obj.remove(last.getFieldName());
                } else if (node instanceof ArrayNode list && last.getIndex() >= 0 && list.has(last.getIndex())) {
                    list.remove(last.getIndex());
                } else throw e;
            }
        }
    }

    private static void checkInput(boolean valid, String message, Consumer<String> errors) {
        if (errors == null) require(valid, message);
        else if (!valid) errors.accept(message);
    }

    // Jackson's strict duplicate check stops at the first key. Collect all locations offline.
    private static void reportDuplicates(YAMLFactory yaml, String path, Consumer<String> errors) throws IOException {
        var objects = new ArrayDeque<Set<String>>();
        try (var parser = yaml.createParser(new File(path))) {
            for (JsonToken t; (t = parser.nextToken()) != null; ) {
                if (t == JsonToken.START_OBJECT) objects.push(new HashSet<>());
                if (t == JsonToken.END_OBJECT) objects.pop();
                if (t == JsonToken.FIELD_NAME && !objects.peek().add(parser.currentName()))
                    errors.accept("line " + parser.currentTokenLocation().getLineNr() + " duplicate key "
                            + parser.getParsingContext().pathAsPointer() + ". Keep only one value");
            }
        }
    }

    private static void require(boolean valid, String message) {
        if (!valid) throw new IllegalArgumentException(message);
    }

    private static boolean present(String s) { return s != null && !s.isBlank(); }

    private static final java.util.regex.Pattern INVALID_TOPIC_CHAR = java.util.regex.Pattern.compile("[^a-zA-Z0-9._-]");

    static String topicProblem(String topic) {
        if (topic.isEmpty()) return "cannot be empty";
        if (topic.equals(".") || topic.equals("..")) return "is reserved by Kafka";
        if (topic.length() > 249) return "has " + topic.length() + " characters, Kafka allows at most 249";
        var invalid = INVALID_TOPIC_CHAR.matcher(topic);
        if (invalid.find()) return "contains invalid character '" + invalid.group() + "' at position " + (invalid.start() + 1);
        return null;
    }

    private static void checkTopic(String field, String topic, Consumer<String> error) {
        String problem = topicProblem(topic);
        if (problem != null) error.accept(field + " invalid Kafka topic '" + topic + "': " + problem);
    }

    static boolean validPointer(String path) {
        if (path == null) return true;
        try {
            JsonPointer.compile(path);
            // Jackson accepts unescaped tildes, which are not valid pointer escapes.
            return !path.matches("(?s).*~(?![01]).*");
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /** The input record's key, unchanged: the default. */
    static final String INPUT_KEY = "input";

    static String keyProblem(List<String> key, String separator) {
        if (key == null) return separator == null ? null : "key-separator needs a key list";
        if (key.isEmpty() || key.contains(null)) return "key needs input, a JSON Pointer or a list of JSON Pointers";
        if (key.equals(List.of(INPUT_KEY))) return separator == null ? null : "key-separator needs a key list";
        for (String pointer : key) {
            if (INPUT_KEY.equals(pointer)) return "key: input cannot be combined with XML values";
            if (!validPointer(pointer)) return "key invalid JSON Pointer: " + pointer;
        }
        if (separator != null && key.size() < 2) return "key-separator needs a key list";
        if (separator != null && separator.isEmpty()) return "key-separator cannot be empty";
        return null;
    }

    static boolean validMode(String mode) {
        return mode == null || mode.equals("drop") || mode.equals("strict")
                || mode.matches("capture:[A-Za-z_][A-Za-z_0-9]*");
    }

    void validate() {
        validate(FAIL_FAST, LoggerFactory.getLogger(Routes.class)::warn);
    }

    // Startup fails fast. Offline validation collects independent errors in the same pass.
    void validate(Consumer<String> error, Consumer<String> warn) {
        if (!present(applicationId)) error.accept("applicationId is required");
        if (!present(dlqTopic)) error.accept("dlqTopic is required");
        else checkTopic("dlqTopic", dlqTopic, error);
        if (routes == null || routes.isEmpty()) {
            error.accept("routes is empty");
            return;
        }
        Set<String> inputs = new HashSet<>();
        for (int i = 0; i < routes.size(); i++) {
            Route r = routes.get(i);
            if (r == null || !present(r.from())) {
                error.accept("routes[" + i + "] needs from");
                continue;
            }
            checkTopic("routes[" + i + "] from", r.from(), error);
            if (!inputs.add(r.from())) error.accept("duplicate from: " + r.from());
            if (r.from().equals(dlqTopic)) error.accept("DLQ used as input: " + r.from());
        }
        for (int index = 0; index < routes.size(); index++) {
            Route r = routes.get(index);
            if (r == null) continue;
            String name = r.context(index);
            boolean conditional = r.select() != null || r.cases() != null;
            if (conditional) {
                if (r.to() != null || r.recordPath() != null || r.rename() != null || r.unknownFields() != null
                        || r.emptyAsNull() != null || r.key() != null || r.keySeparator() != null)
                    error.accept(name + " cannot mix to/recordPath/rename/unknown-fields/empty-as-null/key with select/cases."
                            + " Set them on each case");
                if (!present(r.select()) || r.cases() == null || r.cases().isEmpty())
                    error.accept(name + " needs select and nonempty cases");
                if (!"@root".equals(r.select()) && !validPointer(r.select()))
                    error.accept(name + " select invalid JSON Pointer: " + r.select());
                if (r.cases() == null) continue;
                Routing.validate(r, name, error, warn);
            }
            var destinations = r.destinations();
            for (int i = 0; i < destinations.size(); i++) {
                Destination d = destinations.get(i);
                if (d == null) continue;
                String context = name + (conditional ? " cases[" + i + "]" : "");
                if (!present(d.to())) error.accept(context + " needs to");
                else checkTopic(context + " to", d.to(), error);
                String edge = present(d.to()) ? context + " -> " + d.to() : context;
                if (present(d.to()) && (inputs.contains(d.to()) || d.to().equals(dlqTopic))) error.accept(edge + " overlaps input or DLQ");
                if (!validMode(d.unknownFields()))
                    error.accept(edge + " invalid unknown-fields: expected drop, strict or capture:<field>");
                if (!validPointer(d.recordPath()))
                    error.accept(edge + " recordPath invalid JSON Pointer: " + d.recordPath());
                String keyProblem = keyProblem(d.key(), d.keySeparator());
                if (keyProblem != null) error.accept(edge + " " + keyProblem);
            }
        }
    }
}
