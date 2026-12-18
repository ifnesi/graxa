package io.graxa.convert;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.regex.Pattern;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class ConfigReferenceTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());
    private static final Pattern BLOCK = Pattern.compile(
            "(?ms)^\\*\\*`([a-zA-Z0-9_.-]+)`\\*\\*\\R\\R^```(?:yaml|json|xml)\\R(.*?)^```$");
    private final JsonSchema grammar = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
            .getSchema(JSON.readTree(Path.of("routes.schema.json").toFile()));
    @TempDir Path dir;

    ConfigReferenceTest() throws Exception {}

    @Test void everyWorkedExampleValidatesAndReplaysExactly() throws Exception {
        String doc = Files.readString(Path.of("WORKED-EXAMPLES.md"));
        var reasons = EnumSet.noneOf(ConversionException.Reason.class);
        int examples = 0, inputs = 0;
        for (String section : doc.split("(?m)^### (?=\\d+\\. )")) {
            if (!Character.isDigit(section.charAt(0))) continue;
            var files = new HashMap<String, String>();
            var matcher = BLOCK.matcher(section);
            while (matcher.find())
                assertNull(files.put(matcher.group(1), matcher.group(2)), "duplicate filename " + matcher.group(1));
            var work = Files.createDirectory(dir.resolve("example-" + ++examples));
            for (var entry : files.entrySet()) Files.writeString(work.resolve(entry.getKey()), entry.getValue());
            String routes = files.get("routes.yaml");
            assertNotNull(routes, section);
            var config = YAML.readTree(routes);
            if ("carrier-feed".equals(config.at("/routes/0/from").asText())) {
                for (String kind : java.util.List.of("transport", "other")) {
                    var args = new java.util.ArrayList<>(java.util.List.of("--from", "carrier-feed", "--select", "/eventType",
                            "--prefix", "TRANSPORT.", "--to", "carrier." + kind, "--name", "Milestone", "--namespace",
                            "com.example.carrier." + kind, "--timestamps", "--unknown-fields", "capture:extras", "--out",
                            work.resolve(kind).toString(), work.resolve("sample.xml").toString(), work.resolve("other.xml").toString()));
                    if (kind.equals("other")) args.add("--default");
                    SuggestSchema.run(args.toArray(String[]::new));
                    String subject = "carrier." + kind + "-value.avsc";
                    assertEquals(JSON.readTree(files.get(subject)), JSON.readTree(work.resolve(kind).resolve(subject).toFile()));
                }
            }
            var violations = grammar.validate(config);
            assertTrue(violations.isEmpty(), () -> routes + violations);
            String path = work.resolve("routes.yaml").toString();
            var stdout = new ByteArrayOutputStream();
            var stderr = new ByteArrayOutputStream();
            var out = new PrintStream(stdout, true, UTF_8);
            var err = new PrintStream(stderr, true, UTF_8);
            assertEquals(0, ValidateRoutes.run(new String[]{path, "--schemas", work.toString()}, out, err), stderr::toString);
            assertTrue(files.containsKey("sample.xml"));
            for (String name : files.keySet()) {
                if (!name.endsWith(".xml")) continue;
                inputs++;
                stdout.reset();
                String xml = work.resolve(name).toString();
                String[] args = {path, "--schemas", work.toString(), "--from", config.at("/routes/0/from").asText(), xml};
                assertEquals(0, DryRun.run(args, out, err), stderr::toString);
                assertEquals(1, stdout.toString(UTF_8).lines().count());
                var actual = (ObjectNode) JSON.readTree(stdout.toByteArray());
                assertEquals(xml, actual.get("file").asText());
                actual.put("file", name); // docs run from the example directory
                assertEquals(JSON.readTree(files.get(name + ".json")), actual, "example " + examples + " " + name);
                if (actual.has("reason")) reasons.add(ConversionException.Reason.valueOf(actual.get("reason").asText()));
            }
            assertTrue(stderr.toString().isEmpty(), stderr::toString);
        }
        assertEquals(8, examples);
        assertEquals(19, inputs);
        assertEquals(examples, doc.lines().filter("```yaml"::equals).count());
        assertEquals(inputs, doc.lines().filter("```xml"::equals).count());
        // OUTPUT_TOO_LARGE needs a record over the producer's limit: RobustnessAuditTest covers it.
        assertEquals(EnumSet.complementOf(EnumSet.of(ConversionException.Reason.OUTPUT_TOO_LARGE)), reasons);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{from: a}", "{from: a, to: b, typo: true}", "{from: a, to: b, recordPath: /~2}",
            "{from: a, to: b, unknown-fields: capture:bad-name}", "{from: a, to: b, empty-as-null: 'false'}",
            "{from: a, to: b, rename: {k: '#other'}}", "{from: a, select: /type, cases: []}",
            "{from: a, to: b, select: /x, cases: [{equals: x, to: c}]}",
            "{from: a, select: /type, cases: [{prefix: a, equals: x, to: b}]}",
            "{from: a, select: /type, cases: [{in: [], to: b}]}",
            "{from: a, select: /type, cases: [{default: true, to: b}, {default: true, to: c}]}",
            "{from: a, select: /type, cases: [{default: false, to: b}]}"
    })
    void grammarAndRuntimeRejectInvalidShapes(String route) throws Exception {
        String text = "applicationId: app\ndlqTopic: dead\nroutes: [" + route + "]";
        assertFalse(grammar.validate(YAML.readTree(text)).isEmpty(), route);
        Path file = Files.writeString(dir.resolve("routes.yaml"), text);
        String schema = """
                {"type":"record","name":"Test","fields":[{"name":"k","type":"string"}]}
                """;
        Files.writeString(dir.resolve("b-value.avsc"), schema);
        Files.writeString(dir.resolve("c-value.avsc"), schema);
        var sink = new PrintStream(new ByteArrayOutputStream());
        assertEquals(1, ValidateRoutes.run(new String[]{file.toString(), "--schemas", dir.toString()}, sink, sink), route);
    }
}
