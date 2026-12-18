package io.graxa.convert;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class OfflineToolsTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String FIXTURES = "../examples/logistics/samples";
    private static final String SUBJECT = "shipments-value";
    private static final String SCHEMA = """
            {"type":"record","name":"Event","fields":[
              {"name":"uid","type":"string"},
              {"name":"type","type":["null","string"],"default":null},
              {"name":"extras","type":["null",{"type":"map","values":"string"}],"default":null}
            ]}""";
    @TempDir Path dir;
    private final ByteArrayOutputStream stdout = new ByteArrayOutputStream();
    private final ByteArrayOutputStream stderr = new ByteArrayOutputStream();
    private final PrintStream out = new PrintStream(stdout, true, UTF_8);
    private final PrintStream err = new PrintStream(stderr, true, UTF_8);

    private String write(String name, String data) throws IOException {
        return Files.writeString(dir.resolve(name), data).toString();
    }

    private String routes(String yaml) throws IOException {
        return write("config.yaml", "applicationId: sample\ndlqTopic: dead\nroutes:\n" + yaml);
    }

    private int validate(String file) {
        return ValidateRoutes.run(new String[]{file, "--schemas", dir.toString()}, out, err);
    }

    private JsonNode dry(String config, String... files) throws IOException {
        stdout.reset();
        var args = new ArrayList<>(List.of(config, "--schemas", dir.toString(), "--from", "xml"));
        args.addAll(List.of(files));
        assertEquals(0, DryRun.run(args.toArray(String[]::new), out, err), stderr::toString);
        return JSON.readTree(stdout.toByteArray());
    }

    @Test void generatedManifestUsesRealSubjectAndConvertsAllFixturesOffline() throws Exception {
        SuggestSchema.run("--from", "xml", "--to", "shipments", "--timestamps", "--cfk",
                "--unknown-fields", "capture:extras", "--out", dir.toString(), FIXTURES);
        String config = write("config.yaml", Files.readString(dir.resolve("routes.yaml"))
                + "applicationId: sample\ndlqTopic: dead\n");
        assertEquals(0, validate(config), stderr::toString);
        Files.delete(dir.resolve(SUBJECT + ".avsc")); // resolve only the Schema CR and ConfigMap
        assertEquals(0, validate(config), stderr::toString);
        var files = new ArrayList<String>();
        files.add("--summary");
        try (var listing = Files.list(Path.of(FIXTURES))) {
            listing.map(Path::toString).filter(f -> f.endsWith(".xml")).sorted().forEach(files::add);
        }
        assertEquals(11, files.size());
        var summary = dry(config, files.toArray(String[]::new));
        assertEquals(10, summary.path("files").intValue());
        assertEquals(10, summary.at("/destinations/shipments").intValue());
        assertTrue(summary.get("reasons").isEmpty());
        assertTrue(summary.get("unknownFields").isEmpty());
        var detail = dry(config, files.get(1));
        assertEquals("shipments", detail.get("to").asText());
        assertEquals("1.2", detail.at("/record/schemaVersion").asText());
        assertEquals("2026-12-14T06:42:00Z", detail.at("/record/occurredAt").asText());
        assertEquals("9811000", detail.at("/record/extensions/vessel/imo").asText());
        var encoded = dry(config, "--avro-json", files.get(1));
        assertEquals("1.2", encoded.at("/record/schemaVersion/string").asText());
        assertEquals(1797230520000L, encoded.at("/record/occurredAt/long").longValue());
        assertTrue(detail.get("extras").isEmpty());
        assertTrue(stderr.toString().isEmpty(), stderr::toString);
    }

    @Test void validatesTheRepositoryExamplesWithoutRegistry() {
        assertEquals(0, ValidateRoutes.run(new String[]{"../examples/routes.yaml", "--schemas", "../examples/schemas"},
                out, err), stderr::toString);
    }

    @Test void collectsIndependentStartupErrorsWithCaseLocations() throws Exception {
        write("out-value.avsc", SCHEMA);
        String config = routes("""
                - from: xml
                  select: bad
                  cases:
                    - {prefix: a, to: out, rename: {typo: x}}
                    - {equals: b, to: out, unknown-fields: capture:uid}
                    - {in: [c], to: out, rename: {extras: '#text'}}
                    - {default: true, to: missing}
                - {from: second, to: xml, recordPath: /~2}
                """);
        assertEquals(1, validate(config));
        String text = stderr.toString(UTF_8);
        assertTrue(text.contains("route xml select invalid JSON Pointer"), text);
        assertTrue(text.contains("cases[0] -> out: unknown rename field: typo"), text);
        assertTrue(text.contains("cases[1] -> out: unknown-fields capture field uid"), text);
        assertTrue(text.contains("cases[2] -> out: Event.extras: #text requires a scalar"), text);
        assertTrue(text.contains("cases[3] -> missing: missing schema for missing-value"), text);
        assertTrue(text.contains("overlaps input or DLQ"), text);
        assertTrue(text.contains("invalid JSON Pointer: /~2"), text);
        assertTrue(text.lines().allMatch(s -> s.startsWith("ERROR ")), text);
    }

    @Test void badRegexIsOneDiagnosticAndShadowingIsAWarning() throws Exception {
        write("out.avsc", SCHEMA);
        assertEquals(1, validate(routes("- {from: xml, select: /type, cases: [{matches: '[', to: out}]}")));
        assertEquals(1, stderr.toString().lines().count());
        assertTrue(stderr.toString().contains("route xml cases[0] matches"), stderr::toString);
        stderr.reset();
        assertEquals(0, validate(routes("""
                - from: xml
                  select: /type
                  cases: [{prefix: a, to: out}, {equals: a-b, to: out}]
                """)));
        assertTrue(stderr.toString().contains("WARN route xml cases[1] is unreachable"));
    }

    @Test void explainsFirstMatchDefaultAndDlqAndCountsUnknownPathsInAllModes() throws Exception {
        write("out-value.avsc", SCHEMA);
        var config = routes("""
                - from: xml
                  select: /type
                  cases:
                    - {prefix: a-, to: out, unknown-fields: capture:extras}
                    - {in: [b, c], to: out, unknown-fields: strict}
                    - {default: true, to: out}
                """);
        String a = write("a.xml", "<e type='a-1' uid='01' x='1'/>");
        String b = write("b.xml", "<e type='b' uid='02' x='2'/>");
        String c = write("c.xml", "<e type='z' uid='03' x='3' y='1'/>");
        String missing = write("missing.xml", "<e uid='04'/>");
        String broken = write("broken.xml", "<e>");
        var capture = dry(config, a);
        assertEquals("a-1", capture.get("selector").asText());
        assertEquals("a-", capture.at("/matcher/prefix").asText());
        assertEquals("01", capture.at("/record/uid").asText());
        assertEquals("1", capture.at("/extras/@x").asText());
        var strict = dry(config, b);
        assertEquals(1, strict.get("case").intValue());
        assertEquals("UNKNOWN_FIELDS", strict.get("reason").asText());
        assertEquals("Unknown fields: @x", strict.get("message").asText());
        assertTrue(dry(config, c).at("/matcher/default").booleanValue());
        var absent = dry(config, missing);
        assertEquals("SELECTOR_MISSING", absent.get("reason").asText());
        assertFalse(absent.has("to"));
        assertFalse(absent.has("matcher"));
        var summary = dry(config, a, b, c, missing, broken, "--summary");
        assertEquals(JSON.readTree("""
                {"files":5,"destinations":{"out":2},
                "reasons":{"SELECTOR_MISSING":1,"UNKNOWN_FIELDS":1,"XML_MALFORMED":1},
                "unknownFields":{"@x":3,"@y":1}}"""), summary);
        assertEquals(1, stdout.toString().lines().count());
    }

    @Test void matchesActualDlqMessageEvenAtUtf8HeaderLimit() throws Exception {
        write("out-value.avsc", SCHEMA);
        String config = routes("- {from: xml, to: out, rename: {uid: '" + "船".repeat(500) + "'}}");
        String xml = "<e type='x'/>";
        var detail = dry(config, write("a.xml", xml));
        var input = ValidateRoutes.prepare(config, dir, err).get("xml");
        var result = input.processor().process(xml, XmlToAvro::parse, null);
        var headers = DeadLetter.headers(new RecordHeaders(), result, "app", "xml", 0, 0, 0, 0);
        var bytes = headers.lastHeader(DeadLetter.PREFIX + "exception.message").value();
        assertEquals("FIELD_MISSING", detail.get("reason").asText());
        assertTrue(bytes.length >= 1022 && bytes.length <= 1024);
        assertEquals(new String(bytes, UTF_8), detail.get("message").asText());
    }

    @Test void dryRunExpandsDirectoriesInPlaceAndSortsNestedXmlFiles() throws Exception {
        write("out-value.avsc", SCHEMA);
        String config = routes("- {from: xml, to: out}");
        Files.createDirectories(dir.resolve("samples/a nested"));
        String last = write("samples/z.xml", "<e uid='z'/>");
        String nested = write("samples/a nested/b.XML", "<e uid='b'/>");
        write("samples/ignore.txt", "not XML");
        String first = write("explicit.data", "<e uid='x'/>");
        String folder = dir.resolve("samples").toString();
        dry(config, first, folder);
        var paths = new ArrayList<String>();
        for (String line : stdout.toString(UTF_8).lines().toList())
            paths.add(JSON.readTree(line).get("file").asText());
        assertEquals(List.of(first, nested, last), paths);
        assertEquals(2, dry(config, "--summary", folder).path("files").intValue());
    }

    @Test void noMatchReportsSelectorAndKeepsGoingAfterBadInput() throws Exception {
        write("out-value.avsc", SCHEMA);
        String config = routes("- {from: xml, select: '@root', cases: [{matches: 'e[0-9]', to: out}]}");
        dry(config, write("x.xml", "<x/>"), write("e.xml", "<e1 uid='02'/>"));
        var lines = stdout.toString().lines().toList();
        assertEquals(2, lines.size());
        var first = JSON.readTree(lines.getFirst());
        assertEquals("x", first.path("selector").asText());
        assertEquals("SELECTOR_UNKNOWN", first.path("reason").asText());
        assertEquals("e[0-9]", JSON.readTree(lines.getLast()).at("/matcher/matches").asText());
    }

    @Test void failsOnBrokenReferencesAndConflictingSchemas() throws Exception {
        String config = routes("- {from: xml, to: out}");
        write("schema.yaml", "kind: Schema\nspec: {name: out-value, data: {format: avro, configRef: cfg}}");
        assertEquals(1, validate(config));
        assertTrue(stderr.toString().contains("supply ConfigMap cfg"));
        write("configmap.yaml", "kind: ConfigMap\nmetadata: {name: cfg}\ndata:\n  schema: |\n" + SCHEMA.indent(4));
        write("out-value.avsc", SCHEMA.replace("Event", "Other"));
        assertEquals(1, validate(config));
        assertTrue(stderr.toString().contains("conflicting schemas"));
    }

    @Test void strictSummaryIncludesPathsBeyondTheDlqCap() throws Exception {
        write("out.avsc", SCHEMA);
        String config = routes("- {from: xml, to: out, unknown-fields: strict}");
        var xml = new StringBuilder("<e uid='01'>");
        for (int i = 0; i < 200; i++) xml.append("<extra").append(i).append("/>");
        String file = write("many.xml", xml.append("</e>").toString());
        var detail = dry(config, file);
        assertTrue(detail.get("message").asText().endsWith(" more"));
        var summary = dry(config, "--summary", file);
        assertEquals(200, summary.get("unknownFields").size());
        assertEquals(1, summary.at("/unknownFields/extra99").intValue());
        assertEquals(1, summary.at("/reasons/UNKNOWN_FIELDS").intValue());
    }

    @Test void reportsUnknownInputsAndBadArgumentsWithoutReadingSamples() throws Exception {
        write("out.avsc", SCHEMA);
        String config = routes("- {from: xml, to: out}");
        assertEquals(1, DryRun.run(new String[]{config, "--schemas", dir.toString(),
                "--from", "missing", "nonexistent.xml"}, out, err));
        assertTrue(stderr.toString().contains("unknown --from missing"));
        assertEquals(1, DryRun.run(new String[]{}, out, err));
        assertEquals(1, ValidateRoutes.run(new String[]{}, out, err));
    }

    @Test void reportsTopicAndTypeErrorsAlongsideIndependentSchemaErrors() throws Exception {
        String config = write("config.yaml", """
                applicationId: app
                dlqTopic: '..'
                routes:
                  - {from: bad/input, to: bad output}
                  - from: good
                    select: /type
                    cases:
                      - {equals: 42, to: '.'}
                      - {default: true, to: missing}
                """);
        assertEquals(1, validate(config));
        var messages = stderr.toString(UTF_8);
        for (var part : List.of("dlqTopic invalid Kafka topic", "routes[0] from invalid Kafka topic",
                "route bad/input to invalid Kafka topic", "route good cases[0] to invalid Kafka topic",
                "routes.schema.json", "equals", "missing schema for missing-value"))
            assertTrue(messages.contains(part), messages);
        assertFalse(messages.contains("missing schema for bad output"), messages);
    }

    @Test void checksRawYamlBeforeJacksonCanCoerceScalars() throws Exception {
        write("out.avsc", SCHEMA);
        assertEquals(1, validate(routes("- {from: xml, select: /type, cases: [{equals: 12, to: out}, {prefix: 3, to: out}]}")));
        String messages = stderr.toString(UTF_8);
        assertTrue(messages.contains("routes.schema.json"), messages);
        assertTrue(messages.contains("equals") && messages.contains("prefix"), messages);
    }

    @Test void reportsEveryBadFieldEvenWhenTheMatcherAndOtherRoutesAreInvalid() throws Exception {
        write("out.avsc", SCHEMA.replace("uid", "navStatus"));
        String config = routes("""
                - from: xml
                  select: /type
                  cases:
                    - matches: '['
                      to: out
                      typo: true
                      unknown-fields: capture:extrs
                      rename: {navstatus: nav-status, typ: type, nowhere: ' '}
                    - {matches: '(', to: out, unknown-fields: capture:EXTRAS}
                - {from: other, to: absent, bad: key, recordPath: invalid}
                """);
        assertEquals(1, validate(config));
        var text = stderr.toString(UTF_8);
        for (var part : List.of("cases[0] matches", "cases[1] matches", "cases[0] typo", "route other bad",
                "navstatus. Did you mean navStatus?", "typ. Did you mean type?", "extrs. Did you mean extras?",
                "EXTRAS. Did you mean extras?", "unknown rename field: nowhere", "rename nowhere: XML name",
                "missing schema for absent-value", "invalid JSON Pointer: invalid"))
            assertTrue(text.contains(part), () -> part + " missing from " + text);
        assertEquals(12, text.lines().count(), text);
    }

    @Test void duplicateKeysAndStructuralErrorsDoNotHideEachOther() throws Exception {
        var config = routes("""
                - {from: xml, to: a, to: b, rename: {a: x, a: y}}
                - {from: xml, select: /type, cases: [{prefix: ' ', in: ['', ' '], to: c}]}
                """);
        assertEquals(1, validate(config));
        String text = stderr.toString();
        assertEquals(2, text.lines().filter(line -> line.contains("duplicate key")).count(), text);
        for (var part : List.of("duplicate from", "needs exactly one", "prefix needs", "in[0]", "in[1]", "missing schema"))
            assertTrue(text.contains(part), text);
    }

    @Test void plainJsonUsesActualUnionBranchesAndLogicalTypesInsideCollections() throws Exception {
        write("out.avsc", """
                {"type":"record","name":"Test","namespace":"ns","fields":[
                  {"name":"items","type":{"type":"array","items":["null",{"type":"record","name":"Item","fields":[
                    {"name":"string","type":"string"},{"name":"n","type":"long"}]}]}},
                  {"name":"times","type":{"type":"map","values":["null",{"type":"long","logicalType":"timestamp-micros"}]}},
                  {"name":"absent","type":["null","string"]}]}""");
        var config = routes("- {from: xml, to: out}");
        String file = write("x.xml", "<e><items string='text' n='42'/><times x='1969-12-31T23:59:59.999999Z'/></e>");
        assertEquals(JSON.readTree("""
                {"items":[{"string":"text","n":42}],"times":{"x":"1969-12-31T23:59:59.999999Z"},"absent":null}
                """), dry(config, file).get("record"));
        var encoded = dry(config, "--avro-json", file);
        assertEquals(-1L, encoded.at("/record/times/x/long").asLong());
        assertEquals("text", encoded.at("/record/items/0/ns.Item/string").asText());
        assertEquals(dry(config, "--summary", file), dry(config, "--summary", "--avro-json", file));
    }

    @Test void offlineHelpIsSuccessfulWithExamples() {
        String[] args = {"--help"};
        assertEquals(0, ValidateRoutes.run(args, out, err));
        assertEquals(0, DryRun.run(args, out, err));
        assertEquals(2, stdout.toString().lines().filter(s -> s.startsWith("Usage:")).count());
        assertEquals(2, stdout.toString().lines().filter(s -> s.startsWith("Example:")).count());
        assertTrue(stderr.toString().isEmpty());
    }
}
