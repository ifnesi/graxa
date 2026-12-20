package io.graxa.convert;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class RoutesTest {
    @TempDir Path dir;

    private Routes load(String yaml) throws IOException {
        return Routes.load(Files.writeString(dir.resolve("routes.yaml"), yaml).toString());
    }

    private static final String BASE = "applicationId: app\ndlqTopic: dead\nroutes: ";

    @ParameterizedTest
    @ValueSource(strings = {
            "[]", "[{from: ' ', to: out}]", "[{from: a, to: ' '}]",
            "[{from: a, to: b}, {from: a, to: c}]",
            "[{from: a, to: a}]", "[{from: a, to: b}, {from: b, to: c}]",
            "[{from: dead, to: a}]", "[{from: a, to: dead}]",
            "[{from: a, to: b, recordPath: bad}]", "[{from: a, to: b, recordPath: /bad~3}]",
            "[{from: a}]", "[{from: a, select: /x}]", "[{from: a, cases: [{equals: x, to: b}]}]",
            "[{from: a, select: /x, cases: []}]",
            "[{from: a, select: bad, cases: [{equals: x, to: b}]}]",
            "[{from: a, to: b, select: /x, cases: [{equals: x, to: c}]}]",
            "[{from: a, rename: {}, select: /x, cases: [{equals: x, to: c}]}]",
            "[{from: a, recordPath: /r, select: /x, cases: [{equals: x, to: c}]}]",
            "[{from: a, select: /x, cases: [{equals: x, to: b}, {equals: x, to: c}]}]",
            "[{from: a, select: /x, cases: [{to: b}]}]",
            "[{from: a, select: /x, cases: [{equals: x, to: ' '}]}]",
            "[{from: a, select: /x, cases: [{equals: x, to: dead}]}]",
            "[{from: a, select: /x, cases: [{equals: x, to: b}]}, {from: b, to: c}]",
            "[{from: a, select: /x, cases: [{equals: x, to: b, recordPath: bad}]}]"
    })
    void rejectsInvalidRoutes(String routes) {
        assertThrows(IllegalArgumentException.class, () -> load(BASE + routes));
    }

    @ParameterizedTest
    @ValueSource(strings = {"app", "dead"})
    void rejectsBlankSettings(String setting) {
        assertThrows(IllegalArgumentException.class,
                () -> load(BASE.replace(": " + setting, ": ' '") + "[{from: a, to: b}]"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "from: true, to: out",
            "from: in, to: 123",
            "from: in, to: out, rename: {id: 123}",
            "from: in, select: /type, cases: [{in: [abc, 42], to: out}]"
    })
    void startupRejectsCoercibleScalars(String fields) {
        var failure = assertThrows(IllegalArgumentException.class, () -> load(BASE + "[{" + fields + "}]"));
        assertTrue(failure.getMessage().contains("routes.schema.json"), failure::getMessage);
    }

    @Test void acceptsQuotedNamesAndKafkaLengthBoundary() throws IOException {
        String name = "X_9.-" + "x".repeat(244);
        var route = load(BASE + "[{from: '123', to: '" + name + "'}]").routes().getFirst();
        assertEquals("123", route.from());
        assertEquals(name, route.to());
        assertThrows(IllegalArgumentException.class, () -> load(BASE + "[{from: in, to: '" + name + "x'}]"));
    }

    @Test void rejectsInvalidTopicNamesAtStartup() {
        String valid = BASE + "[{from: input, to: output}]";
        for (String config : new String[]{valid.replace("dead", "'..'"), valid.replace("input", "bad/input"),
                valid.replace("output", "bad output"), BASE + "[{from: input, select: /x, cases: [{equals: x, to: '.'}]}]"}) {
            var failure = assertThrows(IllegalArgumentException.class, () -> load(config));
            assertTrue(failure.getMessage().contains("invalid Kafka topic"), failure::getMessage);
        }
    }

    @Test void rejectsUnknownKeys() {
        assertThrows(IOException.class, () -> load(BASE + "[{from: a, to: b, typo: x}]"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "[{from: a, to: b, to: c}]",
            "[{from: a, select: /x, select: /y, cases: [{equals: x, to: b}]}]",
            "[{from: a, to: b, rename: {f: x, f: y}}]"})
    void rejectsDuplicateKeys(String routes) {
        assertThrows(IOException.class, () -> load(BASE + routes));
    }

    @Test void routesYamlExamplesLoad() throws IOException {
        Routes r = load(Files.readString(Path.of("src/test/resources/routes-examples.yaml")));
        assertEquals(3, r.routes().size());
        assertEquals(2, r.routes().get(1).cases().size());
        assertEquals("@root", r.routes().get(2).select());
    }

    @Test void mixedRoutesCanShareOutputs() throws IOException {
        assertEquals(2, load(BASE + """
                [{from: a, to: out}, {from: b, select: '@root', cases: [{equals: Event, to: out}]}]
                """).routes().size());
    }

    @Test void unknownFieldsYaml() throws IOException {
        var routes = load(BASE + "[{from: a, to: b, unknown-fields: capture:extras}]");
        assertEquals("capture:extras", routes.routes().getFirst().destinations().getFirst().unknownFields());
        for (String mode : new String[]{"capture:", "other", "capture:bad-name"}) {
            var error = assertThrows(IllegalArgumentException.class,
                    () -> load(BASE + "[{from: a, to: b, unknown-fields: '" + mode + "'}]"));
            assertTrue(error.getMessage().contains("route a -> b"));
        }
    }

    @Test void dlqCopyRecordIsAnOptionalBoolean() throws IOException {
        String routes = "[{from: a, to: b}]";
        assertFalse(load(BASE + routes).copyRecord(), "omitted: headers only, as a share group's default");
        assertFalse(load("dlqCopyRecord: false\n" + BASE + routes).copyRecord());
        assertTrue(load("dlqCopyRecord: true\n" + BASE + routes).copyRecord());
        for (String invalid : new String[]{"1", "'true'", "invalid", "''"})
            assertThrows(IOException.class, () -> load("dlqCopyRecord: " + invalid + "\n" + BASE + routes), invalid);
        assertTrue(assertThrows(IllegalArgumentException.class, () -> load("dlqCopyRecord: null\n" + BASE + routes))
                .getMessage().contains("$.dlqCopyRecord: null found, boolean expected"));
    }

    @Test void emptyAsNullRequiresBooleanAndBelongsInsideCases() {
        for (String invalid : new String[]{"1", "'false'", "invalid", "''"})
            assertThrows(IOException.class, () -> load(BASE + "[{from: a, to: b, empty-as-null: " + invalid + "}]"));
        assertThrows(IllegalArgumentException.class, () -> load(BASE +
                "[{from: a, select: /type, empty-as-null: false, cases: [{equals: x, to: b}]}]"));
    }
}
