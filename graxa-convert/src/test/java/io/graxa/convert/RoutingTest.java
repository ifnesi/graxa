package io.graxa.convert;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class RoutingTest {
    @TempDir Path dir;

    private Routes.Route load(String cases) throws IOException {
        var file = Files.writeString(dir.resolve("routes.yaml"), """
                applicationId: app
                dlqTopic: dead
                routes:
                  - from: shipments-xml
                    select: /type
                    cases: [%s]
                """.formatted(cases));
        return Routes.load(file.toString()).routes().getFirst();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{prefix: a, default: null, to: a}", "{equals: a, matches: '', to: a}",
            "{prefix: a, equals: a, to: a}", "{in: [a], matches: a, to: a}",
            "{default: true, prefix: a, to: a}", "{default: false, to: a}",
            "{default: true, to: a}, {default: true, to: b}",
            "{default: true, to: a}, {in: [a], to: b}",
            "{in: [], to: a}", "{in: [a, ' '], to: a}", "{in: [null], to: a}",
            "{prefix: ' a', to: a}", "{prefix: '', to: a}", "{matches: ' ', to: a}"
    })
    void rejectsInvalidCasesWithContext(String cases) {
        var error = assertThrows(IllegalArgumentException.class, () -> load(cases));
        assertTrue(error.getMessage().contains("route shipments-xml cases[0]"), error::getMessage);
    }

    @Test void rejectsMalformedRegexAtStartup() {
        var error = assertThrows(IOException.class, () -> load("{matches: '[abc', to: out}"));
        assertTrue(error.getMessage().contains("matches"), error::getMessage);
        assertTrue(error.getMessage().contains("Unclosed character class"), error::getMessage);
    }

    @Test void usesFirstMatchAndKeepsUnknownSelectorErrorWithoutDefault() throws Exception {
        var route = load("{prefix: TRANSPORT.DEPA, to: first}, {in: [TRANSPORT.DEPA.ACT, b], to: second}, {matches: 'c-[0-9]+', to: third}");
        var routing = route.routing();
        assertEquals(new Routing.Selection(0, "TRANSPORT.DEPA.ACT"), routing.select(XmlToAvro.parse("<e type=' TRANSPORT.DEPA.ACT '/>")));
        assertEquals(1, routing.select(XmlToAvro.parse("<e type='b'/>")).index());
        assertEquals(2, routing.select(XmlToAvro.parse("<e type='c-123'/>")).index());
        for (String value : new String[]{"transport.depa", "c-1x", "xc-1"}) {
            var error = assertThrows(ConversionException.class,
                    () -> routing.select(XmlToAvro.parse("<e type='" + value + "'/>")));
            assertEquals(ConversionException.Reason.SELECTOR_UNKNOWN, error.reason());
        }
    }

    @Test @ResourceLock(Resources.SYSTEM_ERR)
    void warnsOnlyWhenEveryValueIsCovered() throws Exception {
        var log = new ByteArrayOutputStream();
        var previous = System.err;
        try (var stream = new PrintStream(log, true, UTF_8)) {
            System.setErr(stream);
            load("""
                    {prefix: a-, to: out}, {equals: b, to: out}, {in: [c, d], to: out},
                    {equals: a-u-S, to: out}, {prefix: a-u, to: out}, {in: [a-f, b, c], to: out},
                    {equals: d, to: out}, {matches: '^a-[A-Z]+$', to: out},
                    {in: [a-f, other], to: out}, {matches: 'a-.*|z', to: out}, {default: true, to: out}
                    """);
        } finally {
            System.setErr(previous);
        }
        String warnings = log.toString(UTF_8);
        assertEquals(5, warnings.lines().filter(line -> line.contains("unreachable")).count(), warnings);
        for (int i = 3; i <= 7; i++)
            assertTrue(warnings.contains("route shipments-xml cases[" + i + "] is unreachable"), warnings);
    }

    @ParameterizedTest
    @ValueSource(strings = {"a(?=b)", "(a)\\1"})
    void rejectsUnsupportedRegexAtStartupAndOffline(String pattern) {
        var error = assertThrows(IOException.class, () -> load("{matches: '" + pattern + "', to: out}"));
        assertTrue(error.getMessage().contains("Invalid RE2 regex"), error::getMessage);
        var diagnostics = new ByteArrayOutputStream();
        assertEquals(1, ValidateRoutes.run(new String[]{dir.resolve("routes.yaml").toString(), "--schemas", dir.toString()},
                System.out, new PrintStream(diagnostics)));
        assertTrue(diagnostics.toString().contains("Invalid RE2 regex"), diagnostics::toString);
    }

    @Test void prefixMatchesOnlyAtStartOfTrimmedElementText() throws IOException {
        var routing = load("{prefix: abc, to: hit}, {default: true, to: miss}").routing();
        assertEquals(0, routing.select(XmlToAvro.parse("<e><type lang='en'> abc-1 </type></e>")).index());
        assertEquals(1, routing.select(XmlToAvro.parse("<e><type lang='abc'>xabc</type></e>")).index());
    }

    @Test void malformedXmlIdentifiesTheUndeclaredEntity() {
        var error = assertThrows(ConversionException.class, () -> XmlToAvro.parse("<id>1 &bogus; </id>"));
        assertEquals(ConversionException.Reason.XML_MALFORMED, error.reason());
        assertTrue(DeadLetter.message(error).contains("bogus"), error::getMessage);
    }

    @Test void unexpectedRuntimeFailureRejectsOnlyThatRecord() throws IOException {
        var processor = new RouteProcessor(load("{equals: a, to: out}"), java.util.List.of());
        var result = processor.process("<x/>", xml -> { throw new IllegalStateException("unexpected state"); }, null);
        assertEquals("<x/>", result.xml());
        assertEquals(ConversionException.Reason.VALUE_INVALID, result.error().reason());
        assertTrue(result.error().getMessage().contains("IllegalStateException: unexpected state"));
        assertThrows(AssertionError.class, () -> processor.process("<x/>", xml -> { throw new AssertionError(); }, null));
    }
}
