package io.graxa.convert;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.HashMap;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;

import static org.junit.jupiter.api.Assertions.*;

/** Configuration and lifecycle (plan section 4.5, test 13). Output is tested with conversion. */
class ConvertXmlConfigTest {
    static final String XSD = "../examples/logistics/xsd/shipment-event.xsd";
    static final String FIXTURES = "src/test/resources/xsd/";

    private final ConvertXml<SourceRecord> smt = new ConvertXml.Value<>();

    private static Map<String, String> props(String... pairs) {
        var map = new HashMap<String, String>();
        for (int i = 0; i < pairs.length; i += 2) map.put(pairs[i], pairs[i + 1]);
        return map;
    }

    private String fails(String... pairs) {
        return assertThrows(ConfigException.class, () -> smt.configure(props(pairs))).getMessage();
    }

    private static void contains(String message, String... parts) {
        for (String part : parts) assertTrue(message.contains(part), message);
    }

    /** What the action logged: slf4j-simple writes to the current System.err. */
    private static String logged(Runnable action) {
        PrintStream original = System.err;
        var buffer = new ByteArrayOutputStream();
        System.setErr(new PrintStream(buffer, true, UTF_8));
        try { action.run(); } finally { System.setErr(original); }
        return buffer.toString(UTF_8);
    }

    @Test void schemalessByDefault() {
        smt.configure(props());
        assertNull(smt.typed());
        String log = logged(() -> smt.configure(props(ConvertXml.RECORD_PATH, "/Document/FIToFICstmrCdtTrf/CdtTrfTxInf")));
        assertNull(smt.typed());
        contains(log, "schemaless mode, record.path '/Document/FIToFICstmrCdtTrf/CdtTrfTxInf'");
    }

    @Test void typedFromTheXsd() {
        smt.configure(props(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent"));
        assertEquals("ShipmentEvent", smt.typed().root());
        assertEquals("ShipmentEvent", smt.typed().schema().name());
    }

    @Test void startupLogHasTheFingerprintAndTheXsdReportButNoXml() {
        String log = logged(() -> smt.configure(props(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent")));
        assertTrue(log.matches("(?s).*typed mode, root ShipmentEvent, .* schema fingerprint [0-9a-f]{16}\\R.*"), log);
        contains(log, "XSD " + XSD + " root ShipmentEvent", "without totalDigits mapped to double");
        assertFalse(log.contains("<"), log);
    }

    @Test void captureAddsItsField() {
        smt.configure(props(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent",
                ConvertXml.UNKNOWN_FIELDS, "capture:extras"));
        assertNotNull(smt.typed().schema().field("extras"));
    }

    @Test void xsdProblems() {
        contains(fails(ConvertXml.XSD_FILE, FIXTURES + "nope.xsd"), "xsd.file", "not a readable file");
        contains(fails(ConvertXml.XSD_FILE, FIXTURES + "missing-import.xsd"), "xsd.file", "OrderType");
        contains(fails(ConvertXml.XSD_FILE, FIXTURES + "remote-import.xsd"), "refusing non-local schema location");
        contains(fails(ConvertXml.XSD_FILE, " "), "xsd.file", "must not be empty");
        contains(fails(ConvertXml.XSD_FILE, "bad\u0000.xsd"), "xsd.file", "not a valid path");
    }

    @Test void rootProblems() {
        contains(fails(ConvertXml.XSD_FILE, XSD), "xsd.root is required", "ShipmentEvent");
        contains(fails(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvnt"), "xsd.root ShipmentEvnt", "not a global element");
    }

    @Test void recordPathProblems() {
        contains(fails(ConvertXml.RECORD_PATH, "/a~2"), "record.path", "not a valid JSON Pointer");
        contains(fails(ConvertXml.RECORD_PATH, null), "record.path", "not a valid JSON Pointer");
        contains(fails(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent", ConvertXml.RECORD_PATH, "/nope"),
                "record.path /nope", "declares no element nope");
    }

    @Test void unknownFieldsProblems() {
        contains(fails(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent", ConvertXml.UNKNOWN_FIELDS, "keep"),
                "unknown.fields", "must be drop, strict or capture:<field>");
        contains(fails(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent", ConvertXml.UNKNOWN_FIELDS, null),
                "unknown.fields", "must be drop, strict or capture:<field>");
    }

    @Test void typedOnlySettingsNeedAnXsdWhenPresentNotWhenDefaulted() {
        contains(fails(ConvertXml.XSD_ROOT, "ShipmentEvent"), "xsd.root", "applies only with xsd.file");
        contains(fails(ConvertXml.UNKNOWN_FIELDS, "drop"), "unknown.fields", "applies only with xsd.file");
        smt.configure(props(ConvertXml.RECORD_PATH, "/a"));   // unknown.fields defaults to drop: fine
    }

    @Test void configureReplacesThePreviousState() {
        smt.configure(props(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent"));
        smt.configure(props());
        assertNull(smt.typed());
        // A failed configure leaves nothing from the previous one.
        smt.configure(props(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent"));
        fails(ConvertXml.XSD_FILE, XSD);
        assertNull(smt.typed());
    }

    @Test void closeReleasesTheStateAndAllowsReconfiguring() {
        smt.configure(props(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent"));
        smt.close();
        assertNull(smt.typed());
        smt.configure(props(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent"));
        assertNotNull(smt.typed());
    }

    @Test void versionAndConfigForBothSides() {
        assertEquals(System.getProperty("graxa.version"), smt.version());
        var key = new ConvertXml.Key<SourceRecord>();
        assertEquals(smt.version(), key.version());
        assertSame(ConvertXml.CONFIG_DEF, smt.config());
        assertSame(ConvertXml.CONFIG_DEF, key.config());
        key.configure(props(ConvertXml.XSD_FILE, XSD, ConvertXml.XSD_ROOT, "ShipmentEvent"));
        assertNotNull(key.typed());
    }
}
