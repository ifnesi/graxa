package io.graxa.convert;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * unknown.fields through the SMT, and the fixed capture budget (plan section 10, test 5). A captured
 * unknown costs its path length plus its text length, in UTF-16 code units (XmlContent.collect).
 */
class ConvertXmlUnknownFieldsTest {
    /** The promised limit, stated here independently of the production constant. */
    private static final int LIMIT = 1_048_576;
    /** The unknown element's path, relative to the record: "note" costs 4 units. */
    private static final String NOTE = "note";

    private static ConvertXml<SourceRecord> smt(String mode) {
        var props = new HashMap<String, String>(Map.of(ConvertXml.XSD_FILE, "src/test/resources/xsd/envelope.xsd",
                ConvertXml.RECORD_PATH, "/Body/Order"));
        if (mode != null) props.put(ConvertXml.UNKNOWN_FIELDS, mode);
        var smt = new ConvertXml.Value<SourceRecord>();
        smt.configure(props);
        return smt;
    }

    private static String order(String orderId, String extra) {
        return "<Envelope><Body><Order><orderId>" + orderId + "</orderId><quantity>3</quantity>" + extra
                + "</Order></Body></Envelope>";
    }

    private static Struct convert(String mode, String xml) {
        return (Struct) smt(mode).apply(ConvertXmlTypedTest.record(xml)).value();
    }

    private static void fails(String mode, String xml, ConversionException.Reason reason) {
        ConvertXmlTypedTest.failure(smt(mode), xml, reason);
    }

    @Test void theLimitIsTheDocumentedOne() {
        assertEquals(LIMIT, ConvertXml.OUTPUT_LIMIT);
    }

    /** A <note> whose text makes the capture cost exactly `units`. */
    private static String note(String text) {
        return "<" + NOTE + ">" + text + "</" + NOTE + ">";
    }

    private static String ascii(int units) {
        return "a".repeat(units);
    }

    @Test void modesWithNestedUnknowns() {
        String xml = order("A1", "<extra><a>1</a><b c=\"2\"/></extra>");
        Struct dropped = convert(null, xml);   // drop is the default
        assertNull(dropped.schema().field("extras"));
        assertEquals("A1", dropped.get("orderId"));
        assertEquals(Map.of("extra.a", "1", "extra.b.@c", "2"), convert("capture:extras", xml).getMap("extras"));
        fails("strict", xml, ConversionException.Reason.UNKNOWN_FIELDS);
    }

    @Test void noUnknownFields() {
        String xml = order("A1", "");
        assertEquals(Map.of(), convert("capture:extras", xml).getMap("extras"));
        assertEquals("A1", convert("strict", xml).get("orderId"));
    }

    @Test void unknownFieldsBelowTheLimit() {
        String xml = order("A1", note("x"));
        assertEquals(Map.of(NOTE, "x"), convert("capture:extras", xml).getMap("extras"));
        fails("strict", xml, ConversionException.Reason.UNKNOWN_FIELDS);
    }

    @Test void exactlyTheLimit() {
        String text = ascii(LIMIT - NOTE.length());
        String xml = order("A1", note(text));
        assertEquals(text, convert("capture:extras", xml).getMap("extras").get(NOTE));
        fails("strict", xml, ConversionException.Reason.UNKNOWN_FIELDS);
    }

    @Test void oneUnitOver() {
        String xml = order("A1", note(ascii(LIMIT - NOTE.length() + 1)));
        fails("capture:extras", xml, ConversionException.Reason.OUTPUT_TOO_LARGE);
        fails("strict", xml, ConversionException.Reason.UNKNOWN_FIELDS);
    }

    @Test void unitsAreUtf16NotBytes() {
        // é is one UTF-16 unit (two UTF-8 bytes): the limit in é fits.
        String bmp = "é".repeat(LIMIT - NOTE.length());
        assertEquals(bmp, convert("capture:extras", order("A1", note(bmp))).getMap("extras").get(NOTE));
        // 😀 is two units: with it, one ASCII character fewer fits.
        String emoji = "\uD83D\uDE00";
        String exact = ascii(LIMIT - NOTE.length() - 2) + emoji;
        assertEquals(exact, convert("capture:extras", order("A1", note(exact))).getMap("extras").get(NOTE));
        fails("capture:extras", order("A1", note("a" + exact)), ConversionException.Reason.OUTPUT_TOO_LARGE);
    }

    @Test void aLargeKnownFieldDoesNotCount() {
        String big = ascii(2 * LIMIT);
        String xml = order(big, "");
        assertEquals(big, convert("capture:extras", xml).get("orderId"));
        assertEquals(big, convert("strict", xml).get("orderId"));
    }
}
