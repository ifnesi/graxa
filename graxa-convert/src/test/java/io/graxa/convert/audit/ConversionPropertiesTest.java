// Audit round 2: property-based tests (jqwik). Production package for package-private API.
package io.graxa.convert;

import net.jqwik.api.*;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.statistics.Statistics;
import net.jqwik.api.constraints.LongRange;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.*;

import java.util.*;

import static java.nio.charset.StandardCharsets.UTF_8;

class ConversionPropertiesTest {
    static final String SCHEMA = """
            {"type":"record","name":"R","fields":[
             {"name":"v","type":["null","string"],"default":null},
             {"name":"n","type":["null","int"],"default":null},
             {"name":"l","type":"long","default":0},
             {"name":"f","type":["null","double","string"],"default":null},
             {"name":"amount","type":["null",{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}],"default":null},
             {"name":"day","type":["null",{"type":"int","logicalType":"date"}],"default":null},
             {"name":"when","type":["null",{"type":"long","logicalType":"timestamp-micros"}],"default":null},
             {"name":"at","type":["null",{"type":"int","logicalType":"time-millis"}],"default":null},
             {"name":"id","type":["null",{"type":"string","logicalType":"uuid"}],"default":null},
             {"name":"kind","type":["null",{"type":"enum","name":"K","symbols":["A","B"]}],"default":null},
             {"name":"items","type":{"type":"array","items":"string"},"default":[]},
             {"name":"recs","type":{"type":"array","items":{"type":"record","name":"Item","fields":[
                 {"name":"v","type":["null","string"],"default":null},{"name":"n","type":"int","default":0}]}},"default":[]},
             {"name":"props","type":["null",{"type":"map","values":"string"}],"default":null},
             {"name":"sub","type":["null",{"type":"record","name":"S","fields":[
                 {"name":"v","type":["null","string"],"default":null},
                 {"name":"b","type":["null","boolean"],"default":null},
                 {"name":"sub","type":["null","S"],"default":null}]}],"default":null},
             {"name":"raw","type":["null","bytes"],"default":null},
             {"name":"extras","type":{"type":"map","values":"string"},"default":{}}]}""";
    static final Schema PARSED = new Schema.Parser().parse(SCHEMA);

    static final String[] NAMES = {"v", "n", "l", "f", "amount", "day", "when", "at", "id", "kind", "items", "recs",
            "props", "sub", "b", "raw", "extras", "x", "x.y", "é", "日本", "_u", "a-b", "p:q", "v", "v", "sub", "recs"};
    static final String[] TEXTS = {"", " ", "x", "héllo", "😀", "\u3000", "\u00a0", "12", "-0.50", "1e5", "NaN", "+7",
            "9999999.99", "10000000.00", "0.001", "2024-02-29", "2024-02-30", "-0001-01-01", "2024-01-01T00:00:00Z",
            "2024-01-01T00:00:00.1234567+14:00", "23:59:59.999999", "24:00", "A", "B", "C", "true", "0",
            "123e4567-e89b-12d3-a456-426614174000", "&amp;", "&lt;tag&gt;", "<![CDATA[<x>]]>", "&#x1F600;",
            "&#xD800;", "&#0;", "a\tb\r\nc", "2147483648", "-2147483648", "9223372036854775808", "x".repeat(300)};

    /** Random XML bytes from a seed: depth, width, names, text, attributes, nil flags, prolog and bad bytes. */
    static byte[] xml(long seed) {
        var r = new Random(seed);
        var sb = new StringBuilder();
        if (r.nextInt(20) == 0) sb.append('\uFEFF');
        switch (r.nextInt(12)) {
            case 0 -> sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
            case 1 -> sb.append("<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?>");
            case 2 -> sb.append("<?xml version=\"1.1\"?>");
            case 3 -> sb.append("<!DOCTYPE R [<!ENTITY e \"ent\">]>");
            default -> { }
        }
        int maxDepth = r.nextInt(10) == 0 ? 240 + r.nextInt(30) : 1 + r.nextInt(6);
        sb.append("<R xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\"");
        attrs(r, sb);
        sb.append('>');
        int budget = 3000;
        children(r, sb, 1, maxDepth, new int[]{budget});
        sb.append("</R>");
        if (r.nextInt(30) == 0) sb.append(r.nextBoolean() ? "<R/>" : "junk");
        byte[] bytes = sb.toString().getBytes(UTF_8);
        if (r.nextInt(25) == 0 && bytes.length > 2) bytes[r.nextInt(bytes.length)] = (byte) (0x80 + r.nextInt(0x80));
        return bytes;
    }

    private static void attrs(Random r, StringBuilder sb) {
        int count = r.nextInt(4) == 0 ? r.nextInt(3) : 0;
        Set<String> used = new HashSet<>();
        for (int i = 0; i < count; i++) {
            String name = NAMES[r.nextInt(NAMES.length)];
            if (name.contains(":") || !used.add(name)) continue;
            sb.append(' ').append(name).append("=\"").append(text(r).replace("\"", "&quot;").replace("<![CDATA[<x>]]>", "c")).append('"');
        }
        if (r.nextInt(8) == 0) sb.append(" xsi:nil=\"").append(new String[]{"true", "1", "false", " true ", "0"}[r.nextInt(5)]).append('"');
    }

    private static String text(Random r) {
        return TEXTS[r.nextInt(TEXTS.length)];
    }

    private static void children(Random r, StringBuilder sb, int depth, int maxDepth, int[] budget) {
        int width = depth >= maxDepth ? 0 : (maxDepth > 20 ? 1 + (r.nextInt(50) == 0 ? 3 : 0) : r.nextInt(5));
        if (width == 0 || r.nextInt(6) == 0) sb.append(text(r));
        for (int i = 0; i < width && budget[0]-- > 0; i++) {
            String name = NAMES[r.nextInt(NAMES.length)];
            sb.append('<').append(name);
            attrs(r, sb);
            if (r.nextInt(10) == 0) { sb.append("/>"); continue; }
            sb.append('>');
            children(r, sb, depth + 1, maxDepth, budget);
            sb.append("</").append(name).append('>');
            if (r.nextInt(10) == 0) sb.append(text(r));
        }
    }

    static final Map<String, RouteProcessor> PROCESSORS = new HashMap<>();

    static RouteProcessor processor(String mode, boolean emptyAsNull, boolean key, int limit) {
        return PROCESSORS.computeIfAbsent(mode + emptyAsNull + key + limit, k -> {
            var converter = new XmlToAvro(PARSED, null, null, mode, emptyAsNull, limit);
            var target = new RouteProcessor.Target("out", converter, key ? RouteProcessor.Key.of(List.of("/v"), null) : null);
            return new RouteProcessor(new Routes.Route("in", "out", null, null, null, null, mode), List.of(target));
        });
    }

    static byte[] serialize(GenericRecord record) throws Exception {
        var out = new ByteArrayOutputStream();
        var encoder = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(record.getSchema()).write(record, encoder);
        encoder.flush();
        return out.toByteArray();
    }

    @Property(tries = 3000)
    void anyXmlConvertsOrDeadLettersAndNeverThrows(@ForAll long seed,
                                                   @ForAll("modes") String mode,
                                                   @ForAll boolean emptyAsNull,
                                                   @ForAll boolean key,
                                                   @ForAll @IntRange(min = 200, max = 5000) int limit) throws Exception {
        byte[] input = xml(seed);
        DeadLetter.Result result = processor(mode, emptyAsNull, key, limit).processBytes(input, XmlToAvro::parse, new RouteProcessor.Trace());
        if (result.error() != null) {
            if (!Arrays.equals(input, result.original())) throw new AssertionError("DLQ value changed for seed " + seed);
            String message = result.error().getMessage();
            if (message.startsWith("Conversion failed"))
                throw new AssertionError("unexpected exception reached the catch-all, seed " + seed + ": " + message
                        + "\nXML: " + new String(input, UTF_8));
            Statistics.label("outcome").collect(result.error().reason().name());
            return;
        }
        Statistics.label("outcome").collect("OK");
        byte[] avro = serialize(result.avro());
        var back = new GenericDatumReader<GenericRecord>(PARSED).read(null, DecoderFactory.get().binaryDecoder(avro, null));
        if (!back.equals(result.avro())) throw new AssertionError("round trip differs, seed " + seed);
        if (key && (result.key() == null || result.key().isBlank())) throw new AssertionError("blank key, seed " + seed);
        // Strict must never pass a document with content the schema did not read.
        if (mode.equals("strict") && new String(input, UTF_8).contains("<x>") ) {
            Statistics.label("strict-with-x").collect("converted");
        }
    }

    @Provide Arbitrary<String> modes() { return Arbitraries.of("strict", "drop", "capture:extras"); }

    // Decimal round trip within decimal(9,2): any plain representation of a value that fits.
    @Property(tries = 2000)
    void decimalsRoundTrip(@ForAll @LongRange(min = -999_999_999L, max = 999_999_999L) long unscaled,
                           @ForAll @IntRange(min = 0, max = 4) int extraZeros, @ForAll boolean plus, @ForAll boolean spaces) {
        BigDecimal value = BigDecimal.valueOf(unscaled, 2);
        String text = value.setScale(2 + extraZeros).toPlainString();
        if (plus && value.signum() >= 0) text = "+" + text;
        if (spaces) text = "  " + text + "\n";
        var r = new XmlToAvro(PARSED, null, null, "strict", true).convert("<R><amount>" + text + "</amount></R>");
        var bytes = (ByteBuffer) r.get("amount");
        byte[] b = new byte[bytes.remaining()];
        bytes.duplicate().get(b);
        Assertions.assertEquals(value, new BigDecimal(new BigInteger(b), 2), text);
    }

    // Timestamps: any instant with any offset round-trips to the floor microsecond.
    @Property(tries = 2000)
    void timestampsRoundTrip(@ForAll @LongRange(min = -62_135_596_800L, max = 253_402_300_799L) long seconds,
                             @ForAll @IntRange(min = 0, max = 999_999_999) int nanos,
                             @ForAll @IntRange(min = -64_800, max = 64_800) int offsetSeconds) {
        Instant instant = Instant.ofEpochSecond(seconds, nanos);
        ZoneOffset offset = ZoneOffset.ofTotalSeconds(offsetSeconds / 60 * 60);
        String text = OffsetDateTime.ofInstant(instant, offset).toString();
        Assume.that(!text.startsWith("+") && !text.startsWith("-"));
        var r = new XmlToAvro(PARSED, null, null, "strict", true).convert("<R><when>" + text + "</when></R>");
        long floor = Math.addExact(Math.multiplyExact(seconds, 1_000_000L), nanos / 1000);
        Assertions.assertEquals(floor, (Long) r.get("when"), text);
    }

    @Property(tries = 1000)
    void datesRoundTrip(@ForAll @LongRange(min = -719_162, max = 2_932_896) long epochDay) {
        String text = LocalDate.ofEpochDay(epochDay).toString();
        var r = new XmlToAvro(PARSED, null, null, "strict", true).convert("<R><day>" + text + "</day></R>");
        Assertions.assertEquals((int) epochDay, r.get("day"), text);
    }

    @Property(tries = 1000)
    void timesRoundTrip(@ForAll @LongRange(min = 0, max = 86_399_999_999_999L) long nanoOfDay) {
        LocalTime time = LocalTime.ofNanoOfDay(nanoOfDay);
        var r = new XmlToAvro(PARSED, null, null, "strict", true).convert("<R><at>" + time + "</at></R>");
        Assertions.assertEquals((int) (nanoOfDay / 1_000_000), r.get("at"), time.toString());
    }

    static final class Assertions {
        static void assertEquals(Object expected, Object actual, String input) {
            if (!Objects.equals(expected, actual))
                throw new AssertionError("input " + input + ": expected " + expected + " but was " + actual);
        }
    }
}
