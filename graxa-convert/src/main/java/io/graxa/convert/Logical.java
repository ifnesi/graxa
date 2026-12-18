package io.graxa.convert;

import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.regex.Pattern;

import static io.graxa.convert.ConversionException.Reason.VALUE_INVALID;

/**
 * Avro logical types read from XML text. Every conversion is exact or fails with VALUE_INVALID:
 * a decimal is never rounded, and only sub-precision fractions of times are discarded (as for
 * timestamps).
 */
final class Logical {
    private Logical() {}

    /** Logical type name -> the Avro type it must annotate. */
    static final Map<String, Schema.Type> SUPPORTED = Map.of(
            "decimal", Schema.Type.BYTES,
            "uuid", Schema.Type.STRING,
            "date", Schema.Type.INT,
            "time-millis", Schema.Type.INT,
            "time-micros", Schema.Type.LONG,
            "timestamp-millis", Schema.Type.LONG,
            "timestamp-micros", Schema.Type.LONG,
            "local-timestamp-millis", Schema.Type.LONG,
            "local-timestamp-micros", Schema.Type.LONG);

    /** xs:decimal syntax: no exponent, at least one digit. */
    static final Pattern PLAIN_DECIMAL = Pattern.compile("[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)");
    private static final Pattern UUID = Pattern.compile(
            "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");
    private static final Pattern LOCAL_DATE = Pattern.compile("-?[0-9]{4,}-[0-9]{2}-[0-9]{2}");

    /** A startup problem with a logical type on this schema, or null if it is supported and valid. */
    static String problem(Schema s) {
        String name = s.getProp("logicalType");
        if (name == null) return s.getType() == Schema.Type.FIXED ? "unsupported fixed" : null;
        Schema.Type base = SUPPORTED.get(name);
        if (base == null) return "unsupported logicalType " + name;
        if (s.getType() != base)
            return "logicalType " + name + " must annotate " + base.getName() + ", not " + s.getType().getName();
        // Avro's parser drops an invalid logical type (decimal without precision, scale > precision).
        if (s.getLogicalType() == null) {
            return name.equals("decimal")
                    ? "decimal needs precision >= 1 and 0 <= scale <= precision"
                    : "invalid logicalType " + name;
        }
        return null;
    }

    /** The Avro value for this text, or null when the schema has no logical type. */
    static Object convert(Schema s, String raw, String path) {
        LogicalType type = s.getLogicalType();
        if (type == null) return null;
        String text = raw.trim();
        try {
            return switch (type.getName()) {
                case "decimal" -> decimal((LogicalTypes.Decimal) type, text, path);
                case "uuid" -> {
                    if (!UUID.matcher(text).matches()) throw new IllegalArgumentException();
                    yield text;
                }
                case "date" -> {
                    if (!LOCAL_DATE.matcher(text).matches()) throw new DateTimeException(text);
                    yield Math.toIntExact(LocalDate.parse(text).toEpochDay());
                }
                case "time-millis" -> (int) (LocalTime.parse(text, DateTimeFormatter.ISO_LOCAL_TIME).toNanoOfDay() / 1_000_000);
                case "time-micros" -> LocalTime.parse(text, DateTimeFormatter.ISO_LOCAL_TIME).toNanoOfDay() / 1_000;
                case "timestamp-millis", "timestamp-micros" -> XmlToAvro.parseTimestamp(text, type.getName());
                case "local-timestamp-millis", "local-timestamp-micros" -> epoch(
                        LocalDateTime.parse(text, DateTimeFormatter.ISO_LOCAL_DATE_TIME).toInstant(ZoneOffset.UTC),
                        type.getName().endsWith("millis"));
                default -> throw new IllegalStateException(path + ": unexpected logicalType " + type.getName());
            };
        } catch (DateTimeException | ArithmeticException | IllegalArgumentException invalid) {
            throw new ConversionException(VALUE_INVALID, path + ": invalid " + type.getName() + " \""
                    + XmlToAvro.preview(text) + "\"" + expected(type.getName()));
        }
    }

    private static String expected(String name) {
        return switch (name) {
            case "uuid" -> " (expected 8-4-4-4-12 hex digits)";
            case "date" -> " (expected YYYY-MM-DD without offset)";
            case "time-millis", "time-micros" -> " (expected hh:mm:ss[.fraction] without offset)";
            case "timestamp-millis", "timestamp-micros" -> " (expected an ISO-8601 date-time with Z or an offset)";
            case "local-timestamp-millis", "local-timestamp-micros" -> " (expected an ISO-8601 date-time without offset)";
            default -> "";
        };
    }

    private static ByteBuffer decimal(LogicalTypes.Decimal type, String text, String path) {
        if (!PLAIN_DECIMAL.matcher(text).matches()) throw new IllegalArgumentException();
        BigDecimal value = new BigDecimal(text);
        int scale = type.getScale(), precision = type.getPrecision();
        BigDecimal scaled;
        try {
            scaled = value.setScale(scale, RoundingMode.UNNECESSARY);   // only trailing zeros may go
        } catch (ArithmeticException rounding) {
            throw new ConversionException(VALUE_INVALID, path + ": decimal \"" + XmlToAvro.preview(text)
                    + "\" has more than " + scale + " decimal place" + (scale == 1 ? "" : "s") + " (no rounding)");
        }
        BigInteger unscaled = scaled.unscaledValue();
        if (unscaled.signum() != 0 && unscaled.abs().toString().length() > precision)
            throw new ConversionException(VALUE_INVALID, path + ": decimal \"" + XmlToAvro.preview(text)
                    + "\" does not fit decimal(" + precision + "," + scale + "): at most "
                    + (precision - scale) + " digit" + (precision - scale == 1 ? "" : "s") + " before the point");
        return ByteBuffer.wrap(unscaled.toByteArray());
    }

    static long epoch(Instant instant, boolean millis) {
        if (millis) return instant.toEpochMilli();
        long seconds = instant.getEpochSecond();
        long micros = instant.getNano() / 1_000;
        // Shift the fraction before multiplying to avoid intermediate overflow near Long.MIN_VALUE.
        if (seconds < 0) {
            seconds++;
            micros -= 1_000_000;
        }
        return Math.addExact(Math.multiplyExact(seconds, 1_000_000L), micros);
    }

    /** Readable text for a logical value, as in dry-run output; null when the type has none. */
    static String display(Schema s, Object value) {
        LogicalType type = s.getLogicalType();
        if (type == null || value == null) return null;
        return switch (type.getName()) {
            case "decimal" -> {
                byte[] bytes = value instanceof ByteBuffer buffer ? bytes(buffer) : (byte[]) value;
                yield new BigDecimal(new BigInteger(bytes), ((LogicalTypes.Decimal) type).getScale()).toPlainString();
            }
            case "date" -> LocalDate.ofEpochDay(((Number) value).longValue()).toString();
            case "time-millis" -> LocalTime.ofNanoOfDay(((Number) value).longValue() * 1_000_000).toString();
            case "time-micros" -> LocalTime.ofNanoOfDay(((Number) value).longValue() * 1_000).toString();
            case "timestamp-millis" -> Instant.ofEpochMilli(((Number) value).longValue()).toString();
            case "timestamp-micros" -> micros(((Number) value).longValue()).toString();
            case "local-timestamp-millis" -> LocalDateTime.ofInstant(Instant.ofEpochMilli(((Number) value).longValue()), ZoneOffset.UTC).toString();
            case "local-timestamp-micros" -> LocalDateTime.ofInstant(micros(((Number) value).longValue()), ZoneOffset.UTC).toString();
            default -> null;
        };
    }

    private static Instant micros(long epoch) {
        return Instant.ofEpochSecond(Math.floorDiv(epoch, 1_000_000L), Math.floorMod(epoch, 1_000_000L) * 1_000);
    }

    private static byte[] bytes(ByteBuffer buffer) {
        var copy = buffer.duplicate();
        byte[] out = new byte[copy.remaining()];
        copy.get(out);
        return out;
    }
}
