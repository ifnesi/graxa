package io.graxa.convert;

/**
 * A data error for which the original message can be dead-lettered. Its message starts with the
 * reason code ({@code FIELD_MISSING: ...}): Kafka Streams writes it as the DLQ record's
 * {@code __streams.errors.message} (KIP-1034), so a reader finds the code there.
 */
public final class ConversionException extends RuntimeException {
    public enum Reason {
        XML_MALFORMED, RECORD_PATH_NOT_FOUND, FIELD_MISSING, VALUE_INVALID, SHAPE_INVALID,
        SELECTOR_MISSING, SELECTOR_UNKNOWN, SELECTOR_REPEATED, UNKNOWN_FIELDS, KEY_MISSING, KEY_REPEATED,
        OUTPUT_TOO_LARGE
    }

    private final Reason reason;

    public ConversionException(Reason reason, String detail) {
        super(detail);
        this.reason = reason;
    }

    public Reason reason() { return reason; }

    /** The error without its reason code. */
    public String detail() { return super.getMessage(); }

    /** {@code REASON: detail}. */
    @Override public String getMessage() { return reason + ": " + detail(); }
}
