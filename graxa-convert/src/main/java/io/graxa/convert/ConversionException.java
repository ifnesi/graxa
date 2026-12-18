package io.graxa.convert;

/** A data error for which the original message can be dead-lettered. */
public final class ConversionException extends RuntimeException {
    public enum Reason {
        XML_MALFORMED, RECORD_PATH_NOT_FOUND, FIELD_MISSING, VALUE_INVALID, SHAPE_INVALID,
        SELECTOR_MISSING, SELECTOR_UNKNOWN, SELECTOR_REPEATED, UNKNOWN_FIELDS, KEY_MISSING, KEY_REPEATED,
        OUTPUT_TOO_LARGE
    }

    private final Reason reason;

    public ConversionException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public Reason reason() { return reason; }
}
