package com.relaymq.api.selector;

/**
 * A selector that cannot be parsed.
 *
 * <p>Thrown when the text is read, never while a message is being matched. Once a selector has been
 * parsed, every message either matches it or does not: a selector that mentions a property a message
 * has not got, or compares a string with a number, is a selector that is not satisfied, not an
 * error. That split is what lets a consumer learn about its own mistake when it subscribes rather
 * than finding messages quietly undelivered.
 */
public class SelectorException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final int position;

    public SelectorException(String message, int position) {
        super(position < 0 ? message : message + " (at character " + (position + 1) + ")");
        this.position = position;
    }

    /** Where in the selector the trouble is, counted from zero, or -1 when it is the whole of it. */
    public int position() {
        return position;
    }
}
