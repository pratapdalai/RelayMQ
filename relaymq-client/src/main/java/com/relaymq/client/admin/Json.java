package com.relaymq.client.admin;

import java.util.List;

/**
 * Just enough JSON to print a result.
 *
 * <p>Hand-written rather than pulled in as a dependency. The client library is deliberately free of
 * third-party code beyond Netty, and an administration tool that printed objects is a poor reason
 * to add a parser to every application that embeds the client.
 *
 * <p>Only produces JSON; nothing here reads it. Strings are escaped, because a queue name is not
 * this tool's to trust — it came from a broker, and a quote in one must not be able to turn a
 * script's parse of this output into something else.
 */
final class Json {

    private Json() {
    }

    /** Builds an object from alternating names and already-encoded values. */
    static String object(String... namesAndValues) {
        if (namesAndValues.length % 2 != 0) {
            throw new IllegalArgumentException("names and values must pair up");
        }
        StringBuilder json = new StringBuilder("{");
        for (int i = 0; i < namesAndValues.length; i += 2) {
            if (i > 0) {
                json.append(",");
            }
            json.append(string(namesAndValues[i])).append(":").append(namesAndValues[i + 1]);
        }
        return json.append("}").toString();
    }

    static String array(List<String> encodedElements) {
        return "[" + String.join(",", encodedElements) + "]";
    }

    static String number(long value) {
        return Long.toString(value);
    }

    static String bool(boolean value) {
        return Boolean.toString(value);
    }

    static String string(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder escaped = new StringBuilder(value.length() + 2).append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                case '\b' -> escaped.append("\\b");
                case '\f' -> escaped.append("\\f");
                default -> {
                    if (c < 0x20) {
                        escaped.append(String.format("\\u%04x", (int) c));
                    } else {
                        escaped.append(c);
                    }
                }
            }
        }
        return escaped.append('"').toString();
    }
}
