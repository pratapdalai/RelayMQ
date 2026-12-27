package com.relaymq.api.json;

import java.util.List;
import java.util.Locale;

/**
 * Just enough JSON to write a result, and nothing that reads one.
 *
 * <p>Hand-written rather than pulled in as a dependency. RelayMQ is deliberately free of
 * third-party code beyond Netty, and neither an administration tool that prints objects nor an HTTP
 * endpoint that serves them is a good reason to put a parser into every application that embeds the
 * client.
 *
 * <p>This began as a package-private class inside the administration CLI. It moved here when the
 * admin API needed the same thing on the server side: two JSON writers in one product is two sets of
 * escaping rules, and the second one is always the one that is wrong.
 *
 * <h2>Writing only</h2>
 *
 * <p>Nothing here reads JSON, and that is a decision rather than a gap. A broker's write routes take
 * their arguments in the path and the query string, where there is one obvious way to read them;
 * accepting a request body would mean parsing untrusted JSON, and a hand-written parser is a much
 * worse thing to own than a hand-written printer. A printer that is wrong produces output somebody
 * notices; a parser that is wrong is an attack surface.
 *
 * <p>Strings are escaped on the way out, always. A queue name is not this code's to trust -- it came
 * from a client -- and a quote in one must not be able to turn a script's parse of this output into
 * something else.
 */
public final class Json {

    private Json() {
    }

    /**
     * An object from alternating names and <em>already-encoded</em> values.
     *
     * <p>The asymmetry is deliberate and is the one trap in this class: names are escaped here,
     * values are not, because a value may be an object, an array or a number. Pass a bare string
     * and it lands in the output unquoted and probably invalid. Every value comes from another
     * method here.
     */
    public static String object(String... namesAndValues) {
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

    /** An array of already-encoded elements. */
    public static String array(List<String> encodedElements) {
        return "[" + String.join(",", encodedElements) + "]";
    }

    public static String number(long value) {
        return Long.toString(value);
    }

    /**
     * A fractional number, rendered with a decimal point whatever the host's locale says.
     *
     * <p>{@code Locale.ROOT} for the same reason the Prometheus exporter needs it: a comma-decimal
     * locale turns {@code 0.5} into {@code 0,5}, which is not a JSON number at all, and the hosts
     * where that happens are never the ones the output was tested on.
     */
    public static String number(double value) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            // JSON has no spelling for either, and a parser that accepts NaN is being generous
            // rather than correct. Null is the honest answer: there is no number here.
            return "null";
        }
        return String.format(Locale.ROOT, "%s", value);
    }

    public static String bool(boolean value) {
        return Boolean.toString(value);
    }

    /** The JSON literal for absence, for a value that has none. */
    public static String nothing() {
        return "null";
    }

    public static String string(String value) {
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
                        escaped.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        escaped.append(c);
                    }
                }
            }
        }
        return escaped.append('"').toString();
    }

    /** An array of plain strings, each escaped. */
    public static String strings(List<String> values) {
        return array(values.stream().map(Json::string).toList());
    }
}
