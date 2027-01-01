package com.relaymq.server;

import java.io.IOException;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A file of broker settings: {@code key = value}, one to a line.
 *
 * <p>The keys are the command line's flags without their dashes, and nothing else is known here: what
 * a value may be is decided by {@link BrokerOptions}, for the file and the command line alike. A file
 * with rules of its own would be a second place for them to be wrong.
 *
 * <p>Not {@link java.util.Properties}, which takes the backslashes of a Windows path for escapes, so
 * that {@code C:\relaymq\new} names a file with a line break in it, and which keeps the last of two
 * equal keys without a word. Here a value is what stands on the line, and a key given twice is
 * refused, since whoever wrote it believes in one of the two and may be wrong about which.
 *
 * <p>No refusal quotes a value. The line that is wrong may be the one with a password on it.
 */
final class ConfigFile {

    private ConfigFile() {
    }

    /** One line of the file, as the flag it stands for; {@code value} is null for a bare switch. */
    record Setting(String flag, String value, int line) {
    }

    static List<Setting> read(Path file) throws IOException {
        if (isNoFile(file)) {
            throw new IllegalArgumentException("--config does not name a file: " + file);
        }
        String text;
        try {
            text = Files.readString(file, StandardCharsets.UTF_8);
        } catch (CharacterCodingException e) {
            // What Windows PowerShell's ">" writes, for one.
            throw new IllegalArgumentException(file + " is not UTF-8 text; save it as UTF-8", e);
        }
        if (text.startsWith("\uFEFF")) {
            text = text.substring(1);
        }

        List<Setting> settings = new ArrayList<>();
        Map<String, Integer> seen = new HashMap<>();
        String[] lines = text.split("\r\n|\r|\n", -1);
        for (int i = 0; i < lines.length; i++) {
            String line = lines[i].strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            try {
                Setting setting = parse(line, i + 1);
                Integer before = seen.put(setting.flag(), setting.line());
                if (before != null && !setting.flag().equals(BrokerOptions.PEER)) {
                    throw new IllegalArgumentException("'" + setting.flag().substring(2)
                            + "' is already set on line " + before);
                }
                if (!"false".equals(setting.value()) || !BrokerOptions.SWITCHES.contains(setting.flag())) {
                    settings.add(setting);
                }
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(where(file, i + 1) + ": " + e.getMessage(), e);
            }
        }
        return settings;
    }

    /**
     * Whether there is certainly nothing to read there. One this process may not look at is not that:
     * reading it says so, where "no such file" would have somebody hunt for a file that is there.
     */
    static boolean isNoFile(Path file) {
        return Files.notExists(file) || Files.isDirectory(file);
    }

    /** How a line of the file is named to whoever has to put it right. */
    static String where(Path file, int line) {
        return file + " line " + line;
    }

    /** The setting on a line. A switch that is off has the value "false", and one that is on has none. */
    private static Setting parse(String line, int number) {
        int equals = line.indexOf('=');
        if (equals < 0) {
            throw new IllegalArgumentException("expected 'key = value'");
        }
        String key = line.substring(0, equals).strip();
        String value = line.substring(equals + 1).strip();

        if (key.startsWith("-")) {
            throw new IllegalArgumentException("write '" + key.replaceFirst("^-+", "")
                    + "' without the dashes");
        }
        String flag = "--" + key;
        if (flag.equals(BrokerOptions.CONFIG)) {
            throw new IllegalArgumentException("a settings file cannot name another one");
        }
        if (flag.equals("--tls-key-password")) {
            // The file is worth being able to show to somebody, and to keep with others like it.
            throw new IllegalArgumentException("a password does not go in this file; put it in a file"
                    + " of its own and name that with 'tls-key-password-file'");
        }
        boolean isSwitch = BrokerOptions.SWITCHES.contains(flag);
        if (!isSwitch && !BrokerOptions.VALUED.contains(flag)) {
            throw new IllegalArgumentException("there is no setting called '" + key
                    + "'; the settings are the flags --help lists, without their dashes");
        }
        if (value.isEmpty()) {
            throw new IllegalArgumentException("'" + key + "' has no value; leave the line out to have"
                    + " the default");
        }
        if (value.length() > 1 && (value.startsWith("\"") && value.endsWith("\"")
                || value.startsWith("'") && value.endsWith("'"))) {
            throw new IllegalArgumentException("'" + key + "' is in quotes, which would become part of"
                    + " the value; everything after the '=' is the value, spaces and all");
        }
        if (!isSwitch) {
            return new Setting(flag, value, number);
        }
        return switch (value) {
            case "true" -> new Setting(flag, null, number);
            case "false" -> new Setting(flag, "false", number);
            default -> throw new IllegalArgumentException("'" + key + "' takes true or false");
        };
    }
}
