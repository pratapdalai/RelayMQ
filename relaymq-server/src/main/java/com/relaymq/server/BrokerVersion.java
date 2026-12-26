package com.relaymq.server;

/**
 * What this build calls itself.
 *
 * <p>Read from the jar's manifest when there is one, falling back to a marker that says plainly
 * that there is not. A hard-coded string would drift from the build the moment someone forgot to
 * update it, and a version an operator cannot trust is worse than one that admits it is unknown.
 */
public final class BrokerVersion {

    /** The version reported to clients. Never null. */
    public static final String VERSION = detect();

    private BrokerVersion() {
    }

    private static String detect() {
        Package packaging = BrokerVersion.class.getPackage();
        if (packaging != null) {
            String version = packaging.getImplementationVersion();
            if (version != null && !version.isBlank()) {
                return version;
            }
        }
        // Running from classes rather than a packaged jar, which is how the tests and a development
        // broker run. Said outright rather than guessed at.
        return "development";
    }
}
