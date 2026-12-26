package com.relaymq.server.security;

import java.io.BufferedReader;
import java.io.Console;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Prints the line to paste into a user file.
 *
 * <pre>{@code
 * java -cp relaymq-server.jar com.relaymq.server.security.PasswordTool alice producer,consumer
 * }</pre>
 *
 * <p>Reads the password from the console, which does not echo it and does not put it in shell
 * history — the two places a password typed on a command line always ends up. It is deliberately not
 * possible to pass the password as an argument: on most systems every other process on the machine
 * can read another's command line.
 */
public final class PasswordTool {

    private PasswordTool() {
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 1 || args.length > 2) {
            System.err.println("""
                    usage: PasswordTool NAME [ROLES]

                      NAME   the user name
                      ROLES  comma-separated, e.g. producer,consumer

                    The password is read from the console, never from an argument.""");
            System.exit(2);
            return;
        }
        String name = args[0];
        String roles = args.length == 2 ? args[1] : "";

        if (Principal.RESERVED_NAMES.contains(name)) {
            System.err.println("'" + name + "' is reserved by the broker and cannot be a user name");
            System.exit(2);
            return;
        }

        char[] password = readPassword();
        try {
            if (password.length == 0) {
                System.err.println("an empty password was given; nothing written");
                System.exit(2);
                return;
            }
            System.out.println(name + ":" + PasswordHash.hash(password) + ":" + roles);
        } finally {
            Arrays.fill(password, '\0');
        }
    }

    private static char[] readPassword() throws IOException {
        Console console = System.console();
        if (console != null) {
            char[] first = console.readPassword("password for the new user: ");
            char[] again = console.readPassword("again: ");
            try {
                if (!Arrays.equals(first, again)) {
                    System.err.println("the two did not match");
                    System.exit(2);
                }
                return first.clone();
            } finally {
                Arrays.fill(first, '\0');
                Arrays.fill(again, '\0');
            }
        }

        // No console: something is piping input in. Usable for scripted setup, but say plainly that
        // the password is now wherever that pipe came from.
        System.err.println("WARNING: no console, so the password is being read from standard input "
                + "and this process cannot stop it being echoed or recorded");
        BufferedReader reader =
                new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line = reader.readLine();
        return line == null ? new char[0] : line.toCharArray();
    }
}
