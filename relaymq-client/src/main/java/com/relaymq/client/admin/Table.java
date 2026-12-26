package com.relaymq.client.admin;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;

/**
 * An aligned text table.
 *
 * <p>Columns are sized to their widest cell rather than to a fixed width, so a long queue name
 * widens the table instead of being cut off. Truncating the one field an operator is reading is a
 * poor trade for a tidy margin.
 */
final class Table {

    private final List<String> headers;
    private final List<List<String>> rows = new ArrayList<>();

    Table(String... headers) {
        this.headers = List.of(headers);
    }

    void row(String... cells) {
        if (cells.length != headers.size()) {
            throw new IllegalArgumentException(
                    "row has " + cells.length + " cell(s) but the table has " + headers.size());
        }
        rows.add(List.of(cells));
    }

    void print(PrintStream out) {
        int[] widths = new int[headers.size()];
        for (int column = 0; column < headers.size(); column++) {
            widths[column] = headers.get(column).length();
        }
        for (List<String> row : rows) {
            for (int column = 0; column < row.size(); column++) {
                widths[column] = Math.max(widths[column], row.get(column).length());
            }
        }

        out.println(format(headers, widths));
        StringBuilder rule = new StringBuilder();
        for (int column = 0; column < widths.length; column++) {
            if (column > 0) {
                rule.append("  ");
            }
            rule.append("-".repeat(widths[column]));
        }
        out.println(rule);
        for (List<String> row : rows) {
            out.println(format(row, widths));
        }
    }

    private static String format(List<String> cells, int[] widths) {
        StringBuilder line = new StringBuilder();
        for (int column = 0; column < cells.size(); column++) {
            if (column > 0) {
                line.append("  ");
            }
            String cell = cells.get(column);
            line.append(cell);
            // No padding after the last column: trailing spaces are invisible until something
            // diffs the output, and then they are the whole difference.
            if (column < cells.size() - 1) {
                line.append(" ".repeat(widths[column] - cell.length()));
            }
        }
        return line.toString();
    }
}
