package io.fginc.legio.workflow.yaml;

import java.util.Collection;

/// Help for a word that is not one of those expected.
final class Words {
    private Words() {}

    /// {@return `: did you mean 'montant'?`, or the list of what exists}
    static String expected(String word, Collection<String> known) {
        String closest = null;
        int best = Math.max(1, word.length() / 3) + 1;
        for (String candidate : known) {
            int distance = distance(word.toLowerCase(), candidate.toLowerCase());
            if (distance >= best) continue;
            best = distance;
            closest = candidate;
        }
        if (closest != null) return ": did you mean '" + closest + "'?";
        return known.isEmpty() ? "" : ". Expected one of: " + String.join(", ", known);
    }

    /// Letters to add, remove or replace to go from one word to the other.
    private static int distance(String a, String b) {
        if (Math.abs(a.length() - b.length()) > 20 || a.length() > 100) return Integer.MAX_VALUE;
        int[] row = new int[b.length() + 1];
        for (int j = 0; j < row.length; j++) row[j] = j;
        for (int i = 1; i <= a.length(); i++) {
            int corner = row[0];
            row[0] = i;
            for (int j = 1; j < row.length; j++) {
                int replaced = corner + (a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1);
                corner = row[j];
                row[j] = Math.min(replaced, 1 + Math.min(row[j], row[j - 1]));
            }
        }
        return row[b.length()];
    }
}
