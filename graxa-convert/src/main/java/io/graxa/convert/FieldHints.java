package io.graxa.convert;

import java.util.Collection;
import java.util.Locale;

final class FieldHints {
    private FieldHints() {}

    static String suggest(String name, Collection<String> fields) {
        String lower = name.toLowerCase(Locale.ROOT);
        int limit = name.length() < 6 ? 1 : 2;
        int best = limit + 1;
        String candidate = null;
        for (String field : fields) {
            if (Math.abs(field.length() - name.length()) > limit) continue;
            int score = distance(lower, field.toLowerCase(Locale.ROOT));
            if (score < best || (score == best && candidate != null && field.compareTo(candidate) < 0)) {
                candidate = field;
                best = score;
            }
        }
        return candidate == null ? "" : ". Did you mean " + candidate + "?";
    }

    private static int distance(String a, String b) {
        int[] row = new int[b.length() + 1];
        for (int j = 0; j < row.length; j++) row[j] = j;
        for (int i = 1; i <= a.length(); i++) {
            int diagonal = row[0];
            row[0] = i;
            for (int j = 1; j < row.length; j++) {
                int above = row[j];
                row[j] = a.charAt(i - 1) == b.charAt(j - 1) ? diagonal
                        : 1 + Math.min(diagonal, Math.min(above, row[j - 1]));
                diagonal = above;
            }
        }
        return row[b.length()];
    }
}
