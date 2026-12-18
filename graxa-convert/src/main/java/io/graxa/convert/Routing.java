package io.graxa.convert;

import com.fasterxml.jackson.core.JsonPointer;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/** One ordered decision per message. Case indexes refer to the original YAML list. */
final class Routing {
    record Selection(int index, String value) {}

    private final String select;
    private final JsonPointer pointer;
    private final List<Routes.Destination> cases;

    Routing(String select, List<Routes.Destination> cases) {
        this.select = select;
        this.pointer = select == null || "@root".equals(select) ? null : JsonPointer.compile(select);
        this.cases = cases;
    }

    Selection select(XmlToAvro.Document document) {
        return select(document, null);
    }

    Selection select(XmlToAvro.Document document, Consumer<String> observed) {
        if (cases == null) return new Selection(0, null);
        String value = document.selector(pointer);
        if (observed != null) observed.accept(value);
        for (int i = 0; i < cases.size(); i++) {
            var d = cases.get(i);
            if (literalMatch(d, value) || (d.matches() != null && d.matches().matcher(value).matches())
                    || Boolean.TRUE.equals(d.fallback())) return new Selection(i, value);
        }
        throw new ConversionException(ConversionException.Reason.SELECTOR_UNKNOWN, "no case for selector " + select);
    }

    private static boolean literalMatch(Routes.Destination d, String value) {
        if (d == null) return false;
        return value.equals(d.match()) || (d.prefix() != null && value.startsWith(d.prefix()))
                || (d.in() != null && d.in().contains(value));
    }

    static void validate(Routes.Route route, String name, Consumer<String> error, Consumer<String> warn) {
        Set<String> exact = new HashSet<>();
        var cases = route.cases();
        for (int i = 0; i < cases.size(); i++) {
            String context = name + " cases[" + i + "] ";
            var d = cases.get(i);
            if (d == null) {
                error.accept(context + "needs a case");
                continue;
            }
            int count = (d.match() == null ? 0 : 1) + (d.prefix() == null ? 0 : 1)
                    + (d.matches() == null ? 0 : 1) + (d.in() == null ? 0 : 1) + (d.fallback() == null ? 0 : 1);
            if (count != 1) error.accept(context + "needs exactly one of equals, prefix, matches, in, default");
            if (d.fallback() != null) {
                if (!d.fallback()) error.accept(context + "default must be true");
                if (i != cases.size() - 1) error.accept(context + "default must be last");
            }
            if (d.match() != null) {
                literal(d.match(), context + "equals", error);
                if (!exact.add(d.match())) error.accept(context + "duplicate equals: " + d.match());
            }
            if (d.prefix() != null) literal(d.prefix(), context + "prefix", error);
            if (d.in() != null) {
                if (d.in().isEmpty()) error.accept(context + "in needs a nonempty list");
                for (int k = 0; k < d.in().size(); k++) literal(d.in().get(k), context + "in[" + k + "]", error);
            }
            if (count == 1 && d.fallback() == null && (d.in() == null || (!d.in().isEmpty() && d.in().stream().noneMatch(java.util.Objects::isNull)))
                    && covered(d, cases.subList(0, i)))
                warn.accept(context + "is unreachable: earlier cases cover every match. Move it earlier or remove it");
        }
    }

    private static void literal(String value, String key, Consumer<String> error) {
        if (value == null || value.isBlank() || !value.equals(value.trim()))
            error.accept(key + " needs a nonblank, trimmed value");
    }

    // Prove coverage only from earlier literal matchers. Never guess about arbitrary regex languages.
    private static boolean covered(Routes.Destination d, List<Routes.Destination> earlier) {
        if (d.in() != null) return d.in().stream().allMatch(v -> earlier.stream().anyMatch(e -> literalMatch(e, v)));
        if (d.match() != null) return earlier.stream().anyMatch(e -> literalMatch(e, d.match()));
        if (d.prefix() != null) return coversPrefix(earlier, d.prefix());
        String regex = d.matches().pattern();
        if (regex.startsWith("^")) regex = regex.substring(1);
        if (regex.endsWith("$")) regex = regex.substring(0, regex.length() - 1);
        if (PLAIN.matcher(regex).matches()) {
            String value = regex;
            return earlier.stream().anyMatch(e -> literalMatch(e, value));
        }
        // A fixed prefix followed by a wildcard or character class, without alternation.
        var start = FIXED_PREFIX.matcher(regex);
        return !regex.contains("|") && start.find() && coversPrefix(earlier, start.group(1));
    }

    private static final Pattern PLAIN = Pattern.compile("[a-zA-Z0-9_:-]+");
    private static final Pattern FIXED_PREFIX = Pattern.compile("^([a-zA-Z0-9_:-]+)(?=[.\\[(])");

    private static boolean coversPrefix(List<Routes.Destination> earlier, String value) {
        return earlier.stream().anyMatch(e -> e != null && e.prefix() != null && value.startsWith(e.prefix()));
    }
}
