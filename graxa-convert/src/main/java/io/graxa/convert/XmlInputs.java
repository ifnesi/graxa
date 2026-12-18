package io.graxa.convert;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Preserve argument order and sort just the XML files within each directory. */
final class XmlInputs {
    static List<Path> expand(List<Path> inputs) throws IOException {
        var result = new ArrayList<Path>();
        for (Path input : inputs) {
            if (!Files.isDirectory(input)) {
                result.add(input);
                continue;
            }
            try (var files = Files.walk(input)) {
                files.filter(Files::isRegularFile)
                        .filter(p -> p.toString().toLowerCase(Locale.ROOT).endsWith(".xml"))
                        .sorted().forEachOrdered(result::add);
            }
        }
        return result;
    }
}
