package io.graxa.convert;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Pins the complete suggest-schema --xsd output (schema, routes.yaml with its @root selector, report)
 * byte for byte, for each way the root is resolved: --root, the first parsable sample, the XSD's single
 * candidate, and a malformed first sample. The files are never rewritten by the test: to change them on
 * purpose, run scripts/suggest-schema.sh from graxa-convert/ with a case's arguments and
 * --out src/test/resources/golden/suggest-schema/<case>.
 */
class SuggestSchemaGoldenTest {
    private static final Path GOLDEN = Path.of("src/test/resources/golden/suggest-schema");
    private static final String XSD = "../examples/logistics/xsd/shipment-event.xsd";
    private static final String SAMPLES = "../examples/logistics/samples";

    @TempDir Path dir;

    static Stream<Arguments> cases() {
        return Stream.of(
                // The first sample is a valid <vessel>, another root of this XSD: --root must win over it.
                Arguments.of("explicit-root", List.of("--xsd", XSD, "--root", "ShipmentEvent",
                        GOLDEN + "/other-root.xml", SAMPLES)),
                Arguments.of("root-from-samples", List.of("--xsd", XSD, SAMPLES)),
                Arguments.of("xsd-only-single-root", List.of("--xsd", GOLDEN + "/single-root.xsd")),
                Arguments.of("malformed-first-sample", List.of("--xsd", XSD,
                        "../examples/logistics/invalid/truncated.xml", SAMPLES + "/01-vessel-departure-actual.xml")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("cases")
    void outputIsByteIdentical(String name, List<String> args) throws IOException {
        Path out = dir.resolve(name);
        var all = new ArrayList<>(List.of("--out", out.toString()));
        all.addAll(args);
        SuggestSchema.run(all.toArray(String[]::new));

        Path expected = GOLDEN.resolve(name);
        assertEquals(files(expected), files(out), "output files");
        for (Path file : files(out))
            assertEquals(Files.readString(expected.resolve(file)), Files.readString(out.resolve(file)), file.toString());
    }

    private static TreeSet<Path> files(Path folder) throws IOException {
        try (var list = Files.list(folder)) {
            return list.map(Path::getFileName).collect(TreeSet::new, TreeSet::add, TreeSet::addAll);
        }
    }
}
