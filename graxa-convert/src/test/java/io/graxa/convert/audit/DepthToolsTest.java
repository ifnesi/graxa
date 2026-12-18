// Audit round 2: the offline tools and schema handling against the new depth limit.
package io.graxa.convert;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class DepthToolsTest {
    @TempDir Path dir;

    /** One deep but accepted (depth <= MAX_DEPTH) sample must not abort suggest-schema for every other sample. */
    @Test void suggestSchemaSurvivesASampleAtTheDepthLimit() throws Exception {
        Files.writeString(dir.resolve("a.xml"), "<R><v>x</v></R>");
        int depth = XmlToAvro.MAX_DEPTH - 1;   // R + 255 = 256: accepted by the converter
        Files.writeString(dir.resolve("deep.xml"), "<R><v>y</v>" + "<n>".repeat(depth) + "t" + "</n>".repeat(depth) + "</R>");
        assertNotNull(XmlToAvro.parse(Files.readString(dir.resolve("deep.xml"))));
        try {
            SuggestSchema.run("--from", "in", "--out", dir.resolve("out").toString(),
                    dir.resolve("a.xml").toString(), dir.resolve("deep.xml").toString());
        } catch (Exception e) {
            fail("suggest-schema aborted on a sample the converter accepts: " + e);
        }
    }

    /** The smallest XML depth whose suggested schema breaks suggest-schema. */
}
