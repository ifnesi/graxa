package io.graxa.dlq;

import org.junit.jupiter.api.Test;

import static io.graxa.dlq.DlqProperties.ValueFormat.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;

/** Security audit proofs (expected to FAIL until fixed). */
class SecAuditTest {
    /** F-2: a deeply nested XML value (well under the 1 MB pretty-print limit) escapes the
     *  "catch (Exception)" in MessageFormatter as StackOverflowError instead of falling back to raw. */
    @Test void deeplyNestedXmlFallsBackToRawInsteadOfThrowingError() {
        int depth = 50_000;
        byte[] xml = ("<a>".repeat(depth) + "</a>".repeat(depth)).getBytes(UTF_8);   // 350 KB
        assertThat(xml.length).isLessThan(1_000_000);
        MessageFormatter[] result = new MessageFormatter[1];
        assertThatCode(() -> result[0] = MessageFormatter.format(xml, XML, 1_000_000))
                .as("pretty-print of hostile DLQ value must not throw").doesNotThrowAnyException();
        assertThat(result[0].note()).contains("Cannot safely parse");
    }

    @Test void probeOtherHostileXml() {
        String lol = "<!DOCTYPE r [<!ENTITY l \"lol\">]><r>&l;</r>";
        String pi = "<?xml-stylesheet type='text/xsl' href='file:///etc/hosts'?><r xmlns:xi='http://www.w3.org/2001/XInclude'><xi:include href='file:///etc/hosts' parse='text'/></r>";
        for (String x : new String[]{lol, pi}) {
            var r = MessageFormatter.format(x.getBytes(UTF_8), XML, 1_000_000);
            System.out.println("PROBE note=" + r.note() + " pretty=" + r.pretty());
            assertThat(String.valueOf(r.pretty())).doesNotContain("localhost");
        }
    }
}
