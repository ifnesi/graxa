package io.graxa.dlq;

import org.junit.jupiter.api.Test;

import static io.graxa.dlq.DlqProperties.ValueFormat.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

class MessageFormatterTest {
    @Test void prettyXmlAndJsonPreserveRaw() {
        String xml = "<order><id>3</id></order>";
        var result = MessageFormatter.format(xml.getBytes(UTF_8), XML, 100);
        assertThat(result.pretty()).contains("\n", "<id>3</id>");
        assertThat(result.raw()).isEqualTo(xml);
        var json = MessageFormatter.format("{\"n\":3}".getBytes(UTF_8), JSON, 100);
        assertThat(json.pretty()).contains("\n", "\"n\"");
    }

    @Test void autoPrettyPrintsXmlOrJsonWhicheverTheValueIs() {
        var xml = MessageFormatter.format("\uFEFF  <order><id>3</id></order>".getBytes(UTF_8), AUTO, 1024);
        assertThat(xml.pretty()).isEqualTo("<order>\n  <id>3</id>\n</order>");
        assertThat(xml.note()).isEmpty();
        var object = MessageFormatter.format(" {\"n\":3}".getBytes(UTF_8), AUTO, 1024);
        assertThat(object.pretty()).contains("\n", "\"n\" : 3");
        var array = MessageFormatter.format("[1,2]".getBytes(UTF_8), AUTO, 1024);
        assertThat(array.pretty()).isEqualTo("[ 1, 2 ]");
        assertThat(MessageFormatter.format("{\"n\":3}".getBytes(UTF_8), null, 1024).pretty()).isNotNull();
    }

    @Test void autoShowsAnythingElseAsIs() {
        var text = MessageFormatter.format("plain text, 42".getBytes(UTF_8), AUTO, 1024);
        assertThat(text.raw()).isEqualTo("plain text, 42");
        assertThat(text.pretty()).isNull();
        assertThat(text.note()).isEmpty();
        var broken = MessageFormatter.format("<order><id>3</order>".getBytes(UTF_8), AUTO, 1024);
        assertThat(broken.raw()).isEqualTo("<order><id>3</order>");
        assertThat(broken.pretty()).isNull();
        assertThat(broken.note()).isEqualTo("Looks like XML but does not parse: shown as is.");
        var binary = MessageFormatter.format(new byte[]{'{', (byte) 0xC3, 0x28, 0, (byte) 0xFF}, AUTO, 1024);
        assertThat(binary.pretty()).isNull();
        assertThat(binary.raw()).isEqualTo("{\\xc3(\u0000\\xff");
        assertThat(binary.note()).startsWith("Not UTF-8 text: shown as is");
        assertThat(MessageFormatter.format(new byte[0], AUTO, 1024).raw()).isEmpty();
    }

    @Test void reindentsXmlThatAlreadyHasWhitespaceBetweenElements() {
        String oneLine = "<?xml version=\"1.0\"?> <!-- note --> <Event id=\"1\">   <shipmentId>S-1</shipmentId>"
                + "   <carrier scac=\"RHNR\"/>   <ref> <a>x</a> </ref> </Event> ";
        String expected = "<!-- note --><Event id=\"1\">\n  <shipmentId>S-1</shipmentId>\n  <carrier scac=\"RHNR\"/>"
                + "\n  <ref>\n    <a>x</a>\n  </ref>\n</Event>";
        assertThat(MessageFormatter.format(oneLine.getBytes(UTF_8), XML, 1024).pretty()).isEqualTo(expected);
        String indented = "<Event>\n\t<a>1</a>\n\t\t<b> keep </b>\n</Event>";
        assertThat(MessageFormatter.format(indented.getBytes(UTF_8), XML, 1024).pretty())
                .isEqualTo("<Event>\n  <a>1</a>\n  <b> keep </b>\n</Event>");
    }

    @Test void preservesMixedContentWhitespaceAndExplicitSpace() {
        for (String value : new String[]{"<v>before<b/>after</v>", "<v><!--only--></v>", "<v> <!--note--> </v>",
                "<v xml:space=\"preserve\"><a/><b/></v>", "<v><![CDATA[text]]><?next ok?></v>"}) {
            String xml = "<root>" + value + "</root>";
            var result = MessageFormatter.format(xml.getBytes(UTF_8), XML, 1024);
            assertThat(result.pretty()).contains("\n", value);
        }
    }

    @Test void capsXmlDepthAndKeepsRawValue() {
        String xml = "<a>".repeat(128) + "</a>".repeat(128);
        assertThat(MessageFormatter.format(xml.getBytes(UTF_8), XML, 1024).pretty()).isNotNull();
        String deeper = "<root>" + xml + "</root>";
        var result = MessageFormatter.format(deeper.getBytes(UTF_8), XML, 1024);
        assertThat(result.raw()).isEqualTo(deeper);
        assertThat(result.pretty()).isNull();
        assertThat(result.note()).contains("Cannot safely parse XML");
    }

    @Test void rejectsDoctypeMalformedAndOversizedValues() {
        String xxe = "<!DOCTYPE order [<!ENTITY x SYSTEM 'file:///not-readable'>]><order>&x;</order>";
        for (String xml : new String[]{xxe, "<broken>"}) {
            var result = MessageFormatter.format(xml.getBytes(UTF_8), XML, 1000);
            assertThat(result.raw()).isEqualTo(xml);
            assertThat(result.pretty()).isNull();
            assertThat(result.note()).contains("Cannot safely parse");
        }
        assertThat(MessageFormatter.format("{}".getBytes(UTF_8), JSON, 1).note()).contains("limit");
        assertThat(MessageFormatter.format("{".getBytes(UTF_8), JSON, 10).pretty()).isNull();
    }

    @Test void rendersBinaryAndTruncatesAtUtf8Boundaries() {
        assertThat(MessageFormatter.format(new byte[]{-1, 0}, TEXT, 10).raw()).isEqualTo("\\xff\0");
        var bytes = "<id>café-1006 ø</id>".getBytes(UTF_8);
        bytes[7] = (byte) 0xe9;
        bytes[8] = (byte) 0xff;
        var mixed = MessageFormatter.format(bytes, XML, 100);
        assertThat(mixed.raw()).isEqualTo("<id>caf\\xe9\\xff-1006 ø</id>");
        assertThat(mixed.pretty()).isNull();
        assertThat(MessageFormatter.preview("aø", 2)).isEqualTo("a");
    }

    @Test void previewAndPrettyLimitsUseBytesAndIncludeTheBoundary() {
        var xml = "<a><b>ø</b></a>";
        var bytes = xml.getBytes(UTF_8);
        assertThat(MessageFormatter.format(bytes, XML, bytes.length).pretty()).startsWith("<a>").contains("<b>ø</b>");
        assertThat(MessageFormatter.format(bytes, XML, bytes.length - 1).pretty()).isNull();
        assertThat(MessageFormatter.preview("aø!", 3)).isEqualTo("aø");
        assertThat(MessageFormatter.preview("aø!", 4)).isEqualTo("aø!");
        assertThat(MessageFormatter.preview("😀", 3)).isEmpty();
        assertThat(MessageFormatter.format(null, XML, 1)).isEqualTo(new MessageFormatter("", null, "Null value"));
        assertThat(MessageFormatter.format(bytes, TEXT, 1)).isEqualTo(new MessageFormatter(xml, null, ""));
    }
}
