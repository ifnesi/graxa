package io.graxa.dlq;

import org.w3c.dom.CDATASection;
import org.w3c.dom.Element;
import org.w3c.dom.Text;
import org.xml.sax.InputSource;
import org.xml.sax.helpers.DefaultHandler;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.util.HexFormat;

import static java.nio.charset.StandardCharsets.UTF_8;

record MessageFormatter(String raw, String pretty, String note) {
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

    static MessageFormatter format(byte[] bytes, DlqProperties.ValueFormat format, long limit) {
        if (bytes == null) return new MessageFormatter("", null, "Null value");
        var input = ByteBuffer.wrap(bytes);
        var decoder = UTF_8.newDecoder();
        var chars = CharBuffer.allocate(bytes.length);
        var result = decoder.decode(input, chars, true);
        if (result.isError()) {
            var text = new StringBuilder();
            while (result.isError()) {
                text.append(chars.flip());
                for (int i = 0; i < result.length(); i++)
                    text.append("\\x").append(HexFormat.of().toHexDigits(input.get()));
                result = decoder.decode(input, chars.clear(), true);
            }
            // Binary or another encoding (a share group DLQ can hold anything): shown as is.
            return new MessageFormatter(text.append(chars.flip()).toString(), null,
                    "Not UTF-8 text: shown as is, bytes that are not UTF-8 as \\xNN.");
        }
        String raw = chars.flip().toString();
        boolean auto = format == null || format == DlqProperties.ValueFormat.AUTO;
        if (auto) format = detect(raw);
        if (format == DlqProperties.ValueFormat.TEXT) return new MessageFormatter(raw, null, "");
        if (bytes.length > limit) return new MessageFormatter(raw, null, "Raw value exceeds the pretty-print limit.");
        try {
            String body = raw.replaceFirst("^[\\uFEFF\\s]+", "");   // a byte order mark or blank lines before the value
            String formatted = format == DlqProperties.ValueFormat.XML ? xml(body)
                    : JSON.writerWithDefaultPrettyPrinter().writeValueAsString(JSON.readTree(body));
            return new MessageFormatter(raw, formatted, "");
        } catch (Exception | StackOverflowError invalid) {
            return new MessageFormatter(raw, null, auto
                    ? "Looks like " + format + " but does not parse: shown as is."
                    : "Cannot safely parse " + format + ". Showing raw value.");
        }
    }

    /** XML when the value starts with '<', JSON with '{' or '[', otherwise plain text. */
    static DlqProperties.ValueFormat detect(String raw) {
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == '\uFEFF' || Character.isWhitespace(c)) continue;
            return c == '<' ? DlqProperties.ValueFormat.XML
                    : c == '{' || c == '[' ? DlqProperties.ValueFormat.JSON : DlqProperties.ValueFormat.TEXT;
        }
        return DlqProperties.ValueFormat.TEXT;
    }

    private static String xml(String raw) throws Exception {
        var factory = DocumentBuilderFactory.newDefaultInstance();
        factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
        factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
        factory.setAttribute("jdk.xml.maxElementDepth", 128);
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
        factory.setXIncludeAware(false);
        factory.setExpandEntityReferences(false);
        var parser = factory.newDocumentBuilder();
        parser.setErrorHandler(new DefaultHandler());
        var document = parser.parse(new InputSource(new StringReader(raw)));
        indent(document.getDocumentElement(), "\n");
        var transforms = TransformerFactory.newDefaultInstance();
        transforms.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
        transforms.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        transforms.setAttribute(XMLConstants.ACCESS_EXTERNAL_STYLESHEET, "");
        var transformer = transforms.newTransformer();
        transformer.setOutputProperty(OutputKeys.METHOD, "xml");
        transformer.setOutputProperty(OutputKeys.INDENT, "no");
        transformer.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "yes");
        var out = new StringWriter();
        transformer.transform(new DOMSource(document), new StreamResult(out));
        return out.toString();
    }

    // Transformer indentation can insert whitespace next to CDATA, comments and
    // processing instructions. Only add line breaks inside element-only containers:
    // child elements (and comments or processing instructions) separated by nothing
    // but whitespace, which is replaced. Real text or CDATA leaves the element as is.
    private static void indent(Element parent, String margin) {
        if (!parent.hasChildNodes() || "preserve".equals(parent.getAttribute("xml:space"))) return;
        boolean hasElement = false;
        for (var child = parent.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (child instanceof CDATASection) return;
            if (child instanceof Text text && !text.getData().isBlank()) return; // mixed content
            if (child instanceof Element) hasElement = true;
        }
        if (!hasElement) return;
        for (var child = parent.getFirstChild(); child != null; ) {
            var next = child.getNextSibling();
            if (child instanceof Text) parent.removeChild(child); // whitespace only, checked above
            child = next;
        }
        var document = parent.getOwnerDocument();
        String inner = margin + "  ";
        for (var child = parent.getFirstChild(); child != null; child = child.getNextSibling()) {
            parent.insertBefore(document.createTextNode(inner), child);
            if (child instanceof Element element) indent(element, inner);
        }
        parent.appendChild(document.createTextNode(margin));
    }

    static String preview(String value, long limit) {
        byte[] bytes = value.getBytes(UTF_8);
        if (bytes.length <= limit) return value;
        int end = (int) limit;
        while (end > 0 && (bytes[end] & 0xc0) == 0x80) end--;
        return new String(bytes, 0, end, UTF_8);
    }
}
