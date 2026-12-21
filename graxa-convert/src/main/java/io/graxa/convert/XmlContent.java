package io.graxa.convert;

import com.fasterxml.jackson.core.JsonPointer;

import javax.xml.XMLConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import javax.xml.stream.util.StreamReaderDelegate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Observe Jackson's StAX stream before it folds attributes and children into the same JSON keys. */
final class XmlContent extends StreamReaderDelegate {
    final Node root = new Node(false);
    private final ArrayDeque<Node> stack = new ArrayDeque<>();

    XmlContent(XMLStreamReader reader) {
        super(reader);
        start(root);
    }

    // Hide schema-instance metadata from Jackson's local-name fields. Expose nil first
    // so Jackson handles it even when an ordinary attribute precedes it.
    private int[] visible;
    private int count;

    private void start(Node node) {
        stack.push(node);
        int size = super.getAttributeCount();
        visible = null;
        count = size;
        for (int i = 0; i < size; i++) {
            if (XMLConstants.W3C_XML_SCHEMA_INSTANCE_NS_URI.equals(super.getAttributeNamespace(i))) {
                if (visible == null) {
                    visible = new int[size];
                    for (int k = 0; k < i; k++) visible[k] = k;
                    count = i;
                }
                String value = xmlTrim(super.getAttributeValue(i));   // XML Schema collapses whitespace
                if ("nil".equals(super.getAttributeLocalName(i)) && ("true".equals(value) || "1".equals(value))) {
                    node.nil = true;
                    System.arraycopy(visible, 0, visible, 1, count);
                    count++;
                    visible[0] = i;
                }
            } else {
                if (visible != null) visible[count++] = i;
                node.add(super.getAttributeLocalName(i), true).text.append(super.getAttributeValue(i));
            }
        }
    }

    private int index(int i) { return visible == null ? i : visible[i]; }
    @Override public int getAttributeCount() { return count; }
    @Override public String getAttributeLocalName(int i) { return super.getAttributeLocalName(index(i)); }
    @Override public String getAttributeNamespace(int i) { return super.getAttributeNamespace(index(i)); }
    @Override public String getAttributeValue(int i) {
        // Jackson recognizes the canonical spelling of the nil flag exposed first.
        return i == 0 && stack.peek().nil ? "true" : super.getAttributeValue(index(i));
    }
    @Override public javax.xml.namespace.QName getAttributeName(int i) {
        return super.getAttributeName(index(i));
    }

    @Override public int next() throws XMLStreamException {
        int event = super.next();
        switch (event) {
            case START_ELEMENT -> start(stack.peek().add(getLocalName(), false));
            case END_ELEMENT -> {
                Node node = stack.pop();
                // A nil element must be empty: content next to xsi:nil would otherwise be lost silently.
                if (node.nil && (node.hasElements || !xmlBlank(node.text)))
                    throw new ConversionException(ConversionException.Reason.VALUE_INVALID,
                            XmlToAvro.preview(getLocalName()) + ": xsi:nil=\"true\" element has content");
            }
            case CHARACTERS, CDATA, SPACE -> {
                if (!stack.isEmpty()) stack.peek().text.append(getText());
            }
        }
        return event;
    }

    /** XML whitespace is only space, tab, CR and LF: U+3000 and friends are content. */
    static boolean xmlBlank(CharSequence text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c != ' ' && c != '\t' && c != '\r' && c != '\n') return false;
        }
        return true;
    }

    static String xmlTrim(String text) {
        int start = 0, end = text.length();
        while (start < end && xmlBlank(text.substring(start, start + 1))) start++;
        while (end > start && xmlBlank(text.substring(end - 1, end))) end--;
        return text.substring(start, end);
    }

    static final class Node {
        private final boolean attribute;
        private boolean hasElements;
        private boolean nil;
        private final StringBuilder text = new StringBuilder();
        private final Map<String, List<Node>> children = new LinkedHashMap<>();

        Node(boolean attribute) { this.attribute = attribute; }

        boolean attribute() { return attribute; }

        /** The occurrences of a local name, attributes first, in the order of Jackson's combined array. */
        List<Node> group(String name) { return children.get(name); }

        boolean attributesOnly() { return !hasElements && !children.isEmpty() && text.isEmpty(); }

        private Node add(String name, boolean attribute) {
            if (!attribute) hasElements = true;
            Node child = new Node(attribute);
            children.computeIfAbsent(name, ignored -> new ArrayList<>()).add(child);
            return child;
        }

        Node at(JsonPointer pointer) {
            Node node = this;
            while (!pointer.matches()) {
                if (pointer.getMatchingProperty().isEmpty()) {
                    Node selected = new Node(false);
                    selected.text.append(node.text);
                    return selected;
                }
                List<Node> group = node.children.get(pointer.getMatchingProperty());
                pointer = pointer.tail();
                if (group.size() == 1) node = group.getFirst();
                else {
                    node = group.get(pointer.getMatchingIndex());
                    pointer = pointer.tail();
                }
            }
            return node;
        }

        // Internal keys follow Jackson's tree (including combined attribute/element arrays).
        // Public paths index attributes and elements independently, and escape literal dots.
        // budget[0]: characters left for paths and values; false once spent (the map is then incomplete).
        boolean collect(String key, String path, Set<String> consumed, Map<String, String> out, long[] budget) {
            if (!nil && !consumed.contains(key) && (children.isEmpty()
                    || (!text.isEmpty() && (!hasElements || !xmlBlank(text))))) {
                String name = path.isEmpty() ? "#text" : path;
                budget[0] -= name.length() + text.length();
                if (budget[0] < 0) return false;
                out.put(name, text.toString());
            }
            for (var entry : children.entrySet()) {
                String name = entry.getKey();
                List<Node> group = entry.getValue();
                long attributes = group.stream().filter(n -> n.attribute).count();
                for (int i = 0; i < group.size(); i++) {
                    Node child = group.get(i);
                    // A nil node without attributes adds nothing: skip it before building its path,
                    // so many nil leaves under a long path cost no copying.
                    if (child.nil && child.children.isEmpty()) continue;
                    long count = child.attribute ? attributes : group.size() - attributes;
                    long index = child.attribute ? i : i - attributes;
                    String part = (child.attribute ? "@" : "") + name.replace(".", "\\.")
                            + (count > 1 ? "[" + index + "]" : "");
                    if (!child.collect(key + "/" + name + (group.size() > 1 ? "/" + i : ""),
                            path.isEmpty() ? part : path + "." + part, consumed, out, budget)) return false;
                }
            }
            return true;
        }
    }
}
