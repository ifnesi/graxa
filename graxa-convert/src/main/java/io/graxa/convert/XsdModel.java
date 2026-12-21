package io.graxa.convert;

import com.fasterxml.jackson.core.JsonPointer;
import org.apache.xerces.impl.xs.XSImplementationImpl;
import org.apache.xerces.xs.*;
import org.w3c.dom.DOMError;
import org.w3c.dom.ls.LSInput;
import org.w3c.dom.ls.LSResourceResolver;

import javax.xml.XMLConstants;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.regex.Pattern;

/**
 * The structure an XSD declares for one element, reduced to what the converter reads: attributes
 * and child elements by local name, their Avro scalar type, repetition and optionality.
 *
 * <p>Wildcards: the outermost {@code xs:any} (lax or strict) on a path admits the schema set's
 * global elements that no declaration references, the way a shipment event's {@code extensions} admits
 * {@code vessel}, {@code seal} and the other carrier extensions. Elements admitted that way do not expand their
 * own wildcards (that would recurse through the whole schema set); every unexpanded wildcard,
 * {@code processContents="skip"} and {@code xs:anyAttribute} leaves the element open, so names
 * seen in samples may be added there: child elements where an element wildcard allows them,
 * attributes where an attribute wildcard does. A recursive type is cut where it repeats.
 */
final class XsdModel {
    static final class Node {
        final String name;
        final boolean attribute;
        String type;               // Avro scalar for a simple-typed element or attribute, else null
        String textType;           // own text beside attributes or children (simple or mixed content)
        boolean complex;           // has (or may have) attributes or children
        boolean repeated, required, wildcard;
        // What samples may add: xs:any opens child elements, xs:anyAttribute attributes. Neither admits
        // text in element-only content; only xs:anyType and a recursive cut leave text to samples.
        boolean openElements, openAttributes, openText;
        String doc;
        final Map<String, Node> children = new LinkedHashMap<>();

        Node(String name, boolean attribute) {
            this.name = name;
            this.attribute = attribute;
        }

        boolean open() { return openElements || openAttributes; }
    }

    private static final int MAX_DOC = 500;
    private static final Pattern DOCUMENTATION =
            Pattern.compile("<(?:[\\w.-]+:)?documentation\\b[^>]*>(.*?)</(?:[\\w.-]+:)?documentation>", Pattern.DOTALL);

    private final XSModel model;
    private final boolean wildcardArrays;
    final List<String> report = new ArrayList<>();
    private final Set<XSElementDeclaration> referenced = new HashSet<>();
    private final List<XSElementDeclaration> candidates = new ArrayList<>();

    private XsdModel(XSModel model, boolean wildcardArrays) {
        this.model = model;
        this.wildcardArrays = wildcardArrays;
        var globals = model.getComponents(XSConstants.ELEMENT_DECLARATION);
        for (int i = 0; i < globals.getLength(); i++) collectReferences(((XSElementDeclaration) globals.item(i)).getTypeDefinition(), new HashSet<>());
        var types = model.getComponents(XSConstants.TYPE_DEFINITION);
        for (int i = 0; i < types.getLength(); i++) collectReferences((XSTypeDefinition) types.item(i), new HashSet<>());
        for (int i = 0; i < globals.getLength(); i++) {
            var element = (XSElementDeclaration) globals.item(i);
            if (!element.getAbstract() && !referenced.contains(element)) candidates.add(element);
        }
    }

    /** Loads the schema (and its includes and imports, local files only). Errors stop the run. */
    static XsdModel load(Path xsd, boolean wildcardArrays) {
        if (!Files.isRegularFile(xsd)) throw new IllegalArgumentException("--xsd " + xsd + ": not a readable file");
        XSLoader loader = new XSImplementationImpl().createXSLoader(null);
        var config = loader.getConfig();
        List<String> errors = new ArrayList<>();
        config.setParameter("error-handler", (org.w3c.dom.DOMErrorHandler) error -> {
            if (error.getSeverity() != DOMError.SEVERITY_WARNING) errors.add(error.getMessage());
            return true;
        });
        // Includes and imports resolve to local files only: never fetch a schema over the network.
        config.setParameter("resource-resolver", (LSResourceResolver) (type, ns, publicId, systemId, base) -> {
            if (systemId == null) return null;
            URI target = base == null ? URI.create(systemId) : URI.create(base).resolve(systemId);
            if (!"file".equals(target.getScheme())) {
                errors.add("refusing non-local schema location " + target);
                return new Input(publicId, target.toString(), "<xs:schema xmlns:xs=\"" + XMLConstants.W3C_XML_SCHEMA_NS_URI + "\"/>");
            }
            return null;
        });
        XSModel model = loader.loadURI(xsd.toAbsolutePath().normalize().toUri().toString());
        if (!errors.isEmpty() || model == null)
            throw new IllegalArgumentException("--xsd " + xsd + ": " + (errors.isEmpty() ? "no schema loaded" : String.join("; ", errors)));
        return new XsdModel(model, wildcardArrays);
    }

    /** Global element names a document may start with: those no declaration references. */
    List<String> roots() {
        return candidates.stream().map(XSObject::getName).sorted().toList();
    }

    /** The declared structure of the record: the document root, then recordPath through it. */
    Node record(String root, JsonPointer recordPath) {
        XSElementDeclaration declaration = null;
        var globals = model.getComponents(XSConstants.ELEMENT_DECLARATION);
        for (int i = 0; i < globals.getLength(); i++) {
            var element = (XSElementDeclaration) globals.item(i);
            if (element.getName().equals(root)) {
                if (declaration != null) throw new IllegalArgumentException("--root " + root + " is declared in several namespaces");
                declaration = element;
            }
        }
        if (declaration == null)
            throw new IllegalArgumentException("--root " + root + " is not a global element of the XSD" + FieldHints.suggest(root, roots()));
        Node node = element(declaration, 1, 1, false, new ArrayDeque<>(), "");
        String path = root;
        for (var step = recordPath; !step.matches(); step = step.tail()) {
            if (step.getMatchingIndex() >= 0 && step.getMatchingProperty().matches("[0-9]+")) continue;
            String name = step.getMatchingProperty();
            Node child = node.children.get(name);
            if (child == null || child.attribute || !child.complex)
                throw new IllegalArgumentException("--record-path " + recordPath + ": " + path + " declares no element " + name);
            node = child;
            path += "/" + name;
        }
        return node;
    }

    private Node element(XSElementDeclaration declaration, int min, int max, boolean expanded,
                         Deque<Object> stack, String path) {
        Node node = new Node(declaration.getName(), false);
        node.required = min > 0;
        node.repeated = max != 1;
        node.doc = doc(declaration.getAnnotations(), declaration.getTypeDefinition());
        XSTypeDefinition type = declaration.getTypeDefinition();
        String location = path.isEmpty() ? declaration.getName() : path + "/" + declaration.getName();
        if (type instanceof XSSimpleTypeDefinition simple) {
            node.type = scalar(simple, location);
            node.doc = join(node.doc, facets(simple));
            return node;
        }
        var complex = (XSComplexTypeDefinition) type;
        node.complex = true;
        if (XMLConstants.W3C_XML_SCHEMA_NS_URI.equals(complex.getNamespace()) && "anyType".equals(complex.getName())) {
            node.openElements = node.openAttributes = node.openText = true;
            report.add("xsd " + location + ": xs:anyType, structure left to samples and unknown-fields");
            return node;
        }
        Object key = complex.getAnonymous() ? declaration : complex;
        if (stack.contains(key)) {
            report.add("xsd " + location + ": recursive type cut here (left to unknown-fields)");
            node.openElements = node.openAttributes = node.openText = true;
            return node;
        }
        stack.push(key);
        var uses = complex.getAttributeUses();
        for (int i = 0; i < uses.getLength(); i++) {
            var use = (XSAttributeUse) uses.item(i);
            var attribute = use.getAttrDeclaration();
            if (XMLConstants.W3C_XML_SCHEMA_INSTANCE_NS_URI.equals(attribute.getNamespace())) continue;
            Node a = new Node(attribute.getName(), true);
            a.required = use.getRequired();
            a.type = scalar(attribute.getTypeDefinition(), location + "/@" + attribute.getName());
            a.doc = join(doc(attribute.getAnnotations(), attribute.getTypeDefinition()), facets(attribute.getTypeDefinition()));
            if (use.getConstraintType() == XSConstants.VC_DEFAULT) a.doc = join(a.doc, "XSD default " + use.getValueConstraintValue().getNormalizedValue());
            node.children.put(a.name, a);
        }
        if (complex.getAttributeWildcard() != null) node.openAttributes = true;
        switch (complex.getContentType()) {
            case XSComplexTypeDefinition.CONTENTTYPE_SIMPLE -> {
                node.textType = scalar(complex.getSimpleType(), location + "/#text");
                node.doc = join(node.doc, facets(complex.getSimpleType()));
            }
            case XSComplexTypeDefinition.CONTENTTYPE_MIXED -> {
                node.textType = "string";
                particle(complex.getParticle(), node, 1, 1, false, expanded, stack, location);
            }
            case XSComplexTypeDefinition.CONTENTTYPE_ELEMENT ->
                    particle(complex.getParticle(), node, 1, 1, false, expanded, stack, location);
            default -> { /* empty: attributes only */ }
        }
        stack.pop();
        return node;
    }

    private void particle(XSParticle particle, Node parent, int min, int max, boolean choice, boolean expanded,
                          Deque<Object> stack, String path) {
        if (particle == null) return;
        int pMin = choice ? 0 : multiply(min, particle.getMinOccurs());
        int pMax = particle.getMaxOccursUnbounded() ? -1 : multiply(max, particle.getMaxOccurs());
        if (max < 0) pMax = -1;
        XSTerm term = particle.getTerm();
        if (term instanceof XSElementDeclaration element) {
            add(parent, element(element, pMin, pMax, expanded, stack, path), path);
        } else if (term instanceof XSModelGroup group) {
            var items = group.getParticles();
            boolean isChoice = group.getCompositor() == XSModelGroup.COMPOSITOR_CHOICE;
            for (int i = 0; i < items.getLength(); i++)
                particle((XSParticle) items.item(i), parent, pMin, pMax, isChoice && items.getLength() > 1, expanded, stack, path);
        } else if (term instanceof XSWildcard wildcard) {
            if (expanded || wildcard.getProcessContents() == XSWildcard.PC_SKIP) {
                parent.openElements = true;
                return;
            }
            parent.openElements = true; // names outside the schema set may still appear
            int admitted = 0;
            for (var candidate : candidates) {
                var candidateType = candidate.getTypeDefinition();
                Object key = candidateType.getAnonymous() ? candidate : candidateType;
                if (!allows(wildcard, candidate.getNamespace()) || parent.children.containsKey(candidate.getName())
                        || stack.contains(key)) continue; // never an ancestor (extensions does not admit ShipmentEvent)
                Node child = element(candidate, 0, wildcardArrays && pMax != 1 ? -1 : 1, true, stack, path);
                child.wildcard = true;
                add(parent, child, path);
                admitted++;
            }
            if (admitted > 0)
                report.add("xsd " + path + ": wildcard admits " + admitted + " global elements as "
                        + (wildcardArrays && pMax != 1 ? "arrays" : "single records") + " (--wildcard-elements)");
        }
    }

    private void add(Node parent, Node child, String path) {
        Node existing = parent.children.get(child.name);
        if (existing == null) {
            parent.children.put(child.name, child);
            return;
        }
        if (existing.attribute) {
            report.add("xsd " + path + ": element " + child.name + " has the name of an attribute; kept the attribute");
            return;
        }
        // The same element twice in one content model: it repeats.
        existing.repeated = true;
        existing.required |= child.required;
    }

    private static int multiply(int a, int b) {
        if (a < 0 || b < 0) return -1;
        long product = (long) a * b;
        return product > Integer.MAX_VALUE ? -1 : (int) product;
    }

    private static boolean allows(XSWildcard wildcard, String namespace) {
        var list = wildcard.getNsConstraintList();
        boolean listed = false;
        for (int i = 0; i < list.getLength(); i++) listed |= Objects.equals(list.item(i), namespace);
        return switch (wildcard.getConstraintType()) {
            case XSWildcard.NSCONSTRAINT_LIST -> listed;
            case XSWildcard.NSCONSTRAINT_NOT -> !listed && namespace != null;
            default -> true;
        };
    }

    /** The Avro scalar for an XSD simple type. */
    private String scalar(XSSimpleTypeDefinition type, String location) {
        switch (type.getVariety()) {
            case XSSimpleTypeDefinition.VARIETY_LIST -> { return "string"; }
            case XSSimpleTypeDefinition.VARIETY_UNION -> {
                Set<String> members = new LinkedHashSet<>();
                var list = type.getMemberTypes();
                for (int i = 0; i < list.getLength(); i++) members.add(scalar((XSSimpleTypeDefinition) list.item(i), location));
                if (members.size() == 1) return members.iterator().next();
                if (Set.of("int", "long", "float", "double").containsAll(members)) return "double";
                return "string";
            }
            default -> { }
        }
        return switch (type.getBuiltInKind()) {
            case XSConstants.BOOLEAN_DT -> "boolean";
            case XSConstants.FLOAT_DT -> "float";
            case XSConstants.DOUBLE_DT -> "double";
            case XSConstants.DECIMAL_DT -> decimal(type, location);
            case XSConstants.INT_DT, XSConstants.SHORT_DT, XSConstants.BYTE_DT,
                 XSConstants.UNSIGNEDSHORT_DT, XSConstants.UNSIGNEDBYTE_DT -> "int";
            case XSConstants.LONG_DT, XSConstants.UNSIGNEDINT_DT -> "long";
            case XSConstants.INTEGER_DT, XSConstants.NONNEGATIVEINTEGER_DT, XSConstants.POSITIVEINTEGER_DT,
                 XSConstants.NONPOSITIVEINTEGER_DT, XSConstants.NEGATIVEINTEGER_DT, XSConstants.UNSIGNEDLONG_DT -> {
                report.add("xsd " + location + ": unbounded xs:integer mapped to long (values beyond 64 bits go to the DLQ)");
                yield "long";
            }
            case XSConstants.DATETIME_DT -> "timestamp-millis";
            case XSConstants.DATE_DT -> "date";
            case XSConstants.TIME_DT -> "time-millis";
            default -> "string";
        };
    }

    /** xs:decimal with totalDigits is an exact Avro decimal; without it the precision is unknown. */
    private String decimal(XSSimpleTypeDefinition type, String location) {
        String total = type.getLexicalFacetValue(XSSimpleTypeDefinition.FACET_TOTALDIGITS);
        String fraction = type.getLexicalFacetValue(XSSimpleTypeDefinition.FACET_FRACTIONDIGITS);
        if (total == null) {
            report.add("xsd " + location + ": xs:decimal without totalDigits mapped to double (inexact);"
                    + " set a decimal logical type with your precision for exact amounts");
            return "double";
        }
        int precision = Integer.parseInt(total.trim());
        int scale = fraction == null ? 0 : Math.min(Integer.parseInt(fraction.trim()), precision);
        return "decimal(" + precision + "," + scale + ")";
    }

    private static String facets(XSSimpleTypeDefinition type) {
        if (type == null || type.getVariety() != XSSimpleTypeDefinition.VARIETY_ATOMIC) return null;
        List<String> parts = new ArrayList<>();
        String[][] bounds = {{"minInclusive", ">="}, {"minExclusive", ">"}, {"maxInclusive", "<="}, {"maxExclusive", "<"}};
        short[] kinds = {XSSimpleTypeDefinition.FACET_MININCLUSIVE, XSSimpleTypeDefinition.FACET_MINEXCLUSIVE,
                XSSimpleTypeDefinition.FACET_MAXINCLUSIVE, XSSimpleTypeDefinition.FACET_MAXEXCLUSIVE};
        for (int i = 0; i < kinds.length; i++) {
            String value = type.getLexicalFacetValue(kinds[i]);
            if (value != null) parts.add(bounds[i][1] + " " + value);
        }
        var enumeration = type.getLexicalEnumeration();
        if (enumeration != null && enumeration.getLength() > 0) {
            List<String> values = new ArrayList<>();
            for (int i = 0; i < Math.min(enumeration.getLength(), 20); i++) values.add(enumeration.item(i));
            parts.add("one of " + String.join("|", values) + (enumeration.getLength() > 20 ? "|…" : ""));
        }
        if (parts.isEmpty()) return null; // a plain built-in type says nothing the Avro type does not
        String builtIn = builtInName(type);
        return "XSD " + (builtIn == null ? "" : "xs:" + builtIn + " ") + String.join(", ", parts);
    }

    private static String builtInName(XSTypeDefinition type) {
        for (XSTypeDefinition t = type; t != null; t = t.getBaseType()) {
            if (XMLConstants.W3C_XML_SCHEMA_NS_URI.equals(t.getNamespace()) && !t.getAnonymous()) return t.getName();
            if (t == t.getBaseType()) break;
        }
        return null;
    }

    private static String doc(XSObjectList annotations, XSTypeDefinition type) {
        String text = documentation(annotations);
        if (text == null && type != null && type.getAnonymous())
            text = documentation(type instanceof XSComplexTypeDefinition c ? c.getAnnotations()
                    : ((XSSimpleTypeDefinition) type).getAnnotations());
        return text;
    }

    private static String documentation(XSObjectList annotations) {
        for (int i = 0; annotations != null && i < annotations.getLength(); i++) {
            String text = documentation((XSAnnotation) annotations.item(i));
            if (text != null) return text;
        }
        return null;
    }

    private static String documentation(XSAnnotation annotation) {
        if (annotation == null) return null;
        var matcher = DOCUMENTATION.matcher(annotation.getAnnotationString());
        List<String> parts = new ArrayList<>();
        while (matcher.find()) {
            String text = matcher.group(1).replaceAll("<[^>]+>", " ").replace("&lt;", "<").replace("&gt;", ">")
                    .replace("&quot;", "\"").replace("&apos;", "'").replace("&amp;", "&").replaceAll("\\s+", " ").strip();
            if (!text.isEmpty()) parts.add(text);
        }
        if (parts.isEmpty()) return null;
        String text = String.join(" ", parts);
        return text.codePointCount(0, text.length()) <= MAX_DOC ? text : text.substring(0, text.offsetByCodePoints(0, MAX_DOC)) + "…";
    }

    private static String join(String a, String b) {
        if (a == null) return b;
        if (b == null) return a;
        return a + " (" + b + ")";
    }

    private void collectReferences(XSTypeDefinition type, Set<XSTypeDefinition> seen) {
        if (!(type instanceof XSComplexTypeDefinition complex) || !seen.add(type)) return;
        collectReferences(complex.getParticle(), seen);
    }

    private void collectReferences(XSParticle particle, Set<XSTypeDefinition> seen) {
        if (particle == null) return;
        XSTerm term = particle.getTerm();
        if (term instanceof XSElementDeclaration element) {
            if (element.getScope() == XSConstants.SCOPE_GLOBAL) referenced.add(element);
            collectReferences(element.getTypeDefinition(), seen);
        } else if (term instanceof XSModelGroup group) {
            var items = group.getParticles();
            for (int i = 0; i < items.getLength(); i++) collectReferences((XSParticle) items.item(i), seen);
        }
    }

    /** A placeholder for a refused schema location (the error is already recorded). */
    private record Input(String publicId, String systemId, String data) implements LSInput {
        public java.io.Reader getCharacterStream() { return null; }
        public void setCharacterStream(java.io.Reader r) { }
        public java.io.InputStream getByteStream() { return null; }
        public void setByteStream(java.io.InputStream s) { }
        public String getStringData() { return data; }
        public void setStringData(String d) { }
        public String getSystemId() { return systemId; }
        public void setSystemId(String id) { }
        public String getPublicId() { return publicId; }
        public void setPublicId(String id) { }
        public String getBaseURI() { return null; }
        public void setBaseURI(String uri) { }
        public String getEncoding() { return null; }
        public void setEncoding(String e) { }
        public boolean getCertifiedText() { return false; }
        public void setCertifiedText(boolean b) { }
    }
}
