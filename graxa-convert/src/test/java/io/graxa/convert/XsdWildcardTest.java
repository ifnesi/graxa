package io.graxa.convert;

import com.fasterxml.jackson.core.JsonPointer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * SuggestSchema --xsd with wildcards: xs:anyAttribute admits attributes, xs:any child elements, and
 * neither admits text in element-only content. Each XML occurrence is judged by its own kind.
 */
class XsdWildcardTest {
    @TempDir Path dir;
    private static final String SUBJECT = "shipment-xml-avro-value";
    private int run;

    /** The audit's C2-34 fixture, as written. */
    private static final String C2_34_XSD = """
            <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema"><xs:element name="head" type="xs:string"/>\
            <xs:element name="sub" type="xs:string" substitutionGroup="head"/><xs:complexType name="Node"><xs:sequence>\
            <xs:element name="same" type="xs:int"/><xs:element name="n" type="xs:int"/>\
            <xs:element name="child" type="Node" minOccurs="0"/><xs:element ref="head"/>\
            <xs:element name="open" type="xs:anyType"/><xs:element name="extension"><xs:complexType><xs:sequence>\
            <xs:any processContents="skip"/></xs:sequence></xs:complexType></xs:element></xs:sequence>\
            <xs:attribute name="same" type="xs:string"/><xs:anyAttribute/></xs:complexType>\
            <xs:element name="root" type="Node"/></xs:schema>""";
    private static final String C2_34_XML = """
            <root same="yes" extra="3"><n>bad</n><n>2</n><open><a/></open><other/><extension><q>3</q></extension></root>""";

    private record Result(Schema schema, String report, Path out) {}

    private Result suggest(String xsd, List<String> options, String... samples) throws IOException {
        Path out = dir.resolve("out" + run++);
        var args = new ArrayList<>(List.of("--from", "shipment-xml", "--out", out.toString(),
                "--xsd", file("schema.xsd", xsd), "--root", "root"));
        args.addAll(options);
        for (int i = 0; i < samples.length; i++) args.add(file("s" + run + "-" + i + ".xml", samples[i]));
        SuggestSchema.run(args.toArray(String[]::new));
        return new Result(new Schema.Parser().parse(Files.readString(out.resolve(SUBJECT + ".avsc"))),
                Files.readString(out.resolve("report.txt")), out);
    }

    private Result suggest(String xsd, String... samples) throws IOException {
        return suggest(xsd, List.of(), samples);
    }

    private String file(String name, String content) throws IOException {
        return Files.writeString(dir.resolve(name), content).toString();
    }

    private static XmlToAvro converter(Result result) throws IOException {
        Path file = result.out().resolve("full.yaml");
        Files.writeString(file, Files.readString(result.out().resolve("routes.yaml")) + "applicationId: sample\ndlqTopic: dead\n");
        var d = Routes.load(file.toString()).routes().getFirst().destinations().getFirst();
        return new XmlToAvro(result.schema(), d.recordPath(), d.rename(), d.unknownFields(), d.emptyAsNull());
    }

    /** A root element with this content model. */
    private static String xsd(String content) {
        return """
                <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
                  <xs:element name="root"><xs:complexType>%s</xs:complexType></xs:element>
                </xs:schema>""".formatted(content);
    }

    private static final String SEQUENCE = "<xs:sequence><xs:element name=\"x\" type=\"xs:int\" minOccurs=\"0\"/>%s</xs:sequence>";
    private static final String ANY = "<xs:any processContents=\"skip\" minOccurs=\"0\" maxOccurs=\"unbounded\"/>";
    private static final String ANY_ATTRIBUTE = "<xs:anyAttribute processContents=\"skip\"/>";

    private static void assertFields(Schema record, String... names) {
        assertEquals(List.of(names), record.getFields().stream().map(Schema.Field::name).toList(), record.toString());
    }

    private static Schema single(Schema field) {
        return field.getType() == Schema.Type.UNION ? field.getTypes().getLast() : field;
    }

    @Test void theAuditFixtureInfersTheAttributeAndReportsTheChild() throws Exception {
        var result = suggest(C2_34_XSD, C2_34_XML);
        assertNotNull(result.schema().getField("extra"), result.report());
        assertNull(result.schema().getField("other"), result.report());
        assertTrue(result.report().contains("extra 1/1 long"), result.report());
        assertTrue(result.report().contains("not in XSD <root> other (1x, left to unknown-fields)"), result.report());
        // xs:anyType still leaves everything to samples, and the recursive cut is unchanged.
        assertTrue(result.report().contains("open.a 1/1 string"), result.report());
        assertTrue(result.report().contains("recursive type cut here"), result.report());
        // Below the cut, samples supply attributes, children and text.
        var cut = suggest(C2_34_XSD, "<root><n>1</n><child a=\"1\">t<q>2</q></child></root>");
        var child = single(cut.schema().getField("child").schema());
        assertEquals(Set.of("a", "q", "childText"), Set.copyOf(child.getFields().stream().map(Schema.Field::name).toList()),
                cut.report());
    }

    @Test void eachWildcardOpensOnlyItsOwnKind() throws Exception {
        String sample = "<root a=\"1\"><x>1</x><y>2</y></root>";
        var attributes = suggest(xsd(SEQUENCE.formatted("") + ANY_ATTRIBUTE), sample);
        assertFields(attributes.schema(), "x", "a");
        assertTrue(attributes.report().contains("not in XSD <root> y (1x"), attributes.report());
        var elements = suggest(xsd(SEQUENCE.formatted(ANY)), sample);
        assertFields(elements.schema(), "x", "y");
        assertTrue(elements.report().contains("not in XSD <root> @a (1x"), elements.report());
        var both = suggest(xsd(SEQUENCE.formatted(ANY) + ANY_ATTRIBUTE), sample);
        assertFields(both.schema(), "x", "a", "y");
        var neither = suggest(xsd(SEQUENCE.formatted("")), sample);
        assertFields(neither.schema(), "x");
        assertTrue(neither.report().contains("not in XSD <root> @a (1x"), neither.report());
        assertTrue(neither.report().contains("not in XSD <root> y (1x"), neither.report());
    }

    @Test void noWildcardAdmitsTextInElementOnlyContent() throws Exception {
        String sample = "<root>hello<y>2</y></root>";
        for (String content : List.of(SEQUENCE.formatted(ANY), SEQUENCE.formatted(ANY) + ANY_ATTRIBUTE)) {
            var result = suggest(xsd(content), sample);
            assertFields(result.schema(), "x", "y");
            assertTrue(result.report().contains("not in XSD <root> #text (1x"), result.report());
        }
        var attributes = suggest(xsd(SEQUENCE.formatted("") + ANY_ATTRIBUTE), "<root a=\"1\">hello<x>1</x></root>");
        assertFields(attributes.schema(), "x", "a");
        assertTrue(attributes.report().contains("not in XSD <root> #text (1x"), attributes.report());
    }

    @Test void mixedSimpleAndAnyTypeContentKeepTheirText() throws Exception {
        var mixed = suggest(xsd(SEQUENCE.formatted(ANY)).replace("<xs:complexType>", "<xs:complexType mixed=\"true\">"),
                "<root>hello<y>2</y></root>");
        assertFields(mixed.schema(), "x", "rootText", "y");
        var simple = suggest(xsd("<xs:simpleContent><xs:extension base=\"xs:int\">" + ANY_ATTRIBUTE
                + "</xs:extension></xs:simpleContent>"), "<root unit=\"kg\">5</root>");
        assertFields(simple.schema(), "unit", "rootText");
        assertEquals(Schema.Type.INT, single(simple.schema().getField("rootText").schema()).getType());
        var anyType = suggest(xsd("<xs:sequence><xs:element name=\"open\" type=\"xs:anyType\"/></xs:sequence>"),
                "<root><open k=\"v\">t</open></root>");
        assertFields(single(anyType.schema().getField("open").schema()), "k", "openText");
    }

    @Test void aNameSeenAsAttributeAndChildGivesTheSameAnswerInEitherOrder() throws Exception {
        String xsd = xsd(SEQUENCE.formatted("") + ANY_ATTRIBUTE);
        // A rejected occurrence must not widen the type: the attribute is a number, the child text.
        String attribute = "<root vendor=\"5\"/>", element = "<root><vendor>B</vendor></root>";
        var first = suggest(xsd, attribute, element);
        var second = suggest(xsd, element, attribute);
        assertEquals(first.schema(), second.schema());
        for (var result : List.of(first, second)) {
            assertEquals(Schema.Type.LONG, single(result.schema().getField("vendor").schema()).getType(), result.report());
            assertTrue(result.report().contains("not in XSD <root> vendor (1x"), result.report());
            // Presence counts only admitted occurrences: the element-only sample doesn't supply vendor.
            assertTrue(result.report().contains("vendor 1/2 "), result.report());
        }
        var together = suggest(xsd, "<root vendor=\"5\"><vendor>B</vendor></root>");
        assertEquals(Schema.Type.LONG, single(together.schema().getField("vendor").schema()).getType(),
                "one admitted occurrence is no array: " + together.report());
        assertFalse(together.report().contains("samples repeat"), together.report());
    }

    @Test void aDeclarationCountsOnlyForItsOwnKind() throws Exception {
        var attribute = suggest(xsd(SEQUENCE.formatted("") + "<xs:attribute name=\"vendor\" type=\"xs:string\"/>"),
                "<root vendor=\"A\"><vendor>B</vendor></root>");
        assertEquals(Schema.Type.STRING, single(attribute.schema().getField("vendor").schema()).getType(), attribute.report());
        assertTrue(attribute.report().contains("not in XSD <root> vendor (1x"), attribute.report());
        var element = suggest(xsd(SEQUENCE.formatted("<xs:element name=\"vendor\" type=\"xs:string\" minOccurs=\"0\"/>")),
                "<root vendor=\"A\"><vendor>B</vendor></root>");
        assertEquals(Schema.Type.STRING, single(element.schema().getField("vendor").schema()).getType(), element.report());
        assertTrue(element.report().contains("not in XSD <root> @vendor (1x"), element.report());
        // Both kinds admitted (a declared attribute and an element wildcard): the combined field, as before.
        var both = suggest(xsd(SEQUENCE.formatted(ANY) + "<xs:attribute name=\"vendor\" type=\"xs:string\"/>"),
                "<root vendor=\"A\"><vendor>B</vendor></root>");
        assertTrue(both.report().contains("samples repeat vendor but the XSD allows one"), both.report());
        assertEquals(Schema.Type.ARRAY, single(both.schema().getField("vendor").schema()).getType(), both.report());
    }

    /** --required-if-always-present counts admitted occurrences only, per sample and per parent. */
    @Test void requirednessCountsOnlyAdmittedOccurrences() throws Exception {
        var required = List.of("--required-if-always-present");
        String xsd = xsd(SEQUENCE.formatted("") + ANY_ATTRIBUTE);
        var always = suggest(xsd, required, "<root vendor=\"A\"/>", "<root vendor=\"B\"><vendor>C</vendor></root>");
        assertEquals(Schema.Type.STRING, always.schema().getField("vendor").schema().getType(), always.report());
        var childOnly = suggest(xsd, required, "<root vendor=\"A\"/>", "<root><vendor>B</vendor></root>");
        assertEquals(Schema.Type.UNION, childOnly.schema().getField("vendor").schema().getType(), childOnly.report());
        var parents = suggest(xsd("<xs:sequence><xs:element name=\"item\" maxOccurs=\"unbounded\"><xs:complexType>"
                + ANY_ATTRIBUTE + "</xs:complexType></xs:element></xs:sequence>"), required,
                "<root><item a=\"1\"/><item><a>2</a></item></root>");
        var item = single(parents.schema().getField("item").schema()).getElementType();
        assertEquals(Schema.Type.UNION, single(item).getField("a").schema().getType(), parents.report());
    }

    @Test void repeatedParentsAndARecordPathUseEachOccurrencesOwnKind() throws Exception {
        String item = "<xs:element name=\"item\" minOccurs=\"0\" maxOccurs=\"unbounded\"><xs:complexType>"
                + ANY_ATTRIBUTE + "</xs:complexType></xs:element>";
        var repeated = suggest(xsd("<xs:sequence>" + item + "</xs:sequence>"),
                "<root><item a=\"1\"/><item><a>2</a></item></root>");
        var items = single(repeated.schema().getField("item").schema());
        assertFields(single(items.getElementType()), "a");
        assertTrue(repeated.report().contains("not in XSD item a (1x"), repeated.report());
        var path = suggest(xsd("<xs:sequence><xs:element name=\"body\"><xs:complexType>"
                        + "<xs:attribute name=\"id\" type=\"xs:string\"/>" + ANY_ATTRIBUTE + "</xs:complexType></xs:element></xs:sequence>"),
                List.of("--record-path", "/body"), "<root><body id=\"1\" x=\"2\"><y/></body></root>");
        assertFields(path.schema(), "id", "x");
        assertTrue(path.report().contains("not in XSD <root> y (1x"), path.report());
    }

    @Test void aSkippedFieldStillReportsWhatWasLeftOut() throws Exception {
        var result = suggest(xsd("<xs:sequence><xs:element name=\"meta\" minOccurs=\"0\"><xs:complexType>" + ANY_ATTRIBUTE
                + "</xs:complexType></xs:element></xs:sequence>"), "<root><meta><z>1</z></meta></root>");
        assertNull(result.schema().getField("meta"), result.report());
        assertTrue(result.report().contains("skipped meta"), result.report());
        assertTrue(result.report().contains("not in XSD meta z (1x"), result.report());
    }

    /** A field emitted as a scalar still reports what it left out, once. */
    @Test void aScalarFieldReportsWhatWasLeftOut() throws Exception {
        var simple = suggest(xsd(SEQUENCE.formatted("<xs:element name=\"y\" minOccurs=\"0\"><xs:complexType><xs:simpleContent>"
                + "<xs:extension base=\"xs:string\">" + ANY_ATTRIBUTE + "</xs:extension></xs:simpleContent></xs:complexType>"
                + "</xs:element>")), List.of("--unknown-fields", "strict"), "<root><y>hi<other>4</other></y></root>");
        assertEquals(1, count(simple.report(), "not in XSD y other (1x, left to unknown-fields)"), simple.report());
        var attribute = suggest(xsd(SEQUENCE.formatted("")), "<root><x extra=\"1\">5</x></root>");
        assertEquals(1, count(attribute.report(), "not in XSD x @extra (1x, left to unknown-fields)"), attribute.report());
    }

    private static int count(String text, String part) {
        return text.split(java.util.regex.Pattern.quote(part), -1).length - 1;
    }

    /** Under a declaration the kind of each occurrence decides: content that can't be matched fails, never guesses. */
    @Test void contentThatDoesNotMatchTheTreeFailsUnderADeclaration() throws Exception {
        Path xsd = Path.of(file("unmatched.xsd", xsd(SEQUENCE.formatted("") + ANY_ATTRIBUTE)));
        var sample = XmlToAvro.parse("<root a=\"1\"><a>2</a></root>");
        var other = XmlToAvro.parse("<root a=\"1\"/>");   // one occurrence of a, where the tree has two
        for (var content : Arrays.asList(other.content(), null)) {
            var inference = new SchemaInference(false, false, Set.of(), "drop");
            SuggestSchema.declareXsd(inference, xsd, false, "root", JsonPointer.empty());
            var document = new XmlToAvro.Document(sample.root(), sample.tree(), content);
            assertThrows(IllegalStateException.class, () -> inference.observe(document, JsonPointer.empty()));
        }
        // With no XSD nothing depends on the kind: the same mismatch infers as before.
        var free = new SchemaInference(false, false, Set.of(), "drop");
        free.observe(new XmlToAvro.Document(sample.root(), sample.tree(), other.content()), JsonPointer.empty());
        assertNotNull(free.suggest("r", null));
    }

    /**
     * The known limit, pinned: at run time the converter reads one value per local name, so an attribute
     * and a child of the same name arrive together and the message fails, whatever unknown-fields says.
     */
    @Test void anAttributeAndAChildOfOneNameFailAtRunTime() throws Exception {
        String sample = "<root vendor=\"A\"><vendor>B</vendor></root>";
        String schema = xsd(SEQUENCE.formatted("") + "<xs:attribute name=\"vendor\" type=\"xs:string\"/>");
        for (String mode : List.of("drop", "strict", "capture:extras")) {
            var converter = converter(suggest(schema, List.of("--unknown-fields", mode), sample));
            var failure = assertThrows(ConversionException.class, () -> converter.convert(sample), mode);
            assertEquals(ConversionException.Reason.SHAPE_INVALID, failure.reason(), mode);
        }
    }

    @Test void theAuditCaseAtRunTimeFollowsUnknownFields() throws Exception {
        // The audit sample has <n>bad</n>, which fails VALUE_INVALID before unknown fields are looked at.
        String valid = C2_34_XML.replace("<n>bad</n><n>2</n>", "<n>2</n>").replace("<other/>", "<other>o</other>");
        GenericRecord dropped = converter(suggest(C2_34_XSD, List.of("--unknown-fields", "drop"), valid)).convert(valid);
        assertEquals(3L, dropped.get("extra"));
        assertNull(dropped.getSchema().getField("other"));
        var strict = converter(suggest(C2_34_XSD, List.of("--unknown-fields", "strict"), valid));
        var failure = assertThrows(ConversionException.class, () -> strict.convert(valid));
        assertEquals(ConversionException.Reason.UNKNOWN_FIELDS, failure.reason());
        assertTrue(failure.getMessage().contains("other"), failure.getMessage());
        GenericRecord captured = converter(suggest(C2_34_XSD, List.of("--unknown-fields", "capture:extras"), valid)).convert(valid);
        var extras = (Map<?, ?>) captured.get("extras");
        assertEquals(Map.of("other", "o"), extras.entrySet().stream()
                .filter(e -> e.getKey().toString().equals("other"))
                .collect(java.util.stream.Collectors.toMap(e -> e.getKey().toString(), e -> e.getValue().toString())),
                String.valueOf(extras));
    }
}
