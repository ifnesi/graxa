package io.graxa.convert;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

/** The output key: the input key by default, or values taken from the XML. */
class KeyTest {
    private static final String SCOPE = "graxa-key-test";
    private static final String SCHEMA = """
            {"type":"record","name":"Shipment","fields":[{"name":"shipmentId","type":"string"}]}
            """;
    private TopologyTestDriver driver;
    private TestOutputTopic<String, byte[]> out, dead;
    @TempDir Path dir;

    private static Routes.Destination keyed(String match, String to, List<String> key, String separator) {
        return new Routes.Destination(match, to, "/Body", null, null, null, null, null, null, null, key, separator);
    }

    private void start(Routes routes) throws Exception {
        routes.validate();
        var registry = MockSchemaRegistry.getClientForScope(SCOPE);
        registry.register("out-value", new AvroSchema(SCHEMA));
        Properties props = new Properties();
        props.put("application.id", "app");
        props.put("bootstrap.servers", "unused:9092");
        driver = new TopologyTestDriver(App.topology(routes, registry, Map.of("schema.registry.url", "mock://" + SCOPE),
                XmlToAvro::parse), props);
        out = driver.createOutputTopic("out", new StringDeserializer(), new ByteArrayDeserializer());
        dead = driver.createOutputTopic("dead", new StringDeserializer(), new ByteArrayDeserializer());
    }

    private void send(String from, String key, String xml) {
        driver.createInputTopic(from, new StringSerializer(), new StringSerializer()).pipeInput(key, xml);
    }

    @AfterEach void close() {
        if (driver != null) driver.close();
        MockSchemaRegistry.dropScope(SCOPE);
    }

    private static final String XML = """
            <Envelope><Header carrier=" MAEU "><Kind>shipment</Kind></Header>
              <Body><shipmentId>SHP-42</shipmentId></Body></Envelope>""";

    @Test void directRouteKeysByOneXmlValueAndKeepsTheInputKeyByDefault() throws Exception {
        start(new Routes("app", "dead", true, List.of(
                new Routes.Route("keyed", "out", "/Body", null, null, null, null, null, List.of("/Body/shipmentId"), null),
                new Routes.Route("plain", "out", "/Body", null, null, null))));
        send("keyed", "input-key", XML);
        assertEquals("SHP-42", out.readRecord().key());
        send("plain", "input-key", XML);
        assertEquals("input-key", out.readRecord().key());
        assertTrue(dead.isEmpty());
    }

    @Test void caseKeysJoinSeveralValuesTrimmedWithTheSeparator() throws Exception {
        start(new Routes("app", "dead", true, List.of(new Routes.Route("events", null, null, null, "/Header/Kind", List.of(
                keyed("shipment", "out", List.of("/Header/carrier", "/Body/shipmentId"), "|"),
                keyed("other", "out", List.of("input"), null))))));
        send("events", "input-key", XML);
        assertEquals("MAEU|SHP-42", out.readRecord().key());
        send("events", "input-key", XML.replace("shipment<", "other<"));
        assertEquals("input-key", out.readRecord().key());
    }

    @Test void missingOrRepeatedKeyValuesGoToTheDlqWithTheInputKey() throws Exception {
        start(new Routes("app", "dead", true, List.of(
                new Routes.Route("keyed", "out", "/Body", null, null, null, null, null,
                        List.of("/Header/carrier", "/Body/shipmentId"), null))));
        for (var c : List.of(
                List.of("<Envelope><Header/><Body><shipmentId>S</shipmentId></Body></Envelope>", "KEY_MISSING"),
                List.of("<Envelope><Header carrier=' '/><Body><shipmentId>S</shipmentId></Body></Envelope>", "KEY_MISSING"),
                List.of("<Envelope><Header carrier='A'/><Header carrier='B'/><Body><shipmentId>S</shipmentId></Body></Envelope>",
                        "KEY_REPEATED"),
                List.of("<Envelope><Header><carrier><code>A</code></carrier></Header><Body><shipmentId>S</shipmentId></Body></Envelope>",
                        "SHAPE_INVALID"))) {
            send("keyed", "input-key", c.get(0));
            var record = dead.readRecord();
            assertEquals("input-key", record.key(), c.get(0));
            assertEquals(c.get(1), new String(record.headers().lastHeader(DeadLetter.PREFIX + "reason").value(), UTF_8));
            assertEquals("out", new String(record.headers().lastHeader(DeadLetter.PREFIX + "target.topic").value(), UTF_8));
            assertTrue(out.isEmpty());
        }
    }

    @Test void defaultSeparatorIsAColon() {
        var key = RouteProcessor.Key.of(List.of("/a", "/b"), null);
        assertEquals("1:2", key.extract(XmlToAvro.parse("<r a='1' b='2'/>")));
        assertNull(RouteProcessor.Key.of(null, null));
        assertNull(RouteProcessor.Key.of(List.of("input"), null));
    }

    @Test void dryRunShowsTheDerivedKey() throws Exception {
        Files.writeString(dir.resolve("out-value.avsc"), SCHEMA);
        Path routes = Files.writeString(dir.resolve("routes.yaml"), """
                applicationId: app
                dlqTopic: dead
                routes:
                  - from: in
                    to: out
                    recordPath: /Body
                    key: [/Header/carrier, /Body/shipmentId]
                    key-separator: "/"
                """);
        Path xml = Files.writeString(dir.resolve("sample.xml"), XML);
        var stdout = new java.io.ByteArrayOutputStream();
        var err = new java.io.PrintStream(new java.io.ByteArrayOutputStream());
        assertEquals(0, DryRun.run(new String[]{routes.toString(), "--schemas", dir.toString(), "--from", "in",
                xml.toString()}, new java.io.PrintStream(stdout, true, UTF_8), err));
        assertTrue(stdout.toString(UTF_8).contains("\"key\":\"MAEU/SHP-42\""), stdout::toString);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{from: a, to: b, key: [input, /x]}",
            "{from: a, to: b, key: 'not a pointer'}",
            "{from: a, to: b, key: [/x, '/~2']}",
            "{from: a, to: b, key-separator: '|'}",
            "{from: a, to: b, key: /x, key-separator: '|'}",
            "{from: a, to: b, key: [/x, /y], key-separator: ''}",
            "{from: a, select: /t, key: /x, cases: [{default: true, to: b}]}"
    })
    void invalidKeysAreRejected(String route) throws Exception {
        Path file = Files.writeString(dir.resolve("routes.yaml"), "applicationId: app\ndlqTopic: dead\nroutes: [" + route + "]");
        Files.writeString(dir.resolve("b-value.avsc"), SCHEMA);
        var errors = new ArrayList<String>();
        Routes.load(file.toString(), errors, w -> {});
        assertFalse(errors.isEmpty(), route);
    }

    @Test void validKeysPass() throws Exception {
        Path file = Files.writeString(dir.resolve("routes.yaml"), """
                applicationId: app
                dlqTopic: dead
                routes:
                  - {from: a, to: b, key: input}
                  - {from: c, to: b, key: /x}
                  - {from: d, to: b, key: [/x, /y/z], key-separator: "|"}
                  - {from: e, select: /t, cases: [{equals: x, to: b, key: /k}, {default: true, to: b}]}
                """);
        var errors = new ArrayList<String>();
        Routes.load(file.toString(), errors, w -> {});
        assertEquals(List.of(), errors);
    }
}
