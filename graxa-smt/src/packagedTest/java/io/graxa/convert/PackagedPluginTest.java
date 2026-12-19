package io.graxa.convert;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The archived plugin as a worker loads it (plan section 6, packagedPluginTest; section 10, test 8): a
 * parent loader with only what a worker provides, a child loader with the archive's lib/ jars, discovery
 * through ServiceLoader. This class's own classpath has JUnit only; everything else goes by reflection.
 */
class PackagedPluginTest {
    private static final String VERSION = System.getProperty("graxa.version");
    private static final Path PLUGIN = Path.of(System.getProperty("graxa.plugin.dir"));
    private static final Path EXAMPLES = Path.of(System.getProperty("graxa.examples.dir"));

    private URLClassLoader worker, plugin;
    private ClassLoader previous;

    @BeforeEach void loaders() throws Exception {
        previous = Thread.currentThread().getContextClassLoader();
        worker = new URLClassLoader("worker", urls(Arrays.stream(System.getProperty("graxa.worker.classpath")
                .split(File.pathSeparator)).map(Path::of).toList()), ClassLoader.getPlatformClassLoader());
        try (Stream<Path> jars = Files.list(PLUGIN.resolve("lib"))) {
            plugin = new URLClassLoader("plugin", urls(jars.sorted().toList()), worker);
        }
        Thread.currentThread().setContextClassLoader(plugin);
    }

    @AfterEach void restore() throws Exception {
        Thread.currentThread().setContextClassLoader(previous);
        try {
            if (plugin != null) plugin.close();
        } finally {
            if (worker != null) worker.close();
        }
    }

    private static URL[] urls(List<Path> jars) throws Exception {
        var urls = new ArrayList<URL>();
        for (Path jar : jars) urls.add(jar.toUri().toURL());
        return urls.toArray(URL[]::new);
    }

    @Test void theWorkerLoaderHasNoPluginLibraries() {
        assertNotNull(load(worker, "org.apache.kafka.connect.transforms.Transformation"));
        for (String absent : List.of("io.graxa.convert.ConvertXml", "io.graxa.convert.XmlToAvro",
                "com.fasterxml.jackson.databind.ObjectMapper", "org.apache.avro.Schema",
                "org.apache.xerces.impl.xs.XMLSchemaLoader", "io.confluent.connect.avro.AvroData"))
            assertThrows(ClassNotFoundException.class, () -> worker.loadClass(absent), absent);
        assertThrows(ClassNotFoundException.class, () -> getClass().getClassLoader().loadClass("io.graxa.convert.ConvertXml"),
                "the test's own classpath must not have the SMT either");
    }

    @Test void discoveredFromTheArchivedJars() throws Exception {
        Map<String, Object> found = transformations();
        assertEquals(List.of("io.graxa.convert.ConvertXml$Key", "io.graxa.convert.ConvertXml$Value"),
                found.keySet().stream().sorted().toList());
        Object smt = found.get("io.graxa.convert.ConvertXml$Value");
        assertEquals(VERSION, smt.getClass().getMethod("version").invoke(smt));

        Class<?> convertXml = load(plugin, "io.graxa.convert.ConvertXml");
        Class<?> xmlToAvro = load(plugin, "io.graxa.convert.XmlToAvro");
        assertSame(plugin, convertXml.getClassLoader());
        assertSame(convertXml.getClassLoader(), xmlToAvro.getClassLoader(), "one defining loader: the split package works");
        assertEquals(jar("graxa-smt-" + VERSION + ".jar"), location(convertXml));
        assertEquals(jar("graxa-convert-" + VERSION + ".jar"), location(xmlToAvro));
        assertEquals(PLUGIN.resolve("lib").toUri(), location(load(plugin, "org.apache.xerces.impl.xs.XMLSchemaLoader")).resolve("."));
        assertSame(worker, load(plugin, "org.apache.kafka.connect.connector.ConnectRecord").getClassLoader());
    }

    @Test void typedConversionWithAnImportingXsd() throws Exception {
        Object smt = configured("io.graxa.convert.ConvertXml$Value", Map.of(
                "xsd.file", EXAMPLES.resolve("logistics/xsd/shipment-event.xsd").toString(),
                "xsd.root", "ShipmentEvent"));
        Object out = apply(smt, Files.readString(EXAMPLES.resolve("logistics/samples/01-vessel-departure-actual.xml")));
        Object value = out.getClass().getMethod("value").invoke(out);
        assertEquals("org.apache.kafka.connect.data.Struct", value.getClass().getName());
        assertSame(worker, value.getClass().getClassLoader(), "Connect data crosses to the worker as its own type");
        Object schema = out.getClass().getMethod("valueSchema").invoke(out);
        assertEquals("ShipmentEvent", schema.getClass().getMethod("name").invoke(schema));
    }

    @Test void schemalessConversion() throws Exception {
        Object smt = configured("io.graxa.convert.ConvertXml$Value",
                Map.of("record.path", "/Document/FIToFICstmrCdtTrf/CdtTrfTxInf"));
        Object out = apply(smt, Files.readString(EXAMPLES.resolve("payments/samples/01-sepa-eur.xml")));
        var value = (Map<?, ?>) out.getClass().getMethod("value").invoke(out);
        assertEquals(Map.of("Ccy", "EUR", "#text", "1250.00"), value.get("IntrBkSttlmAmt"));
        assertNull(out.getClass().getMethod("valueSchema").invoke(out));
    }

    private Map<String, Object> transformations() {
        var found = new java.util.TreeMap<String, Object>();
        for (Object t : ServiceLoader.load(load(worker, "org.apache.kafka.connect.transforms.Transformation"), plugin))
            if (t.getClass().getName().startsWith("io.graxa.")) found.put(t.getClass().getName(), t);
        return found;
    }

    private Object configured(String name, Map<String, String> props) throws Exception {
        Object smt = transformations().get(name);
        assertNotNull(smt, name);
        smt.getClass().getMethod("configure", Map.class).invoke(smt, props);
        return smt;
    }

    /** smt.apply(new SourceRecord(null, null, "t", null, OPTIONAL_BYTES_SCHEMA, xml bytes)). */
    private Object apply(Object smt, String xml) throws Exception {
        Class<?> schema = load(worker, "org.apache.kafka.connect.data.Schema");
        Class<?> record = load(worker, "org.apache.kafka.connect.source.SourceRecord");
        Object in = record.getConstructor(Map.class, Map.class, String.class, Integer.class, schema, Object.class)
                .newInstance(null, null, "t", null, schema.getField("OPTIONAL_BYTES_SCHEMA").get(null),
                        xml.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return smt.getClass().getMethod("apply", load(worker, "org.apache.kafka.connect.connector.ConnectRecord")).invoke(smt, in);
    }

    private static Class<?> load(ClassLoader loader, String name) {
        try {
            return Class.forName(name, false, loader);
        } catch (ClassNotFoundException e) {
            throw new AssertionError(name + " not found", e);
        }
    }

    private static java.net.URI location(Class<?> type) throws Exception {
        return type.getProtectionDomain().getCodeSource().getLocation().toURI();
    }

    private static java.net.URI jar(String name) {
        return PLUGIN.resolve("lib").resolve(name).toUri();
    }
}
