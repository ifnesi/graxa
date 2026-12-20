package io.graxa.convert.audit;

import io.graxa.convert.Routes;
import io.graxa.convert.XmlToAvro;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

class StaticAnalysisTest {
    @Test void routeConfigurationKeepsIndependentCollections() {
        var rename = new HashMap<>(Map.of("value", "original"));
        var values = new ArrayList<>(List.of("sample"));
        var destination = new Routes.Destination(null, "output", null, rename, null, null,
                null, null, values, null);
        var cases = new ArrayList<>(List.of(destination));
        var route = new Routes.Route("input", null, null, null, "@root", cases);
        var routes = new ArrayList<>(List.of(route));
        var config = new Routes("test", "dead", true, routes);
        var directRoute = new Routes.Route("another-input", "output", null, rename, null, null);

        rename.clear();
        values.clear();
        cases.clear();
        routes.clear();

        assertAll(
                () -> assertEquals(List.of(route), config.routes(), "configured routes"),
                () -> assertEquals(List.of(destination), route.cases(), "configured cases"),
                () -> assertEquals(List.of("sample"), destination.in(), "configured match values"),
                () -> assertEquals(Map.of("value", "original"), destination.rename(), "case rename"),
                () -> assertEquals(Map.of("value", "original"), directRoute.rename(), "direct route rename"));
    }

    @Test void routeAccessorsCannotChangeConfiguration() {
        var destination = new Routes.Destination(null, "output", null,
                new HashMap<>(Map.of("value", "original")), null, null, null, null,
                new ArrayList<>(List.of("sample")), null);
        var route = new Routes.Route("input", null, null, null, "@root",
                new ArrayList<>(List.of(destination)));
        var config = new Routes("test", "dead", true, new ArrayList<>(List.of(route)));
        var directRoute = new Routes.Route("another-input", "output", null,
                new HashMap<>(Map.of("value", "original")), null, null);

        clearIfWritable(config.routes());
        clearIfWritable(route.cases());
        clearIfWritable(destination.in());
        clearIfWritable(destination.rename().keySet());
        clearIfWritable(directRoute.rename().keySet());

        assertAll(
                () -> assertEquals(List.of(route), config.routes(), "configured routes"),
                () -> assertEquals(List.of(destination), route.cases(), "configured cases"),
                () -> assertEquals(List.of("sample"), destination.in(), "configured match values"),
                () -> assertEquals(Map.of("value", "original"), destination.rename(), "case rename"),
                () -> assertEquals(Map.of("value", "original"), directRoute.rename(), "direct route rename"));
    }

    private static void clearIfWritable(Collection<?> values) {
        try {
            values.clear();
        } catch (UnsupportedOperationException readOnly) {
            // Read-only accessors also preserve the configuration.
        }
    }

    @Test void converterKeepsItsValidatedSchema() {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[{"name":"value","type":"long"}]}
                """);
        var converter = new XmlToAvro(schema, "", Map.of());
        var input = "<Event><value>42</value></Event>";
        assertEquals(42L, converter.convert(input).get("value"));

        schema.getField("value").schema().addProp("logicalType", "timestamp-millis");

        assertEquals(42L, converter.convert(input).get("value"));
    }
}
