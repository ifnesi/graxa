package io.graxa.convert;

import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.internals.Topic;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RouteConfigurationAuditTest {
    private static final String SCHEMA = """
            {"type":"record","name":"Sample","fields":[{"name":"value","type":"string"}]}
            """;
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(strings = {
            "{from: 123, to: converted}",
            "{from: samples, to: converted, empty-as-null: null}"
    })
    void startupRejectsWrongYamlTypesLikeValidateRoutes(String route) throws Exception {
        var file = config(route, "converted");
        assertEquals(1, validate(file));
        assertThrows(Exception.class, () -> Routes.load(file.toString()),
                "Startup should reject the type that ValidateRoutes rejected");
    }

    @Test void validateRoutesRejectsAnInvalidKafkaDestinationName() throws Exception {
        var topic = "bad topic";
        var file = config("{from: samples, to: 'bad topic'}", topic);
        assertThrows(InvalidTopicException.class, () -> Topic.validate(topic));
        assertEquals(1, validate(file), "A valid Avro schema does not make the destination a valid Kafka topic");
    }

    @Test void strictModeIgnoresAttributesOutsideTheSelectedTextNode() throws Exception {
        var file = config("{from: samples, to: converted, recordPath: '/', rename: {value: '#text'}, unknown-fields: strict}",
                "converted");

        try (var errors = new PrintStream(new ByteArrayOutputStream(), true, UTF_8)) {
            var input = ValidateRoutes.prepare(file.toString(), directory, errors).get("samples");
            var result = input.processor().process("<sample flag='outer'>note</sample>", XmlToAvro::parse, null);

            assertNull(result.error(), () -> "Expected text-only record, got " + result.error().getMessage());
            assertEquals("note", result.avro().get("value").toString());
        }
    }

    private Path config(String route, String destination) throws Exception {
        Files.writeString(directory.resolve(destination + "-value.avsc"), SCHEMA);
        return Files.writeString(directory.resolve("routes.yaml"),
                "applicationId: audit\ndlqTopic: dead\nroutes:\n  - " + route + "\n");
    }

    private int validate(Path file) {
        try (var output = new PrintStream(new ByteArrayOutputStream(), true, UTF_8);
             var errors = new PrintStream(new ByteArrayOutputStream(), true, UTF_8)) {
            return ValidateRoutes.run(new String[]{file.toString(), "--schemas", directory.toString()}, output, errors);
        }
    }
}
