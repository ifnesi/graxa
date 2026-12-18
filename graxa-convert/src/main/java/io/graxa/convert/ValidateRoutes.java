package io.graxa.convert;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class ValidateRoutes {
    private static final String USAGE = "Usage: validate-routes.sh routes.yaml --schemas DIR";

    public static void main(String[] args) {
        System.exit(run(args, System.out, System.err));
    }

    static int run(String[] args, PrintStream out, PrintStream err) {
        if (args.length == 1 && args[0].equals("--help")) {
            out.println(USAGE);
            out.println("Checks YAML types and Kafka topic names as at startup, then checks local Avro schemas.");
            out.println("Example: scripts/validate-routes.sh ../examples/routes.yaml --schemas ../examples/schemas");
            return 0;
        }
        try {
            if (args.length != 3 || !"--schemas".equals(args[1])) throw new IllegalArgumentException(USAGE);
            var inputs = prepare(args[0], Path.of(args[2]), err);
            if (inputs.isEmpty()) return 1;
            out.println("OK: " + inputs.size() + " input route(s)");
            return 0;
        } catch (IOException | IllegalArgumentException e) {
            problem(err, args.length == 0 ? "validate" : args[0], e);
            return 1;
        }
    }

    record Input(Routes.Route route, RouteProcessor processor) {}

    static Map<String, Input> prepare(String file, Path directory, PrintStream err) throws IOException {
        var errors = new ArrayList<String>();
        Routes routes = Routes.load(file, errors, warning -> err.println("WARN " + line(warning)));
        var inputs = new LinkedHashMap<String, Input>();
        LocalSchemas schemas;
        try { schemas = new LocalSchemas(directory, errors::add); }
        catch (IOException e) {
            errors.add(e.getMessage());
            return report(errors, err);
        }
        if (routes.routes() == null) return report(errors, err);
        for (int routeIndex = 0; routeIndex < routes.routes().size(); routeIndex++) {
            var route = routes.routes().get(routeIndex);
            if (route == null) continue;
            var destinations = route.destinations();
            var targets = new ArrayList<RouteProcessor.Target>();
            for (int i = 0; i < destinations.size(); i++) {
                var d = destinations.get(i);
                if (d == null || d.to() == null || Routes.topicProblem(d.to()) != null) continue;
                String where = route.context(routeIndex) + (route.cases() == null ? "" : " cases[" + i + "]") + " -> " + d.to();
                try {
                    var schema = schemas.forTopic(d.to());
                    XmlToAvro.validateSchema(schema, d.rename() == null ? Map.of() : d.rename(), d.unknownFields(),
                            problem -> errors.add(where + ": " + problem));
                    if (errors.isEmpty()) targets.add(RouteProcessor.Target.prepare(d, schema));
                } catch (IOException | org.apache.avro.AvroRuntimeException | IllegalArgumentException e) {
                    errors.add(where + ": " + e.getMessage());
                }
            }
            if (errors.isEmpty()) inputs.put(route.from(), new Input(route, new RouteProcessor(route, targets)));
        }
        return errors.isEmpty() ? inputs : report(errors, err);
    }

    private static Map<String, Input> report(List<String> errors, PrintStream err) {
        for (String message : errors) err.println("ERROR " + line(message) + " - " + hint(message));
        return Map.of();
    }

    static void problem(PrintStream err, String source, Exception error) {
        String message = String.valueOf(error.getMessage());
        err.println("ERROR " + line(source + ": " + message) + " - " + hint(message));
    }

    private static String line(String text) {
        return text.replaceAll("\\R+", " ");
    }

    private static String hint(String error) {
        if (error.startsWith("routes.schema.json")) return "Check YAML types and keys against routes.schema.json. Quote numeric strings.";
        if (error.contains("invalid Kafka topic")) return "Use 1–249 ASCII letters, digits, dots, underscores or hyphens. Avoid . and ..";
        if (error.contains("applicationId is required")) return "Set a nonblank applicationId.";
        if (error.contains("dlqTopic is required")) return "Set a separate DLQ topic.";
        if (error.contains("routes is empty")) return "Add at least one input route.";
        if (error.contains("needs from")) return "Provide the input topic in from.";
        if (error.contains("needs to")) return "Provide the destination topic in to.";
        if (error.contains("JSON Pointer")) return "Use /path and escape ~ as ~0 and / as ~1.";
        if (error.contains("overlaps") || error.contains("DLQ used") || error.contains("duplicate from"))
            return "Use unique inputs and keep outputs and the DLQ separate.";
        if (error.contains("rename") || error.contains("#text")) return "Check Avro field names and scalar text mappings.";
        if (error.contains("capture field")) return "Choose a root map<string> field.";
        if (error.contains("unknown-fields")) return "Choose drop, strict or capture:<field>.";
        if (error.contains("exactly one")) return "Keep a single matcher on the case.";
        if (error.contains("matches") || error.contains("regex")) return "Check the matcher and RE2 regex syntax.";
        if (error.contains("schema") || error.contains("ConfigMap") || error.contains("unsupported"))
            return "Check --schemas and the destination Avro schema.";
        if (error.contains("case") || error.contains("equals")) return "Use one matcher per case and put default last.";
        return "Check the input path and configuration.";
    }
}
