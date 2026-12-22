package io.graxa.convert;

import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

/** Security audit proofs (expected to FAIL until fixed). */
class SecAuditTest {
    @TempDir Path dir;
    static final Schema S = new Schema.Parser().parse("""
        {"type":"record","name":"R","fields":[{"name":"a","type":["null","string"],"default":null}]}""");

    private Routes.Route route(String regex) throws Exception {
        Path routes = Files.writeString(dir.resolve("routes.yaml"), """
                applicationId: app
                dlqTopic: dead
                routes:
                  - from: in
                    select: /type
                    cases:
                      - {matches: '%s', to: out}
                      - {default: true, to: other}
                """.formatted(regex));
        return Routes.load(routes.toString()).routes().getFirst();   // startup validation accepts it
    }

    /** F-1 (fixed; the original finding): an ordinary-looking regex + a long selector value from an untrusted message throws
     *  StackOverflowError. RouteProcessor only catches ConversionException, so the Error kills the
     *  stream thread -> shutdown -> restart -> same record again (poison pill crash loop). */
    @Test void longSelectorWithGroupedRepetitionCrashesInsteadOfDeadLettering() throws Exception {
        var r = route("[a-z]+(\\.[a-z]+)*\\.event");
        var processor = new RouteProcessor(r, List.of(
                new RouteProcessor.Target("out", new XmlToAvro(S, null, null)),
                new RouteProcessor.Target("other", new XmlToAvro(S, null, null))));
        String xml = "<msg><type>" + "a.".repeat(20_000) + "x</type></msg>";   // ~40 KB message
        try {
            var result = processor.process(xml, XmlToAvro::parse, null);
            assertNotNull(result.target());
        } catch (Throwable t) {
            fail("untrusted message crashed the processor instead of routing/dead-lettering: " + t.getClass().getName());
        }
    }

    /** F-1b: no time bound on regex evaluation; polynomial backtracking on a 100 KB selector. */
    @Test void regexEvaluationOnLargeSelectorIsNotBounded() throws Exception {
        var r = route(".*_.*_[0-9]+");
        var doc = XmlToAvro.parse("<msg><type>" + "_".repeat(100_000) + "!</type></msg>");
        var pool = Executors.newSingleThreadExecutor(x -> { var t = new Thread(x); t.setDaemon(true); return t; });
        Future<?> f = pool.submit(() -> r.routing().select(doc));
        try { f.get(5, TimeUnit.SECONDS); }
        catch (TimeoutException e) { fail("selector regex still running after 5 s on a 100 KB value (no bound)"); }
    }
}
