package io.graxa.dlq;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class PackagingTest {
    @Test void buildMetadataUsesGradleProjectVersion() throws Exception {
        var project = new java.util.Properties();
        var metadata = new java.util.Properties();
        try (var properties = Files.newInputStream(Path.of("../gradle.properties"));
             var info = getClass().getResourceAsStream("/META-INF/build-info.properties")) {
            project.load(properties);
            metadata.load(info);
        }
        assertThat(metadata.getProperty("build.version")).isNotBlank().isEqualTo(project.getProperty("version"));
    }

    @Test void imageRunsAsNonRootWithBakedDefaultsAndOptionalOverrides() throws Exception {
        var dockerfile = Files.readString(Path.of("Dockerfile"));
        assertThat(dockerfile)
                .contains("-Pvaadin.productionMode=true")
                .contains("COPY --from=build /src/graxa-dlq/config/application.yaml /app/config/application.yaml")
                .contains("SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/config/")
                .containsPattern("(?m)^USER 1001$")
                .containsPattern("(?m)^EXPOSE 8080 8081$");
    }

    @Test void launcherBuildsProductionJarAndRunsLocally(@TempDir Path bin) throws Exception {
        // Gradle and Java are replaced before running the script.
        stub(bin, "gradle", "test \"$*\" = \"-p $ROOT -Pvaadin.productionMode=true :graxa-dlq:bootJar\" && touch \"$BIN/built\"");
        stub(bin, "java", """
                test -f "$BIN/built"
                test "$*" = '-Djava.net.preferIPv4Stack=true -jar build/libs/graxa-dlq.jar'
                test "$SPRING_PROFILES_ACTIVE" = local
                test "$GRAXA_KAFKA_BOOTSTRAP_SERVERS" = localhost:9092
                test "$SPRING_CONFIG_LOCATION" = "file:$ROOT/graxa-dlq/scripts/application-local.yaml"
                test "$(pwd)" = "$ROOT/graxa-dlq"
                touch "$BIN/ran"
                """);
        var process = new ProcessBuilder("bash", "scripts/run-app.sh").redirectErrorStream(true);
        var env = process.environment();
        env.put("PATH", bin + ":" + env.get("PATH"));
        env.put("BIN", bin.toString());
        env.put("GRADLE", bin.resolve("gradle").toString());
        env.put("ROOT", Path.of("..").toRealPath().toString());
        env.remove("GRAXA_KAFKA_BOOTSTRAP_SERVERS");
        env.remove("GRAXA_KAFKA_CONFIG_FILE");
        env.remove("JAVA_OPTS");
        var run = process.start();
        String output = new String(run.getInputStream().readAllBytes());
        assertThat(run.waitFor()).as(output).isZero();
        assertThat(bin.resolve("ran")).exists();
    }

    private void stub(Path bin, String command, String body) throws Exception {
        var file = Files.writeString(bin.resolve(command), "#!/bin/bash\nset -eu\n" + body);
        assertThat(file.toFile().setExecutable(true)).isTrue();
    }
}
