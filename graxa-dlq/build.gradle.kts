plugins {
    java
    id("org.springframework.boot") version "4.2.0"
    id("com.vaadin") version "25.4.0"
}

java { toolchain { languageVersion.set(JavaLanguageVersion.of(21)) } }

dependencies {
    implementation(project(":graxa-common"))
    implementation(platform(org.springframework.boot.gradle.plugin.SpringBootPlugin.BOM_COORDINATES))
    implementation(platform("com.vaadin:vaadin-bom:25.4.0"))
    implementation("com.vaadin:vaadin-spring-boot-starter")
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    implementation("org.apache.kafka:kafka-clients") {
        version { strictly("8.4.1-ccs") }
    }
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// Offline: everything except the test against a real broker (it finalizes the broker's share.version=2).
tasks.test { useJUnitPlatform { excludeTags("broker") } }

// Needs docker-compose's broker (GRAXA_TEST_BOOTSTRAP_SERVERS, default localhost:9092). Runs in check
// only with -PbrokerTest=true (CI), so a local check never changes a developer's broker.
val brokerTest = tasks.register<Test>("brokerTest") {
    description = "Runs the DLQ tests against the docker-compose broker and Schema Registry."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("broker") }
    // GraxaDlqBrokerTest runs the real converter next to the DLQ Manager.
    dependsOn(":graxa-convert:fatJar")
    systemProperty("graxa.convert.jar", rootProject.file("graxa-convert/build/libs/graxa-convert.jar").path)
    outputs.upToDateWhen { false }
    outputs.cacheIf { false }
    shouldRunAfter(tasks.test)
}
if (providers.gradleProperty("brokerTest").orNull == "true") tasks.check { dependsOn(brokerTest) }

// The About dialog's commit: -Pcommit (the Dockerfile's GIT_COMMIT, as the image has no .git), else
// git's, only from graxa's own .git (never a repository the sources happen to sit in).
val commit = providers.gradleProperty("commit").orNull?.takeIf { it.isNotBlank() }
    ?: if (!rootProject.file(".git").exists()) null else runCatching {
        providers.exec { commandLine("git", "rev-parse", "HEAD"); isIgnoreExitValue = true }
            .standardOutput.asText.get().trim()
    }.getOrNull()?.takeIf { it.matches(Regex("[0-9a-f]{7,40}")) }
springBoot {
    buildInfo {
        properties { if (commit != null) additional.put("commit", commit.take(7)) }
    }
}

// Both the Dockerfile and the local launcher use a stable filename.
tasks.bootJar { archiveFileName.set("graxa-dlq.jar") }
