// graxa-convert: config-driven Kafka Streams app, XML topics → Avro topics (README.md).
plugins {
    application
    java
}

java { toolchain { languageVersion.set(JavaLanguageVersion.of(21)) } }

val confluent = rootProject.extra["confluent"] as String
val jackson = rootProject.extra["jackson"] as String

dependencies {
    implementation(project(":graxa-common"))
    implementation("com.google.re2j:re2j:1.8")
    implementation("org.apache.kafka:kafka-streams:$confluent-ccs")
    implementation("io.confluent:kafka-streams-avro-serde:$confluent")
    implementation("com.fasterxml.jackson.dataformat:jackson-dataformat-xml:$jackson")
    implementation("com.fasterxml.jackson.dataformat:jackson-dataformat-yaml:$jackson")
    implementation("org.slf4j:slf4j-simple:2.0.16")
    // XSD component model (includes, groups, derivation, wildcards) for SuggestSchema --xsd only.
    // xml-apis duplicates JDK java.xml packages; the JDK's copies are used instead.
    implementation("xerces:xercesImpl:2.12.2") { exclude(group = "xml-apis") }
    implementation("com.networknt:json-schema-validator:1.5.6")

    testImplementation("org.apache.kafka:kafka-streams-test-utils:$confluent-ccs")
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.4")
    testImplementation("net.jqwik:jqwik:1.9.2")   // property-based tests (audit/ConversionPropertiesTest)
    testImplementation("org.junit.jupiter:junit-jupiter-params:5.11.4")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

application {
    mainClass.set("io.graxa.convert.App")
}

tasks.processResources { from("routes.schema.json") }

tasks.test {
    useJUnitPlatform { includeEngines("junit-jupiter", "jqwik"); excludeTags("broker") }
    // These reference tests read files outside src/test. Re-run when the examples or grammar change.
    inputs.files("WORKED-EXAMPLES.md", "routes.schema.json")
    inputs.dir("../examples")
    inputs.dir("../deploy")
}

// Needs docker-compose's broker (GRAXA_TEST_BOOTSTRAP_SERVERS, default localhost:9092). Runs in check
// only with -PbrokerTest=true (CI), as graxa-dlq's.
val brokerTest = tasks.register<Test>("brokerTest") {
    description = "Runs the Kafka Streams DLQ tests against the docker-compose broker."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("broker") }
    outputs.upToDateWhen { false }
    outputs.cacheIf { false }
    shouldRunAfter(tasks.test)
}
if (providers.gradleProperty("brokerTest").orNull == "true") tasks.check { dependsOn(brokerTest) }

// Fat jar for the container image
tasks.register<Jar>("fatJar") {
    archiveFileName.set("graxa-convert.jar")
    manifest { attributes["Main-Class"] = "io.graxa.convert.App" }
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
    from(sourceSets.main.get().output)
    dependsOn(configurations.runtimeClasspath)
    // Keep attribution files separate before duplicate paths are discarded.
    val attribution = Regex("(?i)(licen[cs]e|notice|copying|copyright).*")
    configurations.runtimeClasspath.get().filter { it.extension == "jar" }.forEach { jar ->
        from(zipTree(jar)) {
            eachFile {
                if (!name.endsWith(".class") && name.matches(attribution)) {
                    path = "META-INF/licenses/${jar.name}/$path"
                }
            }
        }
    }
    exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA")
    // Xerces registers itself as the JAXP DOM/SAX/validation provider. Keep the JDK's parsers for
    // the app: SuggestSchema uses Xerces' XSModel API directly, never through JAXP lookup.
    exclude("META-INF/services/javax.xml.parsers.*", "META-INF/services/javax.xml.validation.*",
            "META-INF/services/javax.xml.datatype.*", "META-INF/services/org.w3c.dom.*",
            "META-INF/services/org.xml.sax.*")
}
