// graxa-smt: Kafka Connect SMT converting XML with the graxa-convert core (README.md).
plugins { `java-library` }

java { toolchain { languageVersion.set(JavaLanguageVersion.of(21)) } }

val confluent = rootProject.extra["confluent"] as String

dependencies {
    // The core, reused as a library: the SMT lives in the same package (io.graxa.convert).
    implementation(project(":graxa-convert"))
    // Avro -> Connect. Its Avro and Jackson are the versions the SMT compiles against: graxa-smt
    // never pins a library version of its own over Confluent's.
    implementation("io.confluent:kafka-connect-avro-data:$confluent")
    // Provided by the Connect worker (with kafka-clients and slf4j-api): compiled against, never shipped.
    compileOnly("org.apache.kafka:connect-api:$confluent-ccs")

    testImplementation("org.apache.kafka:connect-api:$confluent-ccs")
    testImplementation("org.apache.kafka:connect-json:$confluent-ccs")
    testImplementation("org.apache.kafka:connect-transforms:$confluent-ccs")
    testImplementation("io.confluent:kafka-connect-avro-converter:$confluent")
    testImplementation("io.confluent:kafka-schema-registry-client:$confluent")
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.4")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// version() reads this generated resource: in a split package, Package.getImplementationVersion()
// may come from graxa-convert's jar instead of this one.
tasks.processResources {
    val version = project.version.toString()
    inputs.property("version", version)
    filesMatching("io/graxa/convert/graxa-smt.properties") { expand("version" to version) }
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    inputs.dir("../examples")
    systemProperty("graxa.version", project.version.toString())
}

// Offline: everything except the tests against docker-compose's Schema Registry.
tasks.test { useJUnitPlatform { excludeTags("registry") } }

// Needs docker-compose's broker and schema-registry (GRAXA_TEST_SCHEMA_REGISTRY_URL, default
// http://localhost:8081). Its result depends on external state, so it is never up to date or cached.
val registryTest by tasks.registering(Test::class) {
    description = "Runs the tests against the docker-compose Schema Registry."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("registry") }
    outputs.upToDateWhen { false }
    outputs.cacheIf { false }
    shouldRunAfter(tasks.test)
}
tasks.check { dependsOn(registryTest) }
