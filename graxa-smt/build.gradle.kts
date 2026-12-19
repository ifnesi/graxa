import java.util.jar.Manifest
import org.gradle.kotlin.dsl.support.serviceOf
import java.util.zip.ZipFile
import java.util.zip.ZipInputStream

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
val registryTest = tasks.register<Test>("registryTest") {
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

tasks.jar { manifest { attributes["Implementation-Version"] = project.version } }

// ---- Plugin archive (plan section 6): the Confluent Hub layout, lib/ from the runtime closure ----

val pluginName = "graxa-graxa-smt-${project.version}"

// Provided by the worker, or used only by graxa-convert's app: never in lib/ (group:module).
val notInPlugin = setOf(
    "org.apache.kafka:kafka-clients", "org.apache.kafka:connect-api",
    "org.slf4j:slf4j-api", "org.slf4j:slf4j-simple",
    "org.apache.kafka:kafka-streams", "io.confluent:kafka-streams-avro-serde", "org.rocksdb:rocksdbjni",
    "com.github.luben:zstd-jni", "at.yawk.lz4:lz4-java", "org.lz4:lz4-java", "org.xerial.snappy:snappy-java",
    "xml-apis:xml-apis",
    "xerces:xercesImpl",   // replaced by the re-packed jar below
)

val pluginLibs = configurations.runtimeClasspath.get().incoming.artifactView {
    componentFilter { id -> id !is ModuleComponentIdentifier || "${id.group}:${id.module}" !in notInPlugin }
}.files

// Xerces registers itself as a JAXP provider; the re-packed jar drops only those service entries, so the
// worker's other plugins keep the JDK's parsers (as graxa-convert's fat jar does).
val xercesJar = configurations.runtimeClasspath.get().incoming.artifactView {
    componentFilter { id -> id is ModuleComponentIdentifier && id.group == "xerces" && id.module == "xercesImpl" }
}.files

// Every JAXP provider registration Xerces 2.12.2 ships, StAX included.
val jaxpServices = listOf("javax.xml.parsers", "javax.xml.validation", "javax.xml.datatype", "javax.xml.stream",
        "org.w3c.dom", "org.xml.sax").map { "META-INF/services/$it.*" }

val xercesRepacked = tasks.register<Jar>("xercesRepacked") {
    destinationDirectory.set(layout.buildDirectory.dir("xerces"))
    archiveFileName.set(provider { xercesJar.singleFile.name })
    from(provider { zipTree(xercesJar.singleFile) })
    exclude(jaxpServices)
    inputs.property("excluded", jaxpServices)   // copy patterns alone don't make the task out of date
    exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA")
    // Keep the original manifest rather than Gradle's empty one.
    manifest { from(provider { zipTree(xercesJar.singleFile).matching { include("META-INF/MANIFEST.MF") }.singleFile }) }
    exclude("META-INF/MANIFEST.MF")
}

val pluginZip = tasks.register<Zip>("pluginZip") {
    description = "Builds the Kafka Connect plugin archive (Confluent Hub layout)."
    group = "distribution"
    archiveFileName.set("$pluginName.zip")
    destinationDirectory.set(layout.buildDirectory.dir("plugin"))
    into(pluginName) {
        from("src/plugin/manifest.json") {
            val version = project.version.toString()
            inputs.property("version", version)
            expand("version" to version)
        }
        into("lib") {
            from(tasks.jar)
            from(pluginLibs)
            from(xercesRepacked)
        }
        into("doc") { from(rootProject.file("LICENSE"), "README.md") }
    }
}

// Every lib/ jar, by artifact name (file name without its version). A change to the closure fails
// verifyPlugin until this list, and the plan's inventory, are updated on purpose.
val expectedLibs = sortedSetOf(
    "graxa-smt", "graxa-convert", "graxa-common",
    "kafka-connect-avro-data", "kafka-schema-converter", "kafka-avro-serializer", "kafka-avro-types",
    "kafka-schema-serializer", "kafka-schema-registry-client", "kafka-schema-types", "common-utils",
    "avro",
    "jackson-annotations", "jackson-core", "jackson-databind", "jackson-dataformat-xml",
    "jackson-dataformat-yaml", "jackson-dataformat-csv", "jackson-datatype-jdk8",
    "woodstox-core", "stax2-api", "xercesImpl", "snakeyaml",
    "re2j", "json-schema-validator", "itu",
    "guava", "failureaccess", "listenablefuture", "jsr305", "checker-qual", "error_prone_annotations",
    "j2objc-annotations",
    "httpclient5", "httpcore5", "httpcore5-h2",
    "commons-compress", "commons-codec", "commons-io", "commons-lang3", "logredactor", "logredactor-metrics",
    "minimal-json", "swagger-annotations-jakarta",
)

val verifyPlugin = tasks.register("verifyPlugin") {
    description = "Checks the plugin archive: layout, manifest, versions, lib/ inventory, Xerces, service file."
    group = "verification"
    val zip = pluginZip.flatMap { it.archiveFile }
    inputs.file(zip)
    val version = project.version.toString()
    val root = pluginName
    val expected = expectedLibs.toSortedSet()
    val absent = notInPlugin.map { it.substringAfter(':') }.filter { it != "xercesImpl" } +
            listOf("connect-json", "connect-transforms", "kafka-connect-avro-converter", "junit-jupiter",
                   "junit-jupiter-api", "junit-jupiter-engine", "junit-platform-launcher", "junit-platform-engine",
                   "junit-platform-commons", "opentest4j", "apiguardian-api")
    doLast {
        val file = zip.get().asFile
        val errors = mutableListOf<String>()
        fun check(ok: Boolean, message: () -> String) { if (!ok) errors += message() }
        check(file.name == "$root.zip") { "archive name ${file.name}, expected $root.zip" }

        ZipFile(file).use { archive ->
            val names = archive.entries().asSequence().map { it.name }.toList()
            names.filterNot { it.startsWith("$root/") }.forEach { errors += "outside $root/: $it" }
            fun bytes(name: String) = archive.getEntry(name)?.let { archive.getInputStream(it).readBytes() }

            // manifest.json
            val manifest = bytes("$root/manifest.json")
                ?.let { groovy.json.JsonSlurper().parse(it) as Map<*, *> }
            if (manifest == null) errors += "missing manifest.json" else {
                for (field in listOf("name", "version", "title", "description", "documentation_url"))
                    check(manifest[field] is String && (manifest[field] as String).isNotBlank()) { "manifest $field: not a non-empty string" }
                check(manifest["name"] == "graxa-smt") { "manifest name ${manifest["name"]}" }
                check(manifest["version"] == version) { "manifest version ${manifest["version"]}, expected $version" }
                val owner = manifest["owner"] as? Map<*, *>
                check(owner != null && owner["username"] == "graxa" && owner["type"] == "user"
                        && (owner["name"] as? String)?.isNotBlank() == true) { "manifest owner: needs username graxa (the archive's prefix), type user, a name" }
                check(root.startsWith("${owner?.get("username")}-${manifest["name"]}-")) { "archive root $root doesn't match owner username and name" }
                check(manifest["component_types"] == listOf("transform")) { "manifest component_types ${manifest["component_types"]}" }
                val licenses = manifest["license"] as? List<*>
                check(!licenses.isNullOrEmpty() && licenses.all { it is Map<*, *> && it["name"] is String && it["url"] is String }) { "manifest license: needs a list of {name, url}" }
                val requirements = manifest["requirements"] as? List<*>
                check(!requirements.isNullOrEmpty() && requirements.all { it is String }) { "manifest requirements: needs a list of strings" }
                val tags = manifest["tags"] as? List<*>
                check(!tags.isNullOrEmpty() && tags.all { it is String }) { "manifest tags: needs a list of strings" }
            }
            check("$root/doc/LICENSE" in names) { "missing doc/LICENSE" }
            check("$root/doc/README.md" in names) { "missing doc/README.md" }

            // lib/: exact inventory, graxa versions, nothing that must be absent.
            val libEntries = names.filter { it.startsWith("$root/lib/") && !it.endsWith("/") }
            libEntries.filter { it.substringAfter("$root/lib/").contains('/') || !it.endsWith(".jar") }
                .forEach { errors += "not a jar directly under lib/: $it" }
            val libs = libEntries.map { it.substringAfter("$root/lib/") }.filter { '/' !in it && it.endsWith(".jar") }
            fun artifact(jar: String) = Regex("^(.*?)-\\d.*\\.jar$").find(jar)?.groupValues?.get(1) ?: jar.removeSuffix(".jar")
            val artifacts = libs.groupBy(::artifact)
            println("lib/ (${libs.size}):\n" + libs.sorted().joinToString("\n") { "  $it" })
            artifacts.filter { it.value.size > 1 }.forEach { errors += "several jars of ${it.key}: ${it.value}" }
            (artifacts.keys intersect absent.toSet()).forEach { errors += "must be absent: $it" }
            check("graxa-convert.jar" !in libs) { "graxa-convert's fat jar" }
            (expected - artifacts.keys).forEach { errors += "missing from lib/: $it" }
            (artifacts.keys - expected - absent.toSet()).forEach { errors += "unexpected in lib/: $it" }
            for (graxa in listOf("graxa-smt", "graxa-convert", "graxa-common"))
                check("$graxa-$version.jar" in libs) { "missing $graxa-$version.jar" }

            // The SMT jar: Implementation-Version and both providers in the service file.
            val smtJar = bytes("$root/lib/graxa-smt-$version.jar")
            if (smtJar == null) errors += "cannot read lib/graxa-smt-$version.jar"
            smtJar?.let { smt ->
                val jar = ZipInputStream(smt.inputStream())
                val entries = generateSequence { jar.nextEntry }.associate { it.name to jar.readBytes() }
                val mf = entries["META-INF/MANIFEST.MF"]?.let { Manifest(it.inputStream()) }
                check(mf?.mainAttributes?.getValue("Implementation-Version") == version) { "graxa-smt jar Implementation-Version, expected $version" }
                val providers = entries["META-INF/services/org.apache.kafka.connect.transforms.Transformation"]
                    ?.toString(Charsets.UTF_8)?.lines()?.map { it.trim() }?.filter { it.isNotEmpty() && !it.startsWith("#") }
                check(providers == listOf("io.graxa.convert.ConvertXml\$Value", "io.graxa.convert.ConvertXml\$Key")) { "Transformation service file: $providers" }
            }

            // Xerces: re-packed, classes and attribution kept, no JAXP provider entries.
            artifacts["xercesImpl"]?.singleOrNull()?.let { name ->
                val jar = ZipInputStream(bytes("$root/lib/$name")!!.inputStream())
                val entries = generateSequence { jar.nextEntry }.map { it.name }.toList()
                entries.filter { it.startsWith("META-INF/services/") && !it.endsWith("/") }.forEach { errors += "Xerces service entry: $it" }
                check("org/apache/xerces/impl/xs/XMLSchemaLoader.class" in entries) { "Xerces classes missing" }
                check(entries.any { it.matches(Regex("(?i)META-INF/LICENSE.*")) }) { "Xerces LICENSE missing" }
                check(entries.any { it.matches(Regex("(?i)META-INF/NOTICE.*")) }) { "Xerces NOTICE missing" }
            }
        }
        if (errors.isNotEmpty()) throw GradleException("verifyPlugin:\n" + errors.joinToString("\n") { "  - $it" })
    }
}
tasks.check { dependsOn(verifyPlugin) }

// ---- packagedPluginTest (plan section 6): the archive loaded as a worker would ----

val packagedTest = sourceSets.create("packagedTest")   // JUnit only: no graxa, Connect or Jackson
val workerApi = configurations.create("workerApi") {
    description = "What a Connect worker provides to plugins: connect-api, kafka-clients, slf4j-api."
    isCanBeConsumed = false
}
dependencies {
    "packagedTestImplementation"("org.junit.jupiter:junit-jupiter:5.11.4")
    "packagedTestRuntimeOnly"("org.junit.platform:junit-platform-launcher")
    workerApi("org.apache.kafka:connect-api:$confluent-ccs")
}

val packagedPluginTest = tasks.register<Test>("packagedPluginTest") {
    description = "Loads the plugin archive through a worker-like class loader and runs both modes."
    group = "verification"
    testClassesDirs = packagedTest.output.classesDirs
    classpath = packagedTest.runtimeClasspath
    val zip = pluginZip.flatMap { it.archiveFile }
    inputs.file(zip)
    inputs.files(workerApi)
    val extracted = layout.buildDirectory.dir("packaged-plugin")
    val fs = project.serviceOf<FileSystemOperations>()
    val archives = project.serviceOf<ArchiveOperations>()
    doFirst {
        fs.sync { from(archives.zipTree(zip)); into(extracted) }
    }
    systemProperty("graxa.plugin.dir", extracted.get().dir(pluginName).asFile.absolutePath)
    systemProperty("graxa.examples.dir", rootProject.file("examples").absolutePath)
    jvmArgumentProviders.add(CommandLineArgumentProvider {
        listOf("-Dgraxa.worker.classpath=" + workerApi.files.joinToString(File.pathSeparator))
    })
    shouldRunAfter(tasks.test)
}
tasks.check { dependsOn(packagedPluginTest) }
