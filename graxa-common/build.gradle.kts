// Client configuration shared by graxa-convert and graxa-dlq: Kafka and Schema Registry
// properties from environment variables and properties files, with Kafka config providers.
plugins { `java-library` }

java { toolchain { languageVersion.set(JavaLanguageVersion.of(21)) } }

val confluent = rootProject.extra["confluent"] as String

dependencies {
    api("org.apache.kafka:kafka-clients:$confluent-ccs")
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.4")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testRuntimeOnly("org.slf4j:slf4j-simple:2.0.16")
}

tasks.test { useJUnitPlatform() }
