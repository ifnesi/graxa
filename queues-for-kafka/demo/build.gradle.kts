// The Queues for Kafka demo's waiter and chef: a standalone build, not part of graxa's.
plugins {
    application
}

java { toolchain { languageVersion.set(JavaLanguageVersion.of(21)) } }

repositories {
    mavenCentral()
    maven("https://packages.confluent.io/maven/")
}

dependencies {
    // The Kafka 4.x client graxa uses (Confluent Platform 8.4).
    implementation("org.apache.kafka:kafka-clients:8.4.1-ccs")
    runtimeOnly("org.slf4j:slf4j-nop:2.0.16")   // the CLI shows its own output, not client logs
}

application {
    mainClass.set("io.graxa.qfk.Waiter")
}
