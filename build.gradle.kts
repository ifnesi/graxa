// Versions shared by every module. Kafka 4.x clients from Confluent Platform 8.x.
extra["confluent"] = "8.4.1"
extra["jackson"] = "2.18.2"

subprojects {
    group = "io.graxa"
    repositories {
        mavenCentral()
        maven("https://packages.confluent.io/maven/")
    }
}
