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

tasks.test { useJUnitPlatform() }

springBoot { buildInfo() }

// Both the Dockerfile and the local launcher use a stable filename.
tasks.bootJar { archiveFileName.set("graxa-dlq.jar") }
