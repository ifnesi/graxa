# graxa-convert image. Build from the repository root:
#   docker build -f graxa-convert/Dockerfile -t graxa-convert .
# Runs as any UID (Kubernetes restricted Pod Security, OpenShift restricted-v2). Writes only /tmp.
FROM gradle:9.9.4-jdk21-noble AS build
WORKDIR /src
COPY . .
RUN ./gradlew --no-daemon :graxa-common:test :graxa-convert:test :graxa-convert:fatJar

FROM eclipse-temurin:21-jre-noble
WORKDIR /app
COPY --from=build /src/graxa-convert/build/libs/graxa-convert.jar /app/graxa-convert.jar
USER 1001
# Kafka and Schema Registry client settings: GRAXA_KAFKA_* / GRAXA_SR_* or the *_CONFIG_FILE
# properties files (graxa-convert/README.md, "Authentication"). Readiness: /tmp/graxa-state.
ENTRYPOINT ["sh", "-c", "rm -f /tmp/graxa-state && exec java ${JAVA_OPTS:-} -jar /app/graxa-convert.jar"]
