# graxa-dlq image. Build from the repository root (the build needs graxa-common):
#   docker build -f graxa-dlq/Dockerfile -t graxa-dlq .
# Runs as any non-root UID (OpenShift restricted-v2 included) and writes only to /tmp.
FROM gradle:9.9.4-jdk21-noble AS build
WORKDIR /src
COPY . .
# The Vaadin plugin builds the production frontend bundle (it downloads Node when needed).
# The commit shown in About: the build context has no .git (CI passes it).
ARG GIT_COMMIT=
RUN gradle --no-daemon :graxa-dlq:test :graxa-dlq:bootJar -Pvaadin.productionMode=true -Pcommit="$GIT_COMMIT"

FROM eclipse-temurin:21-jre-noble
WORKDIR /app
COPY --from=build /src/graxa-dlq/build/libs/graxa-dlq.jar /app/graxa-dlq.jar
# Defaults, found by Spring Boot as ./config/application.yaml. Override single values with
# environment variables, or mount a file in /config/ that wins over the defaults.
COPY --from=build /src/graxa-dlq/config/application.yaml /app/config/application.yaml
# The command line (graxa-dlq.sh --help), on PATH: docker exec <container> graxa-dlq.sh messages ...
COPY graxa-dlq/scripts/graxa-dlq.sh /app/bin/graxa-dlq.sh
ENV PATH=/app/bin:$PATH
ENV SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/config/
USER 1001
# 8080: the UI (behind the login proxy). 8081: health probes only.
EXPOSE 8080 8081
ENTRYPOINT ["sh", "-c", "exec java ${JAVA_OPTS:-} -jar /app/graxa-dlq.jar"]
