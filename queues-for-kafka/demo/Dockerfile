# The waiter and chef CLI. Built by queues-for-kafka/docker-compose.yml; use it with
#   docker compose exec qfk-demo waiter
#   docker compose exec qfk-demo chef Chef-1
FROM gradle:9.9.4-jdk21-noble AS build
WORKDIR /src
COPY . .
RUN gradle --no-daemon installDist

FROM eclipse-temurin:21-jre-noble
COPY --from=build /src/build/install/qfk-demo/lib /app/lib
RUN printf '#!/bin/sh\nexec java -cp "/app/lib/*" io.graxa.qfk.Waiter "$@"\n' > /usr/local/bin/waiter \
 && printf '#!/bin/sh\nexec java -cp "/app/lib/*" io.graxa.qfk.Chef "$@"\n' > /usr/local/bin/chef \
 && chmod 755 /usr/local/bin/waiter /usr/local/bin/chef
USER 1001
# Idles: the demo runs the commands above with docker compose exec.
CMD ["sleep", "infinity"]
