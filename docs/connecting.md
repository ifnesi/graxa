# Connecting to Kafka and Schema Registry

graxa-convert, the Gx DLQ Manager (graxa-dlq) and `suggest-schema.sh --topic` read their
client settings the same way. The properties go to the Apache Kafka and Confluent clients as
given, except for the processing settings each app sets itself, so every mechanism those
clients support works without code: SASL/PLAIN,
SCRAM, OAUTHBEARER (OAuth 2 / OIDC), mTLS and Kerberos for Kafka; basic auth, bearer tokens
(OAuth) and mTLS for Schema Registry. Confluent Platform, Confluent Cloud and Apache Kafka
alike.

Only graxa-convert talks to Schema Registry. The Gx DLQ Manager never decodes a payload, so
it needs Kafka settings only.

## Where the settings come from

| Source | Kafka | Schema Registry (graxa-convert) |
|---|---|---|
| A Java properties file | `GRAXA_KAFKA_CONFIG_FILE=/etc/graxa/kafka.properties` | `GRAXA_SR_CONFIG_FILE=/etc/graxa/schema-registry.properties` |
| One variable per property (wins over the file) | `GRAXA_KAFKA_<PROPERTY>` | `GRAXA_SR_<PROPERTY>` |

A variable name becomes the property name in lower case, with `_` → `.`, `__` → `_` and
`___` → `-`:

| Variable | Property |
|---|---|
| `GRAXA_KAFKA_BOOTSTRAP_SERVERS` | `bootstrap.servers` |
| `GRAXA_KAFKA_SASL_MECHANISM` | `sasl.mechanism` |
| `GRAXA_SR_BEARER_AUTH_CLIENT_ID` | `bearer.auth.client.id` |

`bootstrap.servers` (and for graxa-convert `schema.registry.url`) is required. Other
variables are never read as properties, so Kubernetes service links such as `KAFKA_PORT`
cannot leak in. graxa-convert logs its client settings at startup with passwords, secrets
and URL credentials masked.

## Secrets

Keep passwords out of variables and ConfigMaps with Kafka
[config providers](https://kafka.apache.org/documentation/#config_providers) (`${file:…}`,
`${env:…}`, `${dir:…}`). They are resolved once at startup, for Kafka and Schema Registry
alike:

```properties
config.providers=file
config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="graxa-convert" password="${file:/etc/graxa/secrets.properties:kafka.password}";
```

The examples below show plain secrets for brevity; use a reference like this one in practice.

## Kafka

SASL/PLAIN over TLS (Confluent Cloud API keys use this too):

```properties
bootstrap.servers=broker.example.com:9092
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="graxa-convert" password="secret";
ssl.truststore.type=PEM
ssl.truststore.location=/etc/graxa/ca.crt
```

SCRAM:

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="graxa-convert" password="secret";
```

OAUTHBEARER, client credentials grant:

```properties
security.protocol=SASL_SSL
sasl.mechanism=OAUTHBEARER
sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler
sasl.oauthbearer.token.endpoint.url=https://idp.example.com/oauth2/token
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
  clientId="graxa-convert" clientSecret="secret" scope="kafka";
# Confluent Cloud identity pools add to the JAAS options:
#   extension_logicalCluster="lkc-xxxxx" extension_identityPoolId="pool-xxxx"
```

Kafka 4 clients only call token endpoints the JVM allows explicitly. Pass the URL in
`JAVA_OPTS` (the Helm chart: `javaOpts`):

```bash
JAVA_OPTS="-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=https://idp.example.com/oauth2/token"
```

Mutual TLS:

```properties
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/etc/graxa/ca.crt
ssl.keystore.type=PEM
ssl.keystore.location=/etc/graxa/client.pem   # certificate chain and private key
```

## Schema Registry

```properties
schema.registry.url=https://schema-registry.example.com:8081
schema.registry.ssl.truststore.type=PEM
schema.registry.ssl.truststore.location=/etc/graxa/ca.crt

# Basic auth
basic.auth.credentials.source=USER_INFO
basic.auth.user.info=graxa-convert:secret
```

Keep credentials out of `schema.registry.url` (`https://user:password@host` with
`basic.auth.credentials.source=URL`): graxa masks them in its own log line, but Confluent's
serializer logs its configuration, URL included, at INFO. Use `USER_INFO` as above.

```properties
# OAuth: the client fetches and refreshes its own token
bearer.auth.credentials.source=OAUTHBEARER
bearer.auth.issuer.endpoint.url=https://idp.example.com/oauth2/token
bearer.auth.client.id=graxa-convert
bearer.auth.client.secret=secret
bearer.auth.scope=schema_registry
# Confluent Cloud also needs:
#   bearer.auth.logical.cluster=lsrc-xxxxx
#   bearer.auth.identity.pool.id=pool-xxxx
```

Another `bearer.auth.credentials.source` value: `STATIC_TOKEN` sends `bearer.auth.token` as is.
The Schema Registry settings are loaded on their own, so they need their own OAuth settings, as
above, even when Kafka uses OAUTHBEARER. For mTLS set
`schema.registry.ssl.keystore.*` like the Kafka keystore.

## What each app needs next

| | Kafka permissions | App-specific settings |
|---|---|---|
| graxa-convert | [ACL list](../graxa-convert/README.md#kafka-permissions) | [Other settings](../graxa-convert/README.md#other-settings) |
| Gx DLQ Manager | [ACL list](../graxa-dlq/README.md#kafka-permissions) | [The app towards Kafka](../graxa-dlq/README.md#the-app-towards-kafka) |
| `graxa-dlq.sh` | Depends on the [command](../graxa-dlq/README.md#command-line) | `--command-config <file>` replaces the file and the variables; `--bootstrap-server` overrides the address ([Command line](../graxa-dlq/README.md#command-line)) |
| Helm chart | as above | [Connecting to Kafka and Schema Registry](../charts/graxa/README.md#connecting-to-kafka-and-schema-registry) (Secrets mounted in `/etc/graxa`) |
