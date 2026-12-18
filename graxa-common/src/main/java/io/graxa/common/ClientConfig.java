package io.graxa.common;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Kafka and Schema Registry client properties, passed through unchanged so every mechanism
 * the clients support works without code here: SASL/PLAIN, SCRAM, OAUTHBEARER, mTLS, GSSAPI,
 * and Schema Registry basic auth, bearer tokens (OAuth) or mTLS.
 *
 * <p>Sources, later ones winning:
 * <ol>
 *   <li>a Java properties file named by {@code GRAXA_KAFKA_CONFIG_FILE} / {@code GRAXA_SR_CONFIG_FILE};</li>
 *   <li>environment variables {@code GRAXA_KAFKA_<NAME>} / {@code GRAXA_SR_<NAME>}, where NAME
 *       becomes the property name: {@code _} → {@code .}, {@code __} → {@code _},
 *       {@code ___} → {@code -}, lower case. {@code GRAXA_KAFKA_SASL_MECHANISM} →
 *       {@code sasl.mechanism}; {@code GRAXA_SR_BEARER_AUTH_CLIENT_ID} → {@code bearer.auth.client.id}.</li>
 * </ol>
 *
 * <p>Values may reference secrets with Kafka config providers, for example
 * {@code config.providers=file} and {@code ${file:/secrets/kafka.properties:password}}.
 * Graxa resolves the references once, for Kafka and Schema Registry alike, so a secret
 * never has to appear in an environment variable or a ConfigMap.
 */
public final class ClientConfig {
    public static final String KAFKA_PREFIX = "GRAXA_KAFKA_";
    public static final String SR_PREFIX = "GRAXA_SR_";
    public static final String KAFKA_FILE = "GRAXA_KAFKA_CONFIG_FILE";
    public static final String SR_FILE = "GRAXA_SR_CONFIG_FILE";

    private static final Pattern SECRET = Pattern.compile(
            "(?i).*(password|secret|jaas|token|user\\.info|credentials|key$|assertion).*");

    private ClientConfig() {}

    /** Kafka client properties from the process environment. */
    public static Map<String, Object> kafka() { return kafka(System.getenv()); }

    /** Schema Registry client properties from the process environment. */
    public static Map<String, Object> schemaRegistry() { return schemaRegistry(System.getenv()); }

    public static Map<String, Object> kafka(Map<String, String> env) {
        return load(env, KAFKA_FILE, KAFKA_PREFIX);
    }

    public static Map<String, Object> schemaRegistry(Map<String, String> env) {
        return load(env, SR_FILE, SR_PREFIX);
    }

    static Map<String, Object> load(Map<String, String> env, String fileVariable, String prefix) {
        var raw = new TreeMap<String, Object>();
        String file = env.get(fileVariable);
        if (file != null && !file.isBlank()) raw.putAll(readFile(Path.of(file), fileVariable));
        env.forEach((name, value) -> {
            if (name.startsWith(prefix) && !name.equals(fileVariable) && name.length() > prefix.length())
                raw.put(propertyName(name.substring(prefix.length())), value);
        });
        return resolve(raw);
    }

    /** {@code SASL_JAAS_CONFIG} → {@code sasl.jaas.config}; {@code __} keeps an underscore, {@code ___} a dash. */
    public static String propertyName(String suffix) {
        return suffix.replace("___", "\u0001").replace("__", "\u0002").replace('_', '.')
                .replace('\u0001', '-').replace('\u0002', '_').toLowerCase(Locale.ROOT);
    }

    /** Resolve {@code ${provider:path:key}} references with the configured {@code config.providers}. */
    static Map<String, Object> resolve(Map<String, Object> raw) {
        if (!raw.containsKey("config.providers")) return new TreeMap<>(raw);
        var resolved = new TreeMap<String, Object>(new AbstractConfig(new ConfigDef(), raw, false).originals());
        // The providers have done their job; the clients must not try to resolve again.
        resolved.keySet().removeIf(k -> k.equals("config.providers") || k.startsWith("config.providers."));
        return resolved;
    }

    private static Map<String, Object> readFile(Path path, String variable) {
        var properties = new Properties();
        try (Reader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            properties.load(reader);
        } catch (IOException e) {
            throw new IllegalStateException(variable + ": cannot read " + path + ": " + e.getMessage(), e);
        }
        var map = new TreeMap<String, Object>();
        properties.forEach((k, v) -> map.put(k.toString().strip(), v.toString().strip()));
        return map;
    }

    /** Fail fast with the environment variable a user would set. */
    public static String require(Map<String, Object> config, String property, String prefix) {
        Object value = config.get(property);
        if (value == null || value.toString().isBlank())
            throw new IllegalStateException(property + " is required: set " + prefix
                    + property.replace('.', '_').replace('-', '_').toUpperCase(Locale.ROOT)
                    + " or put it in the properties file");
        return value.toString();
    }

    /** user:password in a URL (basic.auth.credentials.source=URL), in any value, including URL lists.
     *  Up to the last @ before the host: a password may contain @. */
    private static final java.util.regex.Pattern USER_INFO = java.util.regex.Pattern.compile("(\\b[a-zA-Z][a-zA-Z0-9+.-]*://)[^/\\s,]*@");

    /** The properties with secret values masked, safe to log. */
    public static Map<String, Object> redacted(Map<String, ?> config) {
        var safe = new TreeMap<String, Object>();
        config.forEach((k, v) -> safe.put(k, SECRET.matcher(k).matches() ? "[hidden]"
                : v instanceof String text ? USER_INFO.matcher(text).replaceAll("$1[hidden]@") : v));
        return safe;
    }
}
