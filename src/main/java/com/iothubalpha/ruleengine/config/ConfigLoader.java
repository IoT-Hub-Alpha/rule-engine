package com.iothubalpha.ruleengine.config;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Loads configuration from application.properties and environment variables.
 *
 * Environment variables override property file values.
 */
public class ConfigLoader {
    private static final Logger logger = LoggerFactory.getLogger(ConfigLoader.class);
    private final Properties properties;

    public ConfigLoader() throws IOException {
        this.properties = new Properties();
        try (InputStream input = ConfigLoader.class.getClassLoader()
                .getResourceAsStream("application.properties")) {
            if (input != null) {
                properties.load(input);
                logger.info("Loaded application.properties");
            } else {
                logger.warn("application.properties not found, using defaults");
            }
        }
    }

    /**
     * Get configuration value with environment variable override.
     * Priority: Environment variable > property file > default
     */
    public String get(String key, String defaultValue) {
        String envVar = System.getenv(key.replace('.', '_').toUpperCase());
        if (envVar != null) {
            return envVar;
        }
        return properties.getProperty(key, defaultValue);
    }

    /**
     * Get configuration value from property file or environment.
     */
    public String get(String key) {
        String envVar = System.getenv(key.replace('.', '_').toUpperCase());
        if (envVar != null) {
            return envVar;
        }
        return properties.getProperty(key);
    }

    /**
     * Get integer configuration value.
     */
    public int getInt(String key, int defaultValue) {
        String value = get(key);
        try {
            return value != null ? Integer.parseInt(value) : defaultValue;
        } catch (NumberFormatException e) {
            logger.warn("Invalid integer value for {}: {}, using default: {}", key, value, defaultValue);
            return defaultValue;
        }
    }

    /**
     * Get long configuration value.
     */
    public long getLong(String key, long defaultValue) {
        String value = get(key);
        try {
            return value != null ? Long.parseLong(value) : defaultValue;
        } catch (NumberFormatException e) {
            logger.warn("Invalid long value for {}: {}, using default: {}", key, value, defaultValue);
            return defaultValue;
        }
    }

    /**
     * Get boolean configuration value.
     */
    public boolean getBoolean(String key, boolean defaultValue) {
        String value = get(key);
        return value != null ? Boolean.parseBoolean(value) : defaultValue;
    }

    // Kafka configuration getters
    public String getKafkaBootstrapServers() {
        return get("kafka.bootstrap.servers", "localhost:9092");
    }

    public String getKafkaSecurityProtocol() {
        return get("kafka.security.protocol", "PLAINTEXT");
    }

    public String getKafkaSaslMechanism() {
        return get("kafka.sasl.mechanism", "");
    }

    public String getKafkaSaslUsername() {
        return get("kafka.sasl.username", "");
    }

    public String getKafkaSaslPassword() {
        return get("kafka.sasl.password", "");
    }

    public String getInputTopic() {
        return get("kafka.topic.input", "telemetry.clean");
    }

    public String getOutputTopic() {
        return get("kafka.topic.output", "event.topic");
    }

    public String getConsumerGroupId() {
        return get("kafka.consumer.group.id", "rules-evaluator");
    }

    public int getConsumerMaxPollRecords() {
        return getInt("kafka.consumer.max.poll.records", 100);
    }

    // Database configuration getters
    public String getDbHost() {
        return get("db.host", "localhost");
    }

    public int getDbPort() {
        return getInt("db.port", 5432);
    }

    public String getDbName() {
        return get("db.name", "iot_hub");
    }

    public String getDbUsername() {
        return get("db.username", "postgres");
    }

    public String getDbPassword() {
        return get("db.password", "postgres");
    }

    public int getDbPoolSize() {
        return getInt("db.pool.size", 10);
    }

    public long getDbPoolMaxLifetime() {
        return getLong("db.pool.max.lifetime", 1800000);
    }

    public long getDbPoolIdleTimeout() {
        return getLong("db.pool.idle.timeout", 600000);
    }

    public long getGracefulShutdownTimeout() {
        return getLong("app.graceful.shutdown.timeout", 30000);
    }
}