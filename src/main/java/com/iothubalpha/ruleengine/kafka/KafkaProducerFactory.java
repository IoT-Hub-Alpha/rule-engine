package com.iothubalpha.ruleengine.kafka;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.iothubalpha.ruleengine.config.ConfigLoader;

import java.util.Properties;

/**
 * Factory for creating Kafka Producer instances.
 *
 * Uses singleton pattern - KafkaProducer is thread-safe and should be reused.
 */
public class KafkaProducerFactory {
    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerFactory.class);
    private static Producer<String, String> producer;

    /**
     * Get or create singleton producer instance.
     */
    public static synchronized Producer<String, String> getInstance(ConfigLoader config) {
        if (producer == null) {
            producer = createProducer(config);
        }
        return producer;
    }

    /**
     * Create a new Kafka Producer.
     */
    private static Producer<String, String> createProducer(ConfigLoader config) {
        Properties props = new Properties();

        // Broker config
        props.put("bootstrap.servers", config.getKafkaBootstrapServers());

        // Serialization
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());

        // Producer behavior
        props.put("acks", "all");
        props.put("retries", "3");
        props.put("linger.ms", "10");
        props.put("batch.size", "16384");
        props.put("compression.type", config.get("kafka.producer.compression.type", "none"));
        props.put("request.timeout.ms", "30000");

        // Security
        String securityProtocol = config.getKafkaSecurityProtocol();
        if (!"PLAINTEXT".equals(securityProtocol)) {
            props.put("security.protocol", securityProtocol);

            String saslMechanism = config.getKafkaSaslMechanism();
            if (!saslMechanism.isEmpty()) {
                props.put("sasl.mechanism", saslMechanism);
                props.put("sasl.username", config.getKafkaSaslUsername());
                props.put("sasl.password", config.getKafkaSaslPassword());
            }
        }

        logger.info("Creating Kafka producer with bootstrap servers: {}",
            config.getKafkaBootstrapServers());

        return new KafkaProducer<>(props);
    }

    /**
     * Close the producer (call on shutdown).
     */
    public static synchronized void close() {
        if (producer != null) {
            producer.flush();
            producer.close();
            producer = null;
            logger.info("Kafka producer closed");
        }
    }
}