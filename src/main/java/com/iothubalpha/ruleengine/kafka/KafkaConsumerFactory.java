package com.iothubalpha.ruleengine.kafka;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.iothubalpha.ruleengine.config.ConfigLoader;

import java.util.Properties;

/**
 * Factory for creating Kafka Consumer instances.
 */
public class KafkaConsumerFactory {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerFactory.class);

    public static Consumer<String, String> createConsumer(ConfigLoader config) {
        Properties props = new Properties();

        // Broker config
        props.put("bootstrap.servers", config.getKafkaBootstrapServers());
        props.put("group.id", config.getConsumerGroupId());

        // Deserialization
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());

        // Consumer behavior
        props.put("enable.auto.commit", "false");
        props.put("auto.offset.reset", "earliest");
        props.put("max.poll.records", config.getConsumerMaxPollRecords());
        props.put("session.timeout.ms", "30000");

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

        logger.info("Creating Kafka consumer with bootstrap servers: {}",
            config.getKafkaBootstrapServers());

        return new KafkaConsumer<>(props);
    }
}
