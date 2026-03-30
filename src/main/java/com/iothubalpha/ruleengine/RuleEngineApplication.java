package com.iothubalpha.ruleengine;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.iothubalpha.ruleengine.config.ConfigLoader;
import com.iothubalpha.ruleengine.consumer.RuleConsumer;
import com.iothubalpha.ruleengine.db.DatabasePool;

/**
 * Main entry point for the Rule Engine microservice.
 *
 * Initializes configuration, database connection pool, and starts the
 * Kafka consumer loop for real-time rule evaluation.
 */
public class RuleEngineApplication {
    private static final Logger logger = LoggerFactory.getLogger(RuleEngineApplication.class);

    public static void main(String[] args) {
        try {
            logger.info("Starting Rule Engine microservice...");

            // Load configuration
            ConfigLoader config = new ConfigLoader();
            logger.info("Configuration loaded successfully");

            // Initialize database pool
            DatabasePool dbPool = new DatabasePool(config);
            logger.info("Database connection pool initialized");

            // Create and start consumer
            RuleConsumer consumer = new RuleConsumer(config, dbPool);

            // Graceful shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                logger.info("Shutdown signal received, gracefully stopping consumer...");
                consumer.shutdown();
                dbPool.close();
                logger.info("Rule Engine microservice stopped");
            }));

            // Start consumer loop
            logger.info("Starting consumer loop");
            consumer.start();

        } catch (Exception e) {
            logger.error("Fatal error starting Rule Engine", e);
            System.exit(1);
        }
    }
}