package com.iothubalpha.ruleengine.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.iothubalpha.ruleengine.config.ConfigLoader;
import com.iothubalpha.ruleengine.db.DatabasePool;
import com.iothubalpha.ruleengine.db.RuleRepository;
import com.iothubalpha.ruleengine.eval.RealTimeRuleEvaluator;
import com.iothubalpha.ruleengine.kafka.KafkaConsumerFactory;
import com.iothubalpha.ruleengine.kafka.KafkaProducerFactory;
import com.iothubalpha.ruleengine.model.EvalResults;
import com.iothubalpha.ruleengine.model.TelemetryPoint;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;

/**
 * Kafka consumer that evaluates rules in real-time.
 *
 * Pipeline:
 * 1. Consume telemetry from input topic
 * 2. Evaluate all rules for the device
 * 3. Produce triggered events to output topic
 * 4. Commit offset
 */
public class RuleConsumer {
    private static final Logger logger = LoggerFactory.getLogger(RuleConsumer.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    private final ConfigLoader config;
    private final DatabasePool dbPool;
    private final Consumer<String, String> consumer;
    private final Producer<String, String> producer;
    private final RealTimeRuleEvaluator evaluator;

    private volatile boolean running = false;
    private long messageCount = 0;
    private long errorCount = 0;

    public RuleConsumer(ConfigLoader config, DatabasePool dbPool) {
        this.config = config;
        this.dbPool = dbPool;
        this.consumer = KafkaConsumerFactory.createConsumer(config);
        this.producer = KafkaProducerFactory.getInstance(config);
        this.evaluator = new RealTimeRuleEvaluator(new RuleRepository(dbPool));
    }

    /**
     * Start the consumer loop (blocking).
     */
    public void start() {
        running = true;
        String inputTopic = config.getInputTopic();
        String outputTopic = config.getOutputTopic();

        logger.info("Subscribing to topic: {}", inputTopic);
        consumer.subscribe(Collections.singletonList(inputTopic));

        logger.info("Starting consumer loop (input: {}, output: {})", inputTopic, outputTopic);

        int pollCount = 0;
        long startTime = System.currentTimeMillis();

        try {
            while (running) {
                ConsumerRecords<String, String> records = consumer.poll(java.time.Duration.ofSeconds(1));
                pollCount++;

                if (pollCount % 10 == 0) {
                    logger.info("[{}] Polling Kafka...", pollCount);
                }

                if (records.isEmpty()) {
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        processMessage(record, outputTopic);
                        messageCount++;

                        if (messageCount % 100 == 0) {
                            logger.info("Processed {} messages ({} errors)",
                                messageCount, errorCount);
                        }

                    } catch (Exception e) {
                        logger.error("Error processing message: {}", e.getMessage(), e);
                        errorCount++;
                    }

                    // Commit offset after processing
                    consumer.commitSync();
                }
            }
        } finally {
            long duration = System.currentTimeMillis() - startTime;
            logger.info("Consumer stopped. Total messages: {}, errors: {}, uptime: {}ms",
                messageCount, errorCount, duration);
            consumer.close();
        }
    }

    /**
     * Process a single telemetry message.
     */
    private void processMessage(ConsumerRecord<String, String> record, String outputTopic)
            throws Exception {

        String payload = record.value();
        Map<String, Object> data = mapper.readValue(payload, Map.class);

        // Extract fields
        String deviceIdStr = (String) data.get("device_id");
        Map<String, Object> payloadMap = (Map<String, Object>) data.get("payload");

        if (deviceIdStr == null || payloadMap == null) {
            logger.error("Invalid telemetry message format: {}", payload);
            throw new IllegalArgumentException("Missing required fields: device_id or payload");
        }

        // Get timestamp from payload, fallback to received_at
        String timestampStr = (String) payloadMap.get("timestamp");
        if (timestampStr == null) {
            timestampStr = (String) data.get("received_at");
        }

        if (timestampStr == null) {
            logger.error("Invalid telemetry message format - no timestamp: {}", payload);
            throw new IllegalArgumentException("Missing timestamp");
        }

        UUID deviceId = UUID.fromString(deviceIdStr);
        Instant timestamp = Instant.parse(timestampStr);
        double value = ((Number) payloadMap.get("value")).doubleValue();

        TelemetryPoint point = new TelemetryPoint(timestamp, value);

        logger.debug("Processing telemetry: device={}, value={}", deviceId, value);

        // Evaluate rules
        Map<UUID, EvalResults> triggered = evaluator.evaluate(deviceId, point);

        // Produce events for triggered rules
        for (Map.Entry<UUID, EvalResults> entry : triggered.entrySet()) {
            UUID ruleId = entry.getKey();
            EvalResults result = entry.getValue();

            produceEvent(outputTopic, deviceId, ruleId, result);
        }
    }

    /**
     * Produce event message to Kafka.
     */
    private void produceEvent(
            String outputTopic,
            UUID deviceId,
            UUID ruleId,
            EvalResults result) {

        try {
            Map<String, Object> eventMsg = new java.util.LinkedHashMap<>();
            eventMsg.put("type", "internal");
            eventMsg.put("rule_id", ruleId.toString());
            eventMsg.put("device_id", deviceId.toString());
            eventMsg.put("timestamp", ZonedDateTime.now(ZoneId.of("UTC"))
                .format(DateTimeFormatter.ISO_INSTANT));
            eventMsg.put("message", "Rule triggered");
            eventMsg.put("severity", "warning");
            eventMsg.put("triggered", true);
            eventMsg.put("result", result.toMap());
            eventMsg.put("telemetry_snapshot", new java.util.LinkedHashMap<String, Object>() {{
                put("values", result.values);
                put("start", result.start != null ? result.start.toString() : null);
                put("end", result.end != null ? result.end.toString() : null);
            }});

            String eventJson = mapper.writeValueAsString(eventMsg);
            ProducerRecord<String, String> producerRecord = new ProducerRecord<>(
                outputTopic,
                deviceId.toString(),
                eventJson
            );

            producer.send(producerRecord, (metadata, exception) -> {
                if (exception != null) {
                    logger.error("Error producing event for rule {}: {}", ruleId, exception.getMessage());
                } else {
                    logger.info("Event produced: rule={}, device={}, partition={}",
                        ruleId, deviceId, metadata.partition());
                }
            });

            producer.flush();

        } catch (Exception e) {
            logger.error("Error creating event message for rule {}: {}",
                ruleId, e.getMessage(), e);
        }
    }

    /**
     * Gracefully shutdown the consumer.
     */
    public void shutdown() {
        logger.info("Shutting down consumer...");
        running = false;
    }
}