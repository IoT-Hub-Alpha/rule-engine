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

import java.io.UnsupportedEncodingException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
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

        if (payloadMap == null) {
            logger.error("Invalid telemetry message format - missing payload: {}", payload);
            throw new IllegalArgumentException("Missing required field: payload");
        }

        // Fallback: if device_id missing, derive from serial_number using UUID5
        if (deviceIdStr == null || deviceIdStr.isEmpty()) {
            String serialNumber = (String) data.get("serial_number");
            if (serialNumber == null || serialNumber.isEmpty()) {
                logger.error("Invalid telemetry message format - missing device_id and serial_number: {}", payload);
                throw new IllegalArgumentException("Missing device_id and serial_number");
            }
            try {
                deviceIdStr = uuid5DnsNamespace(serialNumber).toString();
                logger.debug("Derived device_id from serial_number: {} -> {}", serialNumber, deviceIdStr);
            } catch (Exception e) {
                logger.error("Failed to derive device_id from serial_number: {}", e.getMessage());
                throw new IllegalArgumentException("Failed to derive device_id from serial_number");
            }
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

        // Extract value with null check
        Object rawValue = payloadMap.get("value");
        if (rawValue == null) {
            logger.error("Invalid telemetry message format - missing value in payload: {}", payload);
            throw new IllegalArgumentException("Missing required field: payload.value");
        }

        UUID deviceId = UUID.fromString(deviceIdStr);
        Instant timestamp = Instant.parse(timestampStr);
        double value = ((Number) rawValue).doubleValue();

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
     * Generate UUID5 using DNS namespace (same as Python's uuid.uuid5(NAMESPACE_DNS, name)).
     * Java has no built-in UUID5, so we implement it using SHA-1 per RFC 4122 section 4.3.
     */
    private static UUID uuid5DnsNamespace(String name) throws NoSuchAlgorithmException {
        UUID NAMESPACE_DNS = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8");
        byte[] ns = toBytes(NAMESPACE_DNS);
        byte[] nb = name.getBytes(StandardCharsets.UTF_8);
        byte[] buf = new byte[ns.length + nb.length];
        System.arraycopy(ns, 0, buf, 0, ns.length);
        System.arraycopy(nb, 0, buf, ns.length, nb.length);

        byte[] hash = MessageDigest.getInstance("SHA-1").digest(buf);

        // Set version (5) and variant bits per RFC 4122
        hash[6] = (byte) ((hash[6] & 0x0f) | 0x50);
        hash[8] = (byte) ((hash[8] & 0x3f) | 0x80);

        ByteBuffer bb = ByteBuffer.wrap(hash);
        return new UUID(bb.getLong(), bb.getLong());
    }

    /**
     * Convert UUID to byte array (16 bytes: 8 for MSB, 8 for LSB).
     */
    private static byte[] toBytes(UUID uuid) {
        ByteBuffer bb = ByteBuffer.wrap(new byte[16]);
        bb.putLong(uuid.getMostSignificantBits());
        bb.putLong(uuid.getLeastSignificantBits());
        return bb.array();
    }

    /**
     * Gracefully shutdown the consumer.
     */
    public void shutdown() {
        logger.info("Shutting down consumer...");
        running = false;
    }
}