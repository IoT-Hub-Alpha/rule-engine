# Rule Engine Microservice

A lightweight Java microservice for real-time rule evaluation in IoT Hub Alpha.

## Overview

The Rule Engine microservice consumes telemetry data from Kafka, evaluates configured rules in real-time, and produces events when rules are triggered. It replaces the Python-based rule processing from the monolith with a dedicated, scalable service.

## Architecture

```
Input: telemetry.clean (Kafka topic)
  ↓
[Rule Consumer] → [Rule Evaluator] → [Event Producer]
  ↓
Output: event.topic (Kafka topic)
```

### Key Components

- **RuleConsumer**: Kafka consumer that polls telemetry messages
- **RealTimeRuleEvaluator**: Orchestrates rule evaluation with caching and window management
- **RuleEvaluator**: Core logic for condition evaluation (leaf, AND, OR)
- **WindowState**: Maintains sliding window of telemetry points for windowed rules
- **RuleRepository**: Database access for fetching rules

## Building

### Prerequisites

- Java 17+
- Maven 3.9+
- PostgreSQL 15+ (for development)
- Apache Kafka 7.7+ (for development)

### Build JAR

```bash
cd rule-engine
mvn clean package
```

### Build Docker Image

```bash
docker build -t rule-engine:latest .
```

## Running

### Configuration

Configuration via environment variables (override `application.properties`):

```bash
# Kafka
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC_TELEMETRY_CLEAN=telemetry.clean
KAFKA_TOPIC_EVENT=event.topic
KAFKA_CONSUMER_GROUP_ID=rules-evaluator

# Database
DB_HOST=db
DB_PORT=5432
DB_NAME=iot_hub
DB_USERNAME=postgres
DB_PASSWORD=postgres
```

### Docker Compose

```bash
docker compose up rule_engine
```

## Rule Format

Rules are stored in database as JSON:

### Leaf Condition
```json
{
  "type": "leaf",
  "operator": "gt",
  "threshold": 25.0
}
```

Operators: `gt`, `gte`, `lt`, `lte`, `eq`, `ne`

### Windowed Condition
```json
{
  "type": "leaf",
  "operator": "gt",
  "threshold": 25.0,
  "window_seconds": 300,
  "occurrences": 3
}
```

### Compound Conditions
```json
{
  "type": "and",
  "conditions": [
    { "type": "leaf", "operator": "gt", "threshold": 25.0 },
    { "type": "leaf", "operator": "lt", "threshold": 40.0 }
  ]
}
```

Types: `and` (all true), `or` (any true)

## Evaluation Pipeline

1. Consume telemetry from `telemetry.clean` Kafka topic
2. Parse JSON: extract device_id, timestamp, value
3. Load enabled rules for device (with caching)
4. For each rule:
   - Add point to window state
   - Evaluate condition against window
5. Produce events for triggered rules to `event.topic`
6. Commit Kafka offset

## Performance

- **Throughput**: 1000+ msg/sec
- **Latency**: < 100ms per message (avg 5-20ms)
- **Memory**: In-memory window states with configurable cleanup

## Project Structure

```
rule-engine/
├── pom.xml
├── Dockerfile
├── src/main/java/com/iothubalpha/ruleengine/
│   ├── RuleEngineApplication.java       # Entry point
│   ├── config/ConfigLoader.java         # Configuration
│   ├── db/DatabasePool.java             # Connection pool
│   ├── db/RuleRepository.java           # Rule queries
│   ├── eval/RuleEvaluator.java         # Condition logic
│   ├── eval/RealTimeRuleEvaluator.java # Orchestrator
│   ├── kafka/KafkaConsumerFactory.java # Consumer
│   ├── kafka/KafkaProducerFactory.java # Producer
│   ├── model/TelemetryPoint.java       # Data model
│   ├── model/EvalResults.java          # Results
│   ├── model/Condition.java            # Rule conditions
│   ├── model/Rule.java                 # Rule model
│   ├── model/WindowState.java          # Window management
│   └── consumer/RuleConsumer.java      # Main loop
└── src/main/resources/
    ├── application.properties
    └── logback.xml
```

## Testing

```bash
mvn test
mvn verify  # Integration tests with Testcontainers
```

## Monitoring

Logs to:
- **Console**: stdout (real-time)
- **File**: `logs/rule-engine.log` (rotating)

Control via `application.properties`:
```properties
logging.level.com.iothubalpha.ruleengine=INFO
logging.level.org.apache.kafka=WARN
```

## Migration from Python

Both services run in parallel during transition:

1. **Validate**: Test Java service in staging
2. **Parallel**: Both Python and Java run (different consumer groups)
3. **Cutover**: Disable Python rules_consumer in docker-compose.yml
4. **Monitor**: Verify Java handles full load
5. **Remove**: Delete Python service after validation

## Future Work

- [ ] Prometheus metrics (Micrometer)
- [ ] Rule hotloading without restart
- [ ] State persistence (Redis)
- [ ] Distributed tracing (Jaeger)
- [ ] Custom operators
