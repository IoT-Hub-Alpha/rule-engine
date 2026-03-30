# Build stage
FROM maven:3.9-eclipse-temurin-17 AS builder

WORKDIR /build

# Copy source (from project root context)
COPY services/rule-engine/pom.xml .
COPY services/rule-engine/src ./src

# Build JAR
RUN mvn clean package -DskipTests

# Runtime stage
FROM eclipse-temurin:17-jre-alpine

WORKDIR /app

# Copy JAR from builder (includes application.properties and logback.xml in classpath)
COPY --from=builder /build/target/rule-engine-1.0.0-SNAPSHOT.jar rule-engine.jar

# Create logs directory
RUN mkdir -p /app/logs

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD ps aux | grep java | grep -v grep || exit 1

# Run application
ENTRYPOINT ["java", "-jar", "rule-engine.jar"]
