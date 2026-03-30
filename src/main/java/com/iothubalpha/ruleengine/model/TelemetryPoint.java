package com.iothubalpha.ruleengine.model;

import java.time.Instant;

/**
 * Immutable telemetry reading with timestamp and value.
 *
 * Represents a single measurement point from a device at a specific time.
 */
public record TelemetryPoint(Instant ts, double value) {

    public TelemetryPoint {
        if (ts == null) {
            throw new IllegalArgumentException("Timestamp cannot be null");
        }
    }
}