package com.iothubalpha.ruleengine.model;

import java.time.Instant;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.function.BiPredicate;

/**
 * Manages sliding window of telemetry points for real-time rule evaluation.
 *
 * Maintains a fixed-size window that automatically discards expired points.
 * Used by rules that need to evaluate conditions over accumulated telemetry.
 */
public class WindowState {
    private static final int DEFAULT_WINDOW_SECONDS = 60;
    private static final int DEFAULT_MAX_POINTS = 10_000;
    private static final int DEFAULT_CLEANUP_INTERVAL = 100;

    private final int windowSeconds;
    private final int maxPoints;
    private final int cleanupInterval;
    private final List<TelemetryPoint> values;
    private int pointsSinceCleanup;

    public WindowState(int windowSeconds) {
        this(windowSeconds, DEFAULT_MAX_POINTS, DEFAULT_CLEANUP_INTERVAL);
    }

    public WindowState(int windowSeconds, int maxPoints, int cleanupInterval) {
        this.windowSeconds = windowSeconds;
        this.maxPoints = maxPoints;
        this.cleanupInterval = cleanupInterval;
        this.values = new ArrayList<>();
        this.pointsSinceCleanup = 0;
    }

    /**
     * Add telemetry point to window with periodic cleanup.
     */
    public synchronized void addPoint(Instant ts, double value) {
        values.add(new TelemetryPoint(ts, value));
        pointsSinceCleanup++;

        // Periodic cleanup of expired points
        if (pointsSinceCleanup >= cleanupInterval) {
            cleanupExpired(ts);
        }

        // Cap at max_points
        if (values.size() > maxPoints) {
            values.subList(0, values.size() - maxPoints).clear();
        }
    }

    /**
     * Explicitly remove telemetry points older than window.
     */
    public synchronized void cleanupExpired(Instant now) {
        Instant cutoff = now.minus(Duration.ofSeconds(windowSeconds));
        values.removeIf(p -> p.ts().isBefore(cutoff) || p.ts().equals(cutoff));
        pointsSinceCleanup = 0;
    }

    /**
     * Get matching points by comparison operator and threshold.
     */
    public synchronized List<TelemetryPoint> getMatchingPoints(String operator, double threshold) {
        BiPredicate<Double, Double> comparator = getComparator(operator);
        if (comparator == null) {
            return new ArrayList<>();
        }

        return values.stream()
                .filter(p -> comparator.test(p.value(), threshold))
                .collect(Collectors.toList());
    }

    /**
     * Get all points in the window (thread-safe copy).
     */
    public synchronized List<TelemetryPoint> getValues() {
        return new ArrayList<>(values);
    }

    /**
     * Get number of points in window.
     */
    public synchronized int size() {
        return values.size();
    }

    /**
     * Get comparison function for operator string.
     */
    private static BiPredicate<Double, Double> getComparator(String operator) {
        return switch (operator) {
            case "gt" -> (val, threshold) -> val > threshold;
            case "gte" -> (val, threshold) -> val >= threshold;
            case "lt" -> (val, threshold) -> val < threshold;
            case "lte" -> (val, threshold) -> val <= threshold;
            case "eq" -> Double::equals;
            case "ne" -> (val, threshold) -> !val.equals(threshold);
            default -> null;
        };
    }

    public int getWindowSeconds() {
        return windowSeconds;
    }

    @Override
    public String toString() {
        return String.format("WindowState{windowSeconds=%d, points=%d}", windowSeconds, values.size());
    }
}
