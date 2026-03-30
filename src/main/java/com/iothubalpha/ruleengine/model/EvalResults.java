package com.iothubalpha.ruleengine.model;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Result of rule evaluation for a telemetry point.
 *
 * Contains whether the rule triggered and details about which telemetry values
 * matched the condition.
 */
public class EvalResults {
    @JsonProperty("trigger")
    public boolean trigger;

    @JsonProperty("values")
    public List<Double> values;

    @JsonProperty("start")
    public Instant start;

    @JsonProperty("end")
    public Instant end;

    public EvalResults() {
        this.trigger = false;
        this.values = new ArrayList<>();
        this.start = null;
        this.end = null;
    }

    public EvalResults(boolean trigger, List<Double> values, Instant start, Instant end) {
        this.trigger = trigger;
        this.values = values != null ? new ArrayList<>(values) : new ArrayList<>();
        this.start = start;
        this.end = end;
    }

    /**
     * Convert results to JSON-serializable map for Kafka messages.
     */
    public java.util.Map<String, Object> toMap() {
        java.util.Map<String, Object> map = new java.util.LinkedHashMap<>();
        map.put("trigger", trigger);
        map.put("values", values);
        map.put("start", start != null ? start.toString() : null);
        map.put("end", end != null ? end.toString() : null);
        return map;
    }

    @Override
    public String toString() {
        return "EvalResults{" +
                "trigger=" + trigger +
                ", values=" + values +
                ", start=" + start +
                ", end=" + end +
                '}';
    }
}