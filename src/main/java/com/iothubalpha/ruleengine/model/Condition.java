package com.iothubalpha.ruleengine.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/**
 * Rule condition definition - can be a leaf condition or compound (AND/OR).
 *
 * Leaf nodes evaluate a single operator and threshold against telemetry.
 * Compound nodes (AND/OR) combine results from child conditions.
 *
 * Example leaf: {"type": "leaf", "operator": "gt", "threshold": 25.0}
 * Example compound: {"type": "and", "conditions": [...]}
 */
public class Condition {
    @JsonProperty("type")
    public String type; // "leaf", "and", "or"

    @JsonProperty("operator")
    public String operator; // "gt", "gte", "lt", "lte", "eq", "ne"

    @JsonProperty("threshold")
    public Double threshold;

    @JsonProperty("window_seconds")
    public Integer windowSeconds;

    @JsonProperty("occurrences")
    public Integer occurrences;

    @JsonProperty("conditions")
    public List<Condition> conditions; // For AND/OR nodes

    public Condition() {}

    public Condition(String type, String operator, Double threshold) {
        this.type = type;
        this.operator = operator;
        this.threshold = threshold;
    }

    public boolean isLeaf() {
        return "leaf".equals(type);
    }

    public boolean isAnd() {
        return "and".equals(type);
    }

    public boolean isOr() {
        return "or".equals(type);
    }

    @Override
    public String toString() {
        return "Condition{" +
                "type='" + type + '\'' +
                ", operator='" + operator + '\'' +
                ", threshold=" + threshold +
                ", windowSeconds=" + windowSeconds +
                ", occurrences=" + occurrences +
                '}';
    }
}