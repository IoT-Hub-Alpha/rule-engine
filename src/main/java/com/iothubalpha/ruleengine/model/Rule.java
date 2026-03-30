package com.iothubalpha.ruleengine.model;

import java.util.UUID;

/**
 * Represents a rule fetched from database.
 */
public class Rule {
    private UUID id;
    private UUID deviceId;
    private String name;
    private Condition condition;
    private boolean isEnabled;

    public Rule() {}

    public Rule(UUID id, UUID deviceId, String name, Condition condition, boolean isEnabled) {
        this.id = id;
        this.deviceId = deviceId;
        this.name = name;
        this.condition = condition;
        this.isEnabled = isEnabled;
    }

    public UUID getId() {
        return id;
    }

    public void setId(UUID id) {
        this.id = id;
    }

    public UUID getDeviceId() {
        return deviceId;
    }

    public void setDeviceId(UUID deviceId) {
        this.deviceId = deviceId;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public Condition getCondition() {
        return condition;
    }

    public void setCondition(Condition condition) {
        this.condition = condition;
    }

    public boolean isEnabled() {
        return isEnabled;
    }

    public void setEnabled(boolean enabled) {
        isEnabled = enabled;
    }

    @Override
    public String toString() {
        return "Rule{" +
                "id=" + id +
                ", deviceId=" + deviceId +
                ", name='" + name + '\'' +
                ", condition=" + condition +
                ", isEnabled=" + isEnabled +
                '}';
    }
}