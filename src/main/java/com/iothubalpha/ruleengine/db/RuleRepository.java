package com.iothubalpha.ruleengine.db;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.iothubalpha.ruleengine.model.Condition;
import com.iothubalpha.ruleengine.model.Rule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Repository for fetching rules from the database.
 *
 * Queries the rules table for enabled rules by device_id and caches results.
 */
public class RuleRepository {
    private static final Logger logger = LoggerFactory.getLogger(RuleRepository.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    private final DatabasePool dbPool;

    private static final String QUERY_RULES_BY_DEVICE =
        "SELECT id, device_id, name, condition, is_enabled FROM rules " +
        "WHERE device_id = ? AND is_enabled = true ORDER BY created_at ASC";

    public RuleRepository(DatabasePool dbPool) {
        this.dbPool = dbPool;
    }

    /**
     * Fetch all enabled rules for a device.
     */
    public List<Rule> findByDeviceId(UUID deviceId) throws SQLException {
        List<Rule> rules = new ArrayList<>();

        try (Connection conn = dbPool.getConnection();
             PreparedStatement stmt = conn.prepareStatement(QUERY_RULES_BY_DEVICE)) {

            stmt.setObject(1, deviceId);

            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    UUID ruleId = UUID.fromString(rs.getString("id"));
                    UUID devId = UUID.fromString(rs.getString("device_id"));
                    String name = rs.getString("name");
                    String conditionJson = rs.getString("condition");
                    boolean isEnabled = rs.getBoolean("is_enabled");

                    try {
                        Condition condition = mapper.readValue(conditionJson, Condition.class);
                        Rule rule = new Rule(ruleId, devId, name, condition, isEnabled);
                        rules.add(rule);
                    } catch (Exception e) {
                        logger.error("Failed to parse condition JSON for rule {}: {}",
                            ruleId, e.getMessage());
                    }
                }
            }
        } catch (SQLException e) {
            logger.error("Database error fetching rules for device {}: {}",
                deviceId, e.getMessage());
            throw e;
        }

        logger.info("Loaded {} rules for device {}", rules.size(), deviceId);
        return rules;
    }
}