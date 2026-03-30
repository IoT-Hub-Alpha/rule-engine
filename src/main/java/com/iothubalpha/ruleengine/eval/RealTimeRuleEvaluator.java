package com.iothubalpha.ruleengine.eval;

import com.iothubalpha.ruleengine.db.RuleRepository;
import com.iothubalpha.ruleengine.model.EvalResults;
import com.iothubalpha.ruleengine.model.Rule;
import com.iothubalpha.ruleengine.model.TelemetryPoint;
import com.iothubalpha.ruleengine.model.WindowState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Orchestrates real-time rule evaluation.
 *
 * Maintains:
 * - Window states for each rule (for windowed rules)
 * - Cache of rules per device (with invalidation)
 * - Database access for rule lookups
 */
public class RealTimeRuleEvaluator {
    private static final Logger logger = LoggerFactory.getLogger(RealTimeRuleEvaluator.class);

    private final RuleRepository ruleRepository;
    private final Map<UUID, WindowState> windowStates; // rule_id -> WindowState
    private final Map<UUID, List<Rule>> ruleCache; // device_id -> List<Rule>

    public RealTimeRuleEvaluator(RuleRepository ruleRepository) {
        this.ruleRepository = ruleRepository;
        this.windowStates = new HashMap<>();
        this.ruleCache = new HashMap<>();
    }

    /**
     * Evaluate all enabled rules for a device against a single telemetry point.
     *
     * Returns a map of rule_id -> EvalResults for rules that triggered.
     */
    public synchronized Map<UUID, EvalResults> evaluate(UUID deviceId, TelemetryPoint point) {
        Map<UUID, EvalResults> triggered = new HashMap<>();

        try {
            List<Rule> rules = getRulesForDevice(deviceId);

            for (Rule rule : rules) {
                try {
                    // Get or create window state for this rule
                    WindowState window = windowStates.computeIfAbsent(
                        rule.getId(),
                        ruleId -> new WindowState(
                            rule.getCondition().windowSeconds != null
                                ? rule.getCondition().windowSeconds
                                : 60
                        )
                    );

                    // Add point to window
                    window.addPoint(point.ts(), point.value());

                    // Evaluate rule
                    EvalResults result = RuleEvaluator.evaluateRule(
                        rule.getCondition(),
                        window,
                        point
                    );

                    logger.debug("Rule {} evaluated for device {}: triggered={}",
                        rule.getId(), deviceId, result.trigger);

                    if (result.trigger) {
                        triggered.put(rule.getId(), result);
                    }

                } catch (Exception e) {
                    logger.error("Error evaluating rule {} for device {}: {}",
                        rule.getId(), deviceId, e.getMessage(), e);
                }
            }

        } catch (SQLException e) {
            logger.error("Error fetching rules for device {}: {}", deviceId, e.getMessage(), e);
        }

        return triggered;
    }

    /**
     * Fetch rules for device with caching.
     */
    private List<Rule> getRulesForDevice(UUID deviceId) throws SQLException {
        if (!ruleCache.containsKey(deviceId)) {
            List<Rule> rules = ruleRepository.findByDeviceId(deviceId);
            ruleCache.put(deviceId, rules);
            logger.info("Cached {} rules for device {}", rules.size(), deviceId);
        }
        return ruleCache.get(deviceId);
    }

    /**
     * Invalidate rule cache for a device (call when rules are updated).
     */
    public synchronized void invalidateRuleCache(UUID deviceId) {
        ruleCache.remove(deviceId);
        logger.info("Invalidated rule cache for device {}", deviceId);
    }

    /**
     * Invalidate window state for a rule (call when rule is updated).
     */
    public synchronized void invalidateWindowState(UUID ruleId) {
        windowStates.remove(ruleId);
        logger.info("Invalidated window state for rule {}", ruleId);
    }

    /**
     * Cleanup expired telemetry points from all window states.
     */
    public synchronized void cleanupExpiredStates(long olderThanSeconds) {
        java.time.Instant cutoff = java.time.Instant.now()
            .minus(java.time.Duration.ofSeconds(olderThanSeconds));

        windowStates.values().forEach(state -> state.cleanupExpired(cutoff));

        // Remove empty states
        windowStates.entrySet().removeIf(entry -> entry.getValue().size() == 0);

        logger.debug("Cleaned up expired window states, remaining: {}", windowStates.size());
    }

    /**
     * Get current evaluator metrics.
     */
    public Map<String, Object> getMetrics() {
        Map<String, Object> metrics = new HashMap<>();
        metrics.put("cached_rules", ruleCache.values().stream().mapToInt(List::size).sum());
        metrics.put("active_windows", windowStates.size());
        metrics.put("total_points_in_windows",
            windowStates.values().stream().mapToInt(WindowState::size).sum());
        return metrics;
    }
}
