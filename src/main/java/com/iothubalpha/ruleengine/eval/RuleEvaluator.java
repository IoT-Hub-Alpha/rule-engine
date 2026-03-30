package com.iothubalpha.ruleengine.eval;

import com.iothubalpha.ruleengine.model.Condition;
import com.iothubalpha.ruleengine.model.EvalResults;
import com.iothubalpha.ruleengine.model.TelemetryPoint;
import com.iothubalpha.ruleengine.model.WindowState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiPredicate;

/**
 * Evaluates rule conditions against telemetry points.
 *
 * Handles:
 * - Leaf conditions (single operator + threshold)
 * - Compound conditions (AND/OR)
 * - Window-based evaluation (sliding time window with occurrence counting)
 */
public class RuleEvaluator {
    private static final Logger logger = LoggerFactory.getLogger(RuleEvaluator.class);

    /**
     * Evaluate a rule condition against telemetry in a window.
     */
    public static EvalResults evaluateRule(
            Condition condition,
            WindowState window,
            TelemetryPoint currentPoint) {

        EvalResults result = new EvalResults();
        evaluateCondition(condition, window.getValues(), result, currentPoint.ts());
        return result;
    }

    /**
     * Recursive condition evaluation.
     */
    private static void evaluateCondition(
            Condition condition,
            List<TelemetryPoint> points,
            EvalResults result,
            Instant currentTs) {

        if (condition.isLeaf()) {
            evaluateLeaf(condition, points, result, currentTs);
        } else if (condition.isAnd()) {
            evaluateAnd(condition, points, result, currentTs);
        } else if (condition.isOr()) {
            evaluateOr(condition, points, result, currentTs);
        }
    }

    /**
     * Evaluate leaf condition (operator + threshold).
     */
    private static void evaluateLeaf(
            Condition condition,
            List<TelemetryPoint> points,
            EvalResults result,
            Instant currentTs) {

        logger.debug("evaluateLeaf: operator={}, threshold={}, windowSeconds={}, occurrences={}, points.size={}",
            condition.operator, condition.threshold, condition.windowSeconds, condition.occurrences, points.size());

        if (condition.windowSeconds != null && condition.occurrences != null) {
            logger.debug("Using window evaluation");
            evaluateWindow(condition, points, result);
        } else {
            logger.debug("Using simple condition evaluation");
            evaluateCondition(condition, points, result);
        }
    }

    /**
     * Evaluate simple condition (no window) against points.
     */
    private static void evaluateCondition(
            Condition condition,
            List<TelemetryPoint> points,
            EvalResults result) {

        BiPredicate<Double, Double> cmp = getComparator(condition.operator);
        if (cmp == null) {
            logger.warn("Unknown operator: {}", condition.operator);
            return;
        }

        List<Double> matches = new ArrayList<>();
        Instant start = null;
        Instant end = null;

        for (TelemetryPoint p : points) {
            if (cmp.test(p.value(), condition.threshold)) {
                matches.add(p.value());
                if (start == null) {
                    start = p.ts();
                }
                end = p.ts();
            }
        }

        result.trigger = !matches.isEmpty();
        result.values = matches;
        result.start = start;
        result.end = end;
    }

    /**
     * Evaluate window-based condition (sliding window with occurrence counting).
     */
    private static void evaluateWindow(
            Condition condition,
            List<TelemetryPoint> points,
            EvalResults result) {

        BiPredicate<Double, Double> cmp = getComparator(condition.operator);
        if (cmp == null) {
            return;
        }

        Duration window = Duration.ofSeconds(condition.windowSeconds);
        int occurrences = condition.occurrences;

        logger.debug("Evaluating window: operator={}, threshold={}, window={}s, occurrences={}, points.size={}",
            condition.operator, condition.threshold, condition.windowSeconds, occurrences, points.size());

        // Sliding window algorithm with two pointers
        int left = 0;
        int matchCount = 0;
        List<TelemetryPoint> matched = new ArrayList<>();

        for (int right = 0; right < points.size(); right++) {
            TelemetryPoint rightPoint = points.get(right);

            // Count if right point matches
            if (cmp.test(rightPoint.value(), condition.threshold)) {
                matchCount++;
            }

            // Shrink window from left until within window duration
            while (left < right &&
                   Duration.between(points.get(left).ts(), rightPoint.ts()).compareTo(window) > 0) {
                TelemetryPoint leftPoint = points.get(left);
                if (cmp.test(leftPoint.value(), condition.threshold)) {
                    matchCount--;
                }
                left++;
            }

            // Check if we have enough occurrences in window
            if (matchCount >= occurrences) {
                // Collect matching points in this window
                matched.clear();
                for (int i = left; i <= right; i++) {
                    TelemetryPoint p = points.get(i);
                    if (cmp.test(p.value(), condition.threshold)) {
                        matched.add(p);
                    }
                }
                break;
            }
        }

        if (!matched.isEmpty()) {
            result.trigger = true;
            result.start = matched.get(0).ts();
            result.end = matched.get(matched.size() - 1).ts();
            result.values = matched.stream()
                    .map(TelemetryPoint::value)
                    .toList();
        } else {
            result.trigger = false;
            result.values = new ArrayList<>();
            result.start = null;
            result.end = null;
        }
    }

    /**
     * Evaluate AND condition (all child conditions must be true).
     */
    private static void evaluateAnd(
            Condition condition,
            List<TelemetryPoint> points,
            EvalResults result,
            Instant currentTs) {

        if (condition.conditions == null || condition.conditions.isEmpty()) {
            logger.warn("AND condition has no child conditions");
            result.trigger = false;
            return;
        }

        List<EvalResults> childResults = new ArrayList<>();
        for (Condition child : condition.conditions) {
            EvalResults childResult = new EvalResults();
            evaluateCondition(child, points, childResult, currentTs);
            childResults.add(childResult);
        }

        result.trigger = childResults.stream().allMatch(r -> r.trigger);
        if (result.trigger && !childResults.isEmpty()) {
            result.values = new ArrayList<>(childResults.get(0).values);
            result.start = childResults.get(0).start;
            result.end = childResults.get(0).end;
        }
    }

    /**
     * Evaluate OR condition (at least one child condition must be true).
     */
    private static void evaluateOr(
            Condition condition,
            List<TelemetryPoint> points,
            EvalResults result,
            Instant currentTs) {

        if (condition.conditions == null || condition.conditions.isEmpty()) {
            logger.warn("OR condition has no child conditions");
            result.trigger = false;
            return;
        }

        List<EvalResults> childResults = new ArrayList<>();
        for (Condition child : condition.conditions) {
            EvalResults childResult = new EvalResults();
            evaluateCondition(child, points, childResult, currentTs);
            childResults.add(childResult);
        }

        result.trigger = childResults.stream().anyMatch(r -> r.trigger);
        for (EvalResults childResult : childResults) {
            if (childResult.trigger) {
                result.values = new ArrayList<>(childResult.values);
                result.start = childResult.start;
                result.end = childResult.end;
                break;
            }
        }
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
}