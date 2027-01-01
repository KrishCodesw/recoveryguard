package com.recoveryguard.benchmark;

import java.util.ArrayList;
import java.util.List;

/** Deterministic percentile and summary statistics for benchmark samples. */
public final class BenchmarkStatistics {
    private BenchmarkStatistics() { }

    public record Summary(long count, double min, double p50, double p95, double p99,
                          double max, double mean) { }

    /** Nearest-rank percentile on a sorted copy. An empty sample returns zero values. */
    public static Summary summarize(List<Double> values) {
        if (values == null) throw new IllegalArgumentException("values are required");
        if (values.stream().anyMatch(v -> v == null || !Double.isFinite(v))) {
            throw new IllegalArgumentException("values must contain finite numbers");
        }
        if (values.isEmpty()) {
            return new Summary(0, 0, 0, 0, 0, 0, 0);
        }
        List<Double> sorted = new ArrayList<>(values);
        sorted.sort(Double::compare);
        double mean = sorted.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        return new Summary(sorted.size(),
                sorted.get(0),
                percentile(sorted, 0.50),
                percentile(sorted, 0.95),
                percentile(sorted, 0.99),
                sorted.get(sorted.size() - 1),
                mean);
    }

    static double percentile(List<Double> sorted, double quantile) {
        if (sorted.isEmpty()) return 0;
        if (quantile <= 0) return sorted.get(0);
        if (quantile >= 1) return sorted.get(sorted.size() - 1);
        int rank = (int) Math.ceil(quantile * sorted.size());
        int index = Math.max(0, Math.min(sorted.size() - 1, rank - 1));
        return sorted.get(index);
    }
}
