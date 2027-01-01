package com.recoveryguard.benchmark;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class BenchmarkStatisticsTest {
    @Test
    void computesNearestRankPercentilesAndMean() {
        BenchmarkStatistics.Summary summary = BenchmarkStatistics.summarize(
                List.of(10.0, 1.0, 5.0, 2.0, 9.0, 3.0, 8.0, 4.0, 7.0, 6.0));
        assertEquals(10, summary.count());
        assertEquals(1.0, summary.min());
        assertEquals(5.0, summary.p50());
        assertEquals(10.0, summary.p95());
        assertEquals(10.0, summary.p99());
        assertEquals(10.0, summary.max());
        assertEquals(5.5, summary.mean());
    }

    @Test
    void handlesSmallAndEmptySamplesWithoutNaN() {
        BenchmarkStatistics.Summary single = BenchmarkStatistics.summarize(List.of(4.0));
        assertEquals(4.0, single.p50());
        assertEquals(4.0, single.p99());
        BenchmarkStatistics.Summary empty = BenchmarkStatistics.summarize(List.of());
        assertEquals(0, empty.count());
        assertEquals(0.0, empty.p50());
        assertThrows(IllegalArgumentException.class,
                () -> BenchmarkStatistics.summarize(List.of(Double.NaN)));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkStatistics.summarize(null));
    }
}
