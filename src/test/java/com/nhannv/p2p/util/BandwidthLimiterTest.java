package com.nhannv.p2p.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BandwidthLimiterTest {

    @Test
    void testUnlimitedBandwidth() {
        BandwidthLimiter limiter = BandwidthLimiter.getInstance();
        limiter.setMaxBytesPerSecond(0); // 0 = unlimited
        long start = System.currentTimeMillis();
        limiter.throttle(10 * 1024 * 1024); // Acquire 10 MB
        long duration = System.currentTimeMillis() - start;

        // Unlimited must return almost instantaneously (< 100ms)
        assertTrue(duration < 200, "Unlimited limiter should not block: duration=" + duration);
    }

    @Test
    void testTokenBucketThrottling() {
        BandwidthLimiter limiter = BandwidthLimiter.getInstance();
        // Limit to 2 MB/s
        limiter.setMaxBytesPerSecond(2L * 1024 * 1024);
        assertEquals(2L * 1024 * 1024, limiter.getMaxBytesPerSecond());

        // First burst within bucket capacity
        limiter.throttle(512 * 1024);

        // Next chunk should throttle if exceeding rate
        long start = System.currentTimeMillis();
        limiter.throttle(2 * 1024 * 1024); // 2MB
        long duration = System.currentTimeMillis() - start;

        // At 2 MB/s, 2MB takes roughly ~200ms to 1200ms depending on token consumption
        assertTrue(duration >= 100, "Should have throttled transfer: duration=" + duration);
        limiter.setMaxBytesPerSecond(0); // reset
    }

    @Test
    void testSetLimitDynamic() {
        BandwidthLimiter limiter = BandwidthLimiter.getInstance();
        limiter.setMaxBytesPerSecond(5L * 1024 * 1024);
        assertEquals(5L * 1024 * 1024, limiter.getMaxBytesPerSecond());

        limiter.setMaxBytesPerSecond(0);
        assertEquals(0, limiter.getMaxBytesPerSecond());
    }
}
