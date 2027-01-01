package com.enterprise.taskexecution.core;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;

class RetryPolicyTest {
    
    @Test
    void testDelayIsExactWithoutJitter() {
        RetryPolicy policy = RetryPolicy.builder()
            .baseDelay(Duration.ofSeconds(1)).backoffMultiplier(3).maxDelay(Duration.ofSeconds(5))
            .enableJitter(false).build();
        
        assertEquals(Duration.ofSeconds(1), policy.getRetryDelay(null, null, 0));
        assertEquals(Duration.ofSeconds(3), policy.getRetryDelay(null, null, 1));
        assertEquals(Duration.ofSeconds(5), policy.getRetryDelay(null, null, 2));
        assertEquals(Duration.ofSeconds(5), policy.getRetryDelay(null, null, 5000));
    }
    
    @Test
    void testJitterAddsUpToTenPercent() {
        RetryPolicy policy = RetryPolicy.builder().baseDelay(Duration.ofSeconds(1)).build();
        
        for (int i = 0; i < 100; i++) {
            long delayMs = policy.getRetryDelay(null, null, 0).toMillis();
            assertTrue(delayMs >= 1000 && delayMs <= 1100, "Delay was " + delayMs);
        }
    }
}
