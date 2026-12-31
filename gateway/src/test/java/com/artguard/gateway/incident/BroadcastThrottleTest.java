package com.artguard.gateway.incident;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class BroadcastThrottleTest {
    @Test
    void suppressesOnlyCorroborationsUntilExpiryOrEviction() {
        var now = new AtomicLong();
        var throttle = new IncidentService.BroadcastThrottle(2, now::get);
        assertThat(throttle.allow(1, false)).isTrue();
        assertThat(throttle.allow(1, false)).isTrue();
        now.set(Duration.ofMillis(1499).toNanos());
        assertThat(throttle.allow(1, true)).isFalse();
        now.set(Duration.ofMillis(1500).toNanos());
        assertThat(throttle.allow(1, true)).isTrue();
        assertThat(throttle.allow(2, false)).isTrue();
        assertThat(throttle.allow(3, false)).isTrue();
        assertThat(throttle.allow(2, true)).isFalse();
        assertThat(throttle.allow(1, true)).isTrue();
    }
}
