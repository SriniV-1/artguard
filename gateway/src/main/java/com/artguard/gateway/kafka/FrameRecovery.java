package com.artguard.gateway.kafka;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class FrameRecovery {
    @Bean
    public DefaultErrorHandler frameErrorHandler(JdbcTemplate jdbc) {
        // One atomic statement. If this fails, let the error handler seek and
        // redeliver instead of acknowledging an outcome that was never stored.
        return new DefaultErrorHandler((record, error) -> {
            Throwable cause = error;
            while (cause.getCause() != null && cause.getCause() != cause) cause = cause.getCause();
            jdbc.update("""
                    INSERT INTO frame_receipts (source_id, topic, partition_id, record_offset, outcome, failure_type)
                    VALUES (?, ?, ?, ?, 'FAILED', ?)
                    ON CONFLICT (source_id) DO NOTHING
                    """, SourceId.of(record), record.topic(), record.partition(), record.offset(),
                    cause.getClass().getName());
        }, new FixedBackOff(250L, 2L));
    }
}
