package com.artguard.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * ArtGuard gateway — a distributed surveillance backend.
 *
 * <p>Kafka workers run inference and persist each frame before returning.
 * PostgreSQL owns replay protection and incident grouping. The dashboard
 * receives best-effort alerts after commit.
 */
@SpringBootApplication
@EnableAsync
@ConfigurationPropertiesScan
public class GatewayApplication {
    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }
}
