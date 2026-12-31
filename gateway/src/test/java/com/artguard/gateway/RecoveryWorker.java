package com.artguard.gateway;

import com.artguard.gateway.incident.IncidentService;
import com.artguard.gateway.kafka.SourceId;
import com.artguard.gateway.scene.TrackConsumer;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.SpringApplication;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.transaction.support.TransactionTemplate;

/** Child JVM for RecoveryTest. Only the parent decides when to kill this process. */
public final class RecoveryWorker {
    @SuppressWarnings("unchecked")
    public static void main(String[] args) throws Exception {
        String topic = args[0];
        Path dir = Path.of(args[1]);
        String id = args[2];
        boolean afterCommit = Boolean.parseBoolean(args[3]);
        long pid = ProcessHandle.current().pid();

        // No simulator, camera source or fixed web port. Use the real listener
        // factory and transaction manager against the parent's test containers.
        try (var context = SpringApplication.run(GatewayApplication.class,
                "--artguard.mode=test", "--server.port=0", "--server.address=127.0.0.1",
                "--spring.kafka.listener.concurrency=1",
                "--spring.kafka.consumer.properties.session.timeout.ms=10000",
                "--spring.kafka.consumer.properties.heartbeat.interval.ms=2000",
                "--spring.datasource.hikari.maximum-pool-size=3",
                "--logging.level.root=WARN")) {
            var track = new TrackConsumer(context.getBean(IncidentService.class), context.getBean(ObjectMapper.class));
            var jdbc = context.getBean(JdbcTemplate.class);
            var tx = context.getBean(TransactionTemplate.class);
            ConcurrentKafkaListenerContainerFactory<String, byte[]> factory =
                    context.getBean("kafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class);
            var container = factory.createContainer(topic);
            container.getContainerProperties().setGroupId(topic);
            container.setupMessageListener((MessageListener<String, byte[]>) record -> {
                if (record.partition() != 0 || record.offset() != 0 || !id.equals(SourceId.of(record))) {
                    throw new IllegalStateException("Unexpected replay coordinates or source ID");
                }
                if (Files.exists(dir.resolve("resume-" + pid))) {
                    deliver(track, record);
                    signal(dir, "replayed-" + pid);
                    return;
                }
                tx.executeWithoutResult(status -> {
                    deliver(track, record);
                    // Observe the write on the same transaction before pausing.
                    if (jdbc.queryForObject("SELECT count(*) FROM frame_receipts WHERE source_id=?",
                            Integer.class, id) != 1) {
                        throw new IllegalStateException("Receipt missing in transaction");
                    }
                    if (!afterCommit) pause(dir, pid);
                });
                if (afterCommit) pause(dir, pid);
            });
            container.start();
            // The parent forcibly stops the owner, then releases the survivor.
            // Bound orphan lifetime even if the test runner itself is interrupted.
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(4);
            while (!Files.exists(dir.resolve("stop")) && System.nanoTime() < deadline) {
                Thread.sleep(200);
            }
            container.stop();
        }
    }

    private static void deliver(TrackConsumer track, ConsumerRecord<String, byte[]> record) {
        try {
            track.onTrack(record);
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    private static void signal(Path dir, String file) {
        try {
            Files.createFile(dir.resolve(file));
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    private static void pause(Path dir, long pid) {
        signal(dir, "paused-" + pid);
        try {
            new CountDownLatch(1).await(90, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
        throw new IllegalStateException("Owner was not terminated at its checkpoint");
    }
}
