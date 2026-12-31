package com.artguard.gateway;

import com.artguard.gateway.camera.Frame;
import com.artguard.gateway.config.ArtGuardProperties;
import com.artguard.gateway.incident.IncidentService;
import com.artguard.gateway.incident.IncidentService.Observation;
import com.artguard.gateway.inference.FrameConsumer;
import com.artguard.gateway.inference.InferenceClient;
import com.artguard.gateway.kafka.SourceId;
import com.artguard.gateway.scene.TrackConsumer;
import com.artguard.gateway.scene.TrackEvent;
import com.artguard.inference.grpc.DetectResponse;
import com.artguard.inference.grpc.Detection;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

@Testcontainers
@SpringBootTest(properties = {"artguard.mode=test", "spring.kafka.listener.concurrency=1"})
class RecoveryTest {
    @Container static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final KafkaContainer kafka = new KafkaContainer("apache/kafka:3.8.0");

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired JdbcTemplate jdbc;
    @Autowired IncidentService incidents;
    @Autowired TransactionTemplate tx;
    @Autowired ObjectMapper mapper;
    @Autowired ArtGuardProperties props;
    @Autowired KafkaAdmin admin;
    @Autowired KafkaTemplate<String, byte[]> producer;
    @Autowired ConsumerFactory<String, byte[]> consumers;
    @Autowired ConcurrentKafkaListenerContainerFactory<String, byte[]> containers;

    private static final long T = 1_700_000_000_000L;
    private static final Observation PERSON = new Observation("person", .8f, 0, 0, 0, 0);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rebalanceAtCommitBoundary(boolean committed) throws Exception {
        String topic = committed ? "after-commit" : "before-commit";
        admin.createOrModifyTopics(TopicBuilder.name(topic).partitions(2).replicas(1).build());
        var partition = new TopicPartition(topic, 0);
        var listener = new TrackConsumer(incidents, mapper);
        var id = UUID.nameUUIDFromBytes(topic.getBytes());
        var event = new TrackEvent(topic, "Room", 7, "Running", .8, .1, .2, T);
        var record = new ProducerRecord<>(topic, 0, topic, mapper.writeValueAsBytes(event));
        SourceId.attach(record, id);

        try (var first = consumers.createConsumer(topic, "first", "1");
             var second = consumers.createConsumer(topic, "second", "2");
             var workers = Executors.newFixedThreadPool(2)) {
            first.subscribe(List.of(topic));
            second.subscribe(List.of(topic));
            var joined = workers.submit(() -> join(first));
            join(second);
            joined.get(30, TimeUnit.SECONDS);
            assertThat(first.assignment()).hasSize(1);
            assertThat(second.assignment()).hasSize(1);
            var owner = first.assignment().contains(partition) ? first : second;
            var survivor = owner == first ? second : first;
            var submitted = new LinkedHashMap<String, Long>();
            submitted.put(id.toString(), System.nanoTime());
            producer.send(record).get(10, TimeUnit.SECONDS);
            var input = next(owner);
            assertThat(SourceId.of(input)).isEqualTo(id.toString());

            // End the worker after all writes, just before or just after COMMIT.
            tx.executeWithoutResult(status -> {
                try {
                    listener.onTrack(input);
                } catch (Exception ex) {
                    throw new AssertionError(ex);
                }
                assertThat(counts(topic)).containsExactly(1);
                if (!committed) status.setRollbackOnly();
            });
            assertThat(counts(topic)).hasSize(committed ? 1 : 0);
            assertThat(outcomes(id)).hasSize(committed ? 1 : 0);
            long start = System.nanoTime();
            owner.close(); // no Kafka commit in either case
            var replay = next(survivor);
            assertThat(replay.offset()).isEqualTo(input.offset());
            assertThat(SourceId.of(replay)).isEqualTo(id.toString());
            listener.onTrack(replay);
            long recovered = System.nanoTime();
            assertThat(counts(topic)).containsExactly(1);
            assertThat(outcomes(id)).containsExactly("PROCESSED");

            // Fixed post-rebalance burst. One acknowledged send per distinct ID.
            long[] nanos = new long[100];
            nanos[0] = recovered - submitted.get(id.toString());
            for (int i = 1; i < nanos.length; i++) {
                var source = UUID.nameUUIDFromBytes((topic + "-" + i).getBytes());
                var item = new ProducerRecord<>(topic, 0, topic, mapper.writeValueAsBytes(event));
                SourceId.attach(item, source);
                submitted.put(source.toString(), System.nanoTime());
                producer.send(item).get(10, TimeUnit.SECONDS);
            }
            for (int i = 1; i < nanos.length; i++) {
                var item = next(survivor);
                listener.onTrack(item);
                nanos[i] = System.nanoTime() - submitted.get(SourceId.of(item));
            }
            survivor.commitSync();
            long offset = survivor.committed(java.util.Set.of(partition)).get(partition).offset();
            long lag = survivor.endOffsets(List.of(partition)).get(partition) - offset;
            assertThat(lag).isZero();
            assertThat(counts(topic)).containsExactly(nanos.length);
            assertThat(jdbc.queryForList("SELECT source_id FROM frame_receipts WHERE topic=? AND outcome='PROCESSED'",
                    String.class, topic)).containsExactlyInAnyOrderElementsOf(submitted.keySet());
            Arrays.sort(nanos);
            System.out.printf("%s accepted=%d processed=%d failures=0 send_errors=0 lag=%d recovery_ms=%d p95_ms=%d p99_ms=%d%n",
                    topic, submitted.size(), nanos.length, lag, (recovered - start) / 1_000_000,
                    nanos[94] / 1_000_000, nanos[98] / 1_000_000);
        }
    }

    private void join(Consumer<String, byte[]> consumer) {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
        while (consumer.assignment().size() != 1 && System.nanoTime() < until) {
            consumer.poll(Duration.ofMillis(200));
        }
    }

    private ConsumerRecord<String, byte[]> next(Consumer<String, byte[]> consumer) {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < until) {
            var records = consumer.poll(Duration.ofMillis(300));
            if (!records.isEmpty()) return records.iterator().next();
        }
        throw new AssertionError("Timed out waiting for record");
    }

    @Test
    void retryThenRecordFailureAndAdvanceToNextFrame() throws Exception {
        String topic = "durable-failure";
        admin.createOrModifyTopics(TopicBuilder.name(topic).partitions(1).replicas(1).build());
        var container = containers.createContainer(topic);
        container.getContainerProperties().setGroupId(topic);
        var attempts = new AtomicInteger();
        var listener = new TrackConsumer(incidents, mapper);
        var bad = UUID.randomUUID();
        var good = UUID.randomUUID();
        container.setupMessageListener((MessageListener<String, byte[]>) record -> {
            if (SourceId.of(record).equals(bad.toString())) attempts.incrementAndGet();
            try {
                listener.onTrack(record);
            } catch (Exception ex) {
                throw new IllegalStateException(ex);
            }
        });
        container.start();
        try {
            var malformed = new ProducerRecord<>(topic, topic, "{".getBytes());
            SourceId.attach(malformed, bad);
            var event = new TrackEvent(topic, "Room", 8, "Running", .8, .1, .2, T);
            var valid = new ProducerRecord<>(topic, topic, mapper.writeValueAsBytes(event));
            SourceId.attach(valid, good);
            producer.send(malformed).get(10, TimeUnit.SECONDS);
            producer.send(valid).get(10, TimeUnit.SECONDS);
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(outcomes(good)).containsExactly("PROCESSED"));
            assertThat(attempts.get()).isEqualTo(3);
            assertThat(outcomes(bad)).containsExactly("FAILED");
            assertThat(counts(topic)).containsExactly(1);
        } finally {
            container.stop();
        }
    }

    @Test
    void concurrentReplaysAndDistinctFramesWithEmptyCache() throws Exception {
        var gate = new CountDownLatch(1);
        try (var workers = Executors.newFixedThreadPool(6)) {
            var results = java.util.stream.IntStream.range(0, 48).mapToObj(i -> workers.submit(() -> {
                gate.await();
                process("parallel", i % 24, T);
                return true;
            })).toList();
            gate.countDown();
            for (var result : results) result.get(30, TimeUnit.SECONDS);
        }
        assertThat(counts("parallel")).containsExactly(24);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM frame_receipts WHERE topic='parallel'", Integer.class))
                .isEqualTo(24);
    }

    @Test
    void eventTimeIsInclusiveAndLateFramesNeverRewindWindow() {
        process("window", 0, T);
        process("window", 1, T + 14_999);
        process("window", 2, T + 29_999);
        process("window", 3, T + 20_000);
        process("window", 4, T + 44_999);
        process("window", 5, T + 60_000);
        assertThat(counts("window")).containsExactly(5, 1);
    }

    private void process(String topic, long offset, long time) {
        var rec = new ConsumerRecord<>(topic, 0, offset, topic, new byte[]{1});
        incidents.process(rec, topic, "Room", offset, time, List.of(PERSON));
    }

    @Test
    void cameraRestartAndReplayPreserveEveryDetectionAndEmptyReceipt() {
        var inference = mock(InferenceClient.class);
        var listener = new FrameConsumer(inference, incidents, props);
        var detection = Detection.newBuilder().setLabel("person").setConfidence(.9f).build();
        var response = DetectResponse.newBuilder().addDetections(detection).addDetections(detection).build();
        when(inference.detect(anyString(), anyLong(), anyLong(), any())).thenReturn(response, response,
                response, DetectResponse.getDefaultInstance());
        var original = new Frame("camera", 1, T, new byte[]{1});
        var restart = new Frame("camera", 1, T, new byte[]{2});
        var empty = new Frame("camera", 2, T, new byte[]{3});
        int offset = 0;
        for (var frame : List.of(original, original, restart, empty)) {
            var producerRecord = new ProducerRecord<>("camera", frame.cameraId(), frame.jpeg());
            SourceId.attach(producerRecord, frame.sourceId());
            var rec = new ConsumerRecord<>("camera", 0, offset++, frame.cameraId(), frame.jpeg());
            producerRecord.headers().forEach(h -> rec.headers().add(h));
            rec.headers().add("frameId", Long.toString(frame.frameId()).getBytes())
                    .add("captureTs", Long.toString(frame.captureTsMs()).getBytes());
            listener.onFrame(rec);
            assertThat(outcomes(frame.sourceId())).containsExactly("PROCESSED");
        }
        assertThat(counts("camera")).containsExactly(4);
    }

    private List<Integer> counts(String camera) {
        return jdbc.queryForList("SELECT detection_count FROM incidents WHERE camera_id = ? ORDER BY id",
                Integer.class, camera);
    }

    private List<String> outcomes(UUID id) {
        return jdbc.queryForList("SELECT outcome FROM frame_receipts WHERE source_id = ?", String.class, id.toString());
    }
}
