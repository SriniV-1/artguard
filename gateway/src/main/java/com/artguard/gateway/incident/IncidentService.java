package com.artguard.gateway.incident;

import com.artguard.gateway.alert.Alert;
import com.artguard.gateway.alert.AlertSocketHandler;
import com.artguard.gateway.kafka.SourceId;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.event.TransactionalEventListener;

@Service
public class IncidentService {

    public record Observation(String label, float confidence, float x, float y, float width, float height) {}

    private static final Logger log = LoggerFactory.getLogger(IncidentService.class);
    private static final Duration WINDOW = Duration.ofSeconds(15);
    private final IncidentRepository repo;
    private final JdbcTemplate jdbc;
    private final ApplicationEventPublisher events;
    private final AlertSocketHandler alerts;
    private final BroadcastThrottle throttle = new BroadcastThrottle(4096, System::nanoTime);

    /** Per-process, best-effort suppression. Never hold this lock during socket I/O. */
    static final class BroadcastThrottle {
        private static final long INTERVAL = Duration.ofMillis(1500).toNanos();
        private final LinkedHashMap<Long, Long> sent = new LinkedHashMap<>();
        private final int capacity;
        private final LongSupplier clock;

        BroadcastThrottle(int capacity, LongSupplier clock) {
            this.capacity = capacity;
            this.clock = clock;
        }

        synchronized boolean allow(long incidentId, boolean corroboration) {
            long now = clock.getAsLong();
            while (!sent.isEmpty() && now - sent.firstEntry().getValue() >= INTERVAL) {
                sent.pollFirstEntry();
            }
            if (corroboration && sent.containsKey(incidentId)) return false;
            sent.putLast(incidentId, now);
            if (sent.size() > capacity) sent.pollFirstEntry();
            return true;
        }
    }

    public IncidentService(IncidentRepository repo, JdbcTemplate jdbc, ApplicationEventPublisher events,
                           AlertSocketHandler alerts) {
        this.repo = repo;
        this.jdbc = jdbc;
        this.events = events;
        this.alerts = alerts;
    }

    /** JPA and JDBC share the same PostgreSQL transaction, including for empty frames. */
    @Transactional
    public void process(ConsumerRecord<?, ?> record, String cameraId, String cameraName,
                        long frameId, long captureTs, List<Observation> observations) {
        if (cameraId == null || cameraId.isBlank() || captureTs <= 0) {
            throw new IllegalArgumentException("Missing camera or capture time");
        }
        int claimed = jdbc.update("""
                INSERT INTO frame_receipts (source_id, topic, partition_id, record_offset, outcome)
                VALUES (?, ?, ?, ?, 'PROCESSED') ON CONFLICT (source_id) DO NOTHING
                """, SourceId.of(record), record.topic(), record.partition(), record.offset());
        if (claimed == 0) return;

        var captured = Instant.ofEpochMilli(captureTs);
        // Stable lock order for frames with multiple labels. Acquire before the
        // lookup to serialize even the first insert, when no row exists to lock.
        String locked = null;
        for (var obs : observations.stream().sorted(Comparator.comparing(Observation::label)).toList()) {
            if (obs.label() == null || obs.label().isBlank()) throw new IllegalArgumentException("Missing label");
            if (!obs.label().equals(locked)) {
                jdbc.query("SELECT pg_advisory_xact_lock(hashtext(?), hashtext(?))",
                        (rs, row) -> true, cameraId, obs.label());
                locked = obs.label();
            }
            var current = repo.findFirstByCameraIdAndLabelAndStatusAndUpdatedAtBetweenOrderByUpdatedAtDescIdDesc(
                    cameraId, obs.label(), Incident.Status.OPEN, captured.minus(WINDOW), captured.plus(WINDOW));
            Incident incident;
            if (current.isEmpty()) {
                incident = repo.save(new Incident(cameraId, cameraName, obs.label(), obs.confidence(), frameId, captured));
            } else {
                incident = current.get();
                incident.corroborate(obs.confidence(), frameId, captured);
            }
            events.publishEvent(new Alert(incident.getId(), frameId, cameraId, cameraName, obs.label(),
                    obs.confidence(), current.isEmpty() ? "OPENED" : "CORROBORATED", incident.getDetectionCount(),
                    Math.max(0, System.currentTimeMillis() - captureTs),
                    obs.x(), obs.y(), obs.width(), obs.height(), Instant.now()));
        }
    }

    /** Dashboard delivery is best effort and must never precede a commit. */
    @TransactionalEventListener
    public void broadcast(Alert alert) {
        if (!throttle.allow(alert.incidentId(), "CORROBORATED".equals(alert.status()))) return;
        try {
            alerts.broadcast(alert);
        } catch (RuntimeException ex) {
            log.warn("Dashboard delivery failed for incident {}", alert.incidentId(), ex);
        }
    }

    @Transactional(readOnly = true)
    public List<Incident> recent() {
        return repo.findTop50ByOrderByOpenedAtDesc();
    }

    @Transactional(readOnly = true)
    public List<Incident> open() {
        return repo.findByStatusOrderByOpenedAtDesc(Incident.Status.OPEN);
    }
}
