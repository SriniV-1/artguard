package com.artguard.gateway.scene;

import com.artguard.gateway.alert.Alert;
import com.artguard.gateway.alert.AlertSocketHandler;
import com.artguard.gateway.alert.Envelope;
import com.artguard.gateway.config.ArtGuardProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.artguard.gateway.kafka.SourceId;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.producer.ProducerRecord;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Overhead surveillance simulation. Each camera is a zone of people (points)
 * walking between waypoints. Occasionally a person behaves suspiciously: the
 * simulator turns that person "alert" (red) and publishes a {@link TrackEvent}
 * to Kafka, which the {@link TrackConsumer} persists as an incident and alerts
 * on. The full scene (all positions + statuses) is streamed to dashboards ~10×/s
 * for rendering as green/red dots.
 *
 * <p>Active when {@code artguard.mode=simulation} (the default).
 */
@Service
@ConditionalOnProperty(name = "artguard.mode", havingValue = "simulation", matchIfMissing = true)
public class SceneSimulator {

    private static final Logger log = LoggerFactory.getLogger(SceneSimulator.class);
    private static final int PEOPLE_PER_CAMERA = 7;
    private static final long TICK_MS = 100;             // 10 fps scene updates
    private static final double SUSPICION_RATE = 0.00025; // low: infrequent alerts for the operator to triage
    private static final int MAX_FLAGGED_PER_ZONE = 2;    // bound un-triaged alerts so they don't pile up

    // Mostly person-movement behaviors; object/weapon-style events are rare.
    private static final String[] BEHAVIORS = {
        "Loitering", "Loitering", "Loitering",
        "Suspicious Movement", "Suspicious Movement", "Suspicious Movement",
        "Erratic Movement",
        "Intrusion",            // rare
        "Abandoned Object",     // rare
    };

    private final ArtGuardProperties props;
    private final KafkaTemplate<String, byte[]> kafka;
    private final AlertSocketHandler socket;
    private final ObjectMapper mapper;

    /**
     * When true (the default), the simulator broadcasts alerts straight to the
     * dashboard over WebSocket — so the demo works end-to-end with just
     * {@code ./gradlew :gateway:bootRun}, no Kafka/Postgres/Redis required.
     * Set {@code artguard.sim.direct-alerts=false} to instead route detections
     * through the full Kafka → analysis → IncidentService pipeline (which then
     * owns the broadcast), avoiding duplicate alerts.
     */
    private final boolean directAlerts;

    private final List<Zone> zones = new ArrayList<>();
    private final AtomicLong incidentSeq = new AtomicLong(1);
    private volatile boolean running = true;
    private Thread loop;

    public SceneSimulator(ArtGuardProperties props, KafkaTemplate<String, byte[]> kafka,
                          AlertSocketHandler socket, ObjectMapper mapper,
                          @Value("${artguard.sim.direct-alerts:true}") boolean directAlerts) {
        this.props = props;
        this.kafka = kafka;
        this.socket = socket;
        this.mapper = mapper;
        this.directAlerts = directAlerts;
    }

    private record Zone(String id, String name, List<Person> people, List<Rect> obstacles) {}

    @PostConstruct
    void start() {
        int pid = 0, zi = 0;
        for (var s : props.cameras().sources()) {
            var obstacles = RoomLayouts.forIndex(zi++);
            // CopyOnWrite so a person can be removed (escorted out) from a REST
            // thread while the sim loop iterates safely.
            var people = new CopyOnWriteArrayList<Person>();
            for (int i = 0; i < PEOPLE_PER_CAMERA; i++) people.add(new Person(pid++, obstacles));
            zones.add(new Zone(s.id(), s.name(), people, obstacles));
        }
        loop = Thread.ofVirtual().name("scene-sim").start(this::run);
        log.info("Scene simulator started: {} zones x {} people (with room structures)", zones.size(), PEOPLE_PER_CAMERA);
    }

    private void run() {
        while (running) {
            long t0 = System.currentTimeMillis();
            try {
                for (Zone z : zones) {
                    long flagged = z.people().stream().filter(Person::isAlert).count();
                    for (Person p : z.people()) {
                        p.step(z.obstacles());
                        if (!p.isAlert() && flagged < MAX_FLAGGED_PER_ZONE
                                && ThreadLocalRandom.current().nextDouble() < SUSPICION_RATE) {
                            trigger(z, p);
                            flagged++;
                        }
                    }
                }
                broadcastScene();
            } catch (Exception e) {
                // never let a tick error kill the simulation loop
                log.warn("scene tick error (continuing): {}", e.toString());
            }
            long sleep = TICK_MS - (System.currentTimeMillis() - t0);
            if (sleep > 0) try { Thread.sleep(sleep); } catch (InterruptedException e) { break; }
        }
    }

    private void trigger(Zone z, Person p) {
        var r = ThreadLocalRandom.current();
        String behavior = BEHAVIORS[r.nextInt(BEHAVIORS.length)];
        double conf = 0.6 + r.nextDouble() * 0.39;
        p.raiseAlert();   // stays flagged until an operator triages it

        if (directAlerts) {
            // Standalone demo: emit the alert straight to dashboards. A realistic
            // sub-200ms latency keeps the SLO indicator meaningful.
            long latency = 45 + r.nextInt(110);
            socket.broadcast(new Alert(
                    incidentSeq.getAndIncrement(), p.id, z.id(), z.name(),
                    behavior, (float) conf, "OPENED", 1, latency,
                    (float) p.x, (float) p.y, 0f, 0f, Instant.now()));
            return;
        }

        // Full pipeline: hand off to Kafka; IncidentService owns the broadcast.
        var ev = new TrackEvent(z.id(), z.name(), p.id, behavior, conf, p.x, p.y, System.currentTimeMillis());
        try {
            var record = new ProducerRecord<>(props.kafka().framesTopic(), z.id(), mapper.writeValueAsBytes(ev));
            SourceId.attach(record, UUID.randomUUID());
            kafka.send(record).whenComplete((result, error) -> {
                if (error != null) log.warn("Track publish failed for {}", z.id(), error);
            });
        } catch (Exception e) {
            log.debug("track publish failed: {}", e.getMessage());
        }
    }

    // structures don't change, so serialize each zone's layout once
    private final Map<String, List<Map<String, Object>>> obstacleJson = new java.util.HashMap<>();

    private void broadcastScene() {
        var cams = new ArrayList<Map<String, Object>>();
        for (Zone z : zones) {
            var people = new ArrayList<Map<String, Object>>();
            for (Person p : z.people()) {
                people.add(Map.of(
                    "id", p.id,
                    "x", round(p.x), "y", round(p.y),
                    "status", p.status));
            }
            cams.add(Map.of(
                "id", z.id(), "name", z.name(),
                "people", people,
                "structures", obstacleJson.computeIfAbsent(z.id(), k -> z.obstacles().stream()
                    .map(o -> Map.<String, Object>of("x", o.x(), "y", o.y(), "w", o.w(), "h", o.h(), "kind", o.kind()))
                    .toList())));
        }
        socket.send(new Envelope("scene", Map.of("cameras", cams)));
    }

    private static double round(double v) { return Math.round(v * 1000) / 1000.0; }

    /** Remove a tracked subject (escorted out after a resolved incident). */
    public boolean removePerson(String cameraId, int personId) {
        for (Zone z : zones) {
            if (z.id().equals(cameraId)) return z.people().removeIf(p -> p.id == personId);
        }
        return false;
    }

    /** Clear a subject's flag — operator marked the alert benign (false alarm). */
    public boolean markBenign(String cameraId, int personId) {
        for (Zone z : zones) {
            if (z.id().equals(cameraId)) {
                for (Person p : z.people()) if (p.id == personId) { p.clearAlert(); return true; }
            }
        }
        return false;
    }

    @PreDestroy
    void stop() {
        running = false;
        if (loop != null) loop.interrupt();
    }
}
