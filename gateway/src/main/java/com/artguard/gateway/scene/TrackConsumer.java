package com.artguard.gateway.scene;

import com.artguard.gateway.incident.IncidentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.artguard.gateway.incident.IncidentService.Observation;
import java.io.IOException;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Process Kafka-backed simulations synchronously, like camera frames. */
@Component
@ConditionalOnProperty(name = "artguard.mode", havingValue = "simulation", matchIfMissing = true)
public class TrackConsumer {

    private final IncidentService incidents;
    private final ObjectMapper mapper;

    public TrackConsumer(IncidentService incidents, ObjectMapper mapper) {
        this.incidents = incidents;
        this.mapper = mapper;
    }

    @KafkaListener(topics = "${artguard.kafka.frames-topic}")
    public void onTrack(ConsumerRecord<String, byte[]> rec) throws IOException {
        TrackEvent ev = mapper.readValue(rec.value(), TrackEvent.class);
        var observation = new Observation(ev.behavior(), (float) ev.confidence(),
                (float) ev.x(), (float) ev.y(), 0f, 0f);
        incidents.process(rec, ev.cameraId(), ev.cameraName(), ev.personId(), ev.captureTsMs(), List.of(observation));
    }
}
