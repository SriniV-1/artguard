package com.artguard.gateway.inference;

import com.artguard.gateway.config.ArtGuardProperties;
import com.artguard.gateway.incident.IncidentService;
import com.artguard.gateway.incident.IncidentService.Observation;
import java.util.ArrayList;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Finish inference and persistence before the record can be acknowledged. */
@Component
@ConditionalOnProperty(name = "artguard.mode", havingValue = "camera")
public class FrameConsumer {

    private final InferenceClient inference;
    private final IncidentService incidents;
    private final Set<String> alertLabels;
    private final Set<String> rareLabels;
    private final float threshold;
    private final float rareThreshold;

    public FrameConsumer(InferenceClient inference, IncidentService incidents, ArtGuardProperties props) {
        this.inference = inference;
        this.incidents = incidents;
        this.alertLabels = Set.copyOf(props.alerting().alertLabels());
        this.rareLabels = props.alerting().rareLabels() == null ? Set.of() : Set.copyOf(props.alerting().rareLabels());
        this.threshold = props.alerting().threshold();
        this.rareThreshold = props.alerting().rareThreshold();
    }

    @KafkaListener(topics = "${artguard.kafka.frames-topic}")
    public void onFrame(ConsumerRecord<String, byte[]> rec) {
        String cameraId = rec.key();
        long frameId = Long.parseLong(header(rec, "frameId"));
        long captureTs = Long.parseLong(header(rec, "captureTs"));
        String cameraName = rec.headers().lastHeader("cameraName") == null ? cameraId : header(rec, "cameraName");
        var response = inference.detect(cameraId, frameId, captureTs, rec.value());
        var observations = new ArrayList<Observation>();
        for (var detection : response.getDetectionsList()) {
            String label = detection.getLabel();
            if (!alertLabels.contains(label)) continue;
            float required = rareLabels.contains(label) ? rareThreshold : threshold;
            if (detection.getConfidence() >= required) {
                observations.add(new Observation(label, detection.getConfidence(),
                        detection.getX(), detection.getY(), detection.getWidth(), detection.getHeight()));
            }
        }
        incidents.process(rec, cameraId, cameraName, frameId, captureTs, observations);
    }

    private static String header(ConsumerRecord<?, ?> rec, String key) {
        Header h = rec.headers().lastHeader(key);
        if (h == null || h.value() == null) throw new IllegalArgumentException("Missing " + key);
        return new String(h.value(), StandardCharsets.UTF_8);
    }
}
