package com.artguard.gateway;

import com.artguard.gateway.config.ArtGuardProperties;
import com.artguard.gateway.incident.IncidentService;
import com.artguard.gateway.inference.FrameConsumer;
import com.artguard.gateway.inference.InferenceClient;
import com.artguard.gateway.scene.TrackConsumer;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

class ListenerTest {
    private final IncidentService incidents = mock(IncidentService.class);

    @Test
    void inferenceFailureReachesKafkaBeforeListenerReturns() {
        var inference = mock(InferenceClient.class);
        var props = new ArtGuardProperties(null, null,
                new ArtGuardProperties.Alerting(.45f, List.of("person"), List.of(), .9f), null);
        var record = new ConsumerRecord<>("frames", 0, 1, "cam", new byte[]{1});
        record.headers().add("frameId", "7".getBytes()).add("captureTs", "123".getBytes());
        when(inference.detect("cam", 7, 123, record.value())).thenThrow(new IllegalStateException());
        assertThrows(IllegalStateException.class, () -> new FrameConsumer(inference, incidents, props).onFrame(record));
        verifyNoInteractions(incidents);
    }

    @Test
    void malformedTrackReachesKafkaBeforeListenerReturns() {
        var listener = new TrackConsumer(incidents, new ObjectMapper());
        var record = new ConsumerRecord<>("tracks", 0, 1, "cam", "{".getBytes());
        assertThrows(IOException.class, () -> listener.onTrack(record));
        verifyNoInteractions(incidents);
    }
}
