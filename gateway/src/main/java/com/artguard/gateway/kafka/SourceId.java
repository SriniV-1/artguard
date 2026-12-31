package com.artguard.gateway.kafka;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;

/** Allocate once at capture. Keep the header when republishing a record. */
public final class SourceId {
    private static final String HEADER = "sourceId";

    private SourceId() {}

    public static void attach(ProducerRecord<String, byte[]> record, UUID id) {
        record.headers().add(HEADER, id.toString().getBytes(StandardCharsets.UTF_8));
    }

    public static String of(ConsumerRecord<?, ?> record) {
        var header = record.headers().lastHeader(HEADER);
        if (header != null && header.value() != null) {
            String id = new String(header.value(), StandardCharsets.UTF_8);
            try {
                UUID uuid = UUID.fromString(id);
                if (uuid.toString().equals(id)) return id;
            } catch (IllegalArgumentException ignored) {
                // Legacy or malformed headers still need a stable recovery key.
            }
        }
        return "kafka:" + record.topic() + ":" + record.partition() + ":" + record.offset();
    }
}
