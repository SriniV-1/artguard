package com.artguard.gateway.incident;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface IncidentRepository extends JpaRepository<Incident, Long> {

    Optional<Incident> findFirstByCameraIdAndLabelAndStatusAndUpdatedAtBetweenOrderByUpdatedAtDescIdDesc(
            String cameraId, String label, Incident.Status status, Instant earliest, Instant latest);

    List<Incident> findTop50ByOrderByOpenedAtDesc();

    List<Incident> findByStatusOrderByOpenedAtDesc(Incident.Status status);
}
