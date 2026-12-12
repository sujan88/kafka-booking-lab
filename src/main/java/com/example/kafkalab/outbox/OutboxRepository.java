package com.example.kafkalab.outbox;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {

    List<OutboxEvent> findTop100ByStatusOrderByIdAsc(OutboxStatus status);

    Optional<OutboxEvent> findTopByMessageKeyOrderByIdDesc(String key);

    long countByStatus(OutboxStatus status);          // for the outbox.pending / outbox.failed gauges
}
