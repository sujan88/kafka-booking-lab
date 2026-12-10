package com.example.kafkalab.loyalty;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import java.time.Instant;

/** One row per event already handled. The primary key makes a second insert impossible. */
@Entity
public class ProcessedEvent {

  @Id
  private String eventId;
  private Instant processedAt;

  protected ProcessedEvent() {
  }

  public ProcessedEvent(String eventId) {
    this.eventId = eventId;
    this.processedAt = Instant.now();
  }

  public String getEventId() {
    return eventId;
  }

  public Instant getProcessedAt() {
    return processedAt;
  }
}
