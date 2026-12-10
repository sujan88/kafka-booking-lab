package com.example.kafkalab.loyalty;

import com.example.kafkalab.config.KafkaTopicConfig;
import com.example.kafkalab.messaging.BookingEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Consumer group "loyalty": a DIFFERENT group, so it receives every event too,
 * independently of pms-sync.
 *
 * Idempotent: Kafka delivers at-least-once, so the same event can arrive twice
 * (rebalance, crash before commit, a resend). We record each eventId and skip repeats.
 */
@Component
public class LoyaltyConsumer {

  private static final Logger log = LoggerFactory.getLogger(LoyaltyConsumer.class);

  private final ProcessedEventRepository processed;
  private final PointsRepository points;

  public LoyaltyConsumer(ProcessedEventRepository processed, PointsRepository points) {
    this.processed = processed;
    this.points = points;
  }

  @KafkaListener(topics = KafkaTopicConfig.BOOKING_EVENTS, groupId = "loyalty")
  @Transactional
  public void onEvent(BookingEvent e, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
    if (processed.existsById(e.eventId())) {
      log.warn("LOYALTY duplicate {} ignored (p{})", e.eventId(), partition);
      return;
    }
    processed.save(new ProcessedEvent(e.eventId()));       // dedupe row ...
    if ("CONFIRMED".equals(e.type())) {
      points.save(new PointsEntry(e.guestId(), e.bookingId(), e.points())); // ... and effect, same tx
      log.info("LOYALTY +{} points for {} ({})", e.points(), e.guestId(), e.bookingId());
    }
  }
}
