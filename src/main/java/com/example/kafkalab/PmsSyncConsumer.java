package com.example.kafkalab;

import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * Consumer group "pms-sync": sends every booking event to the hotel PMS.
 *
 * Non-blocking retries: if the PMS fails, the message moves to a retry topic and
 * is tried again after 2s, 4s, 8s. Meanwhile the main partition keeps flowing.
 * After 4 attempts (or at once for bad data) it lands in booking-events-dlt.
 */
@Component
public class PmsSyncConsumer {

  private static final Logger log = LoggerFactory.getLogger(PmsSyncConsumer.class);

  private final FakePmsClient pms;
  private final AtomicInteger deadLetters = new AtomicInteger();

  public PmsSyncConsumer(FakePmsClient pms) {
    this.pms = pms;
  }

  @RetryableTopic(
      attempts = "4",                                        // 1 try + 3 retries
      backoff = @Backoff(delay = 2000, multiplier = 2.0),    // 2s, 4s, 8s (short for the lab)
      exclude = FakePmsClient.InvalidBookingException.class, // bad data → straight to DLT
      dltTopicSuffix = "-dlt",
      numPartitions = "3",
      replicationFactor = "1")
  @KafkaListener(topics = KafkaTopicConfig.BOOKING_EVENTS, groupId = "pms-sync")
  public void onEvent(BookingEvent e,
                      @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                      @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                      @Header(KafkaHeaders.OFFSET) long offset) {
    log.info("PMS-SYNC got {} {} v{} from {} p{} @{}",
        e.bookingId(), e.type(), e.version(), topic, partition, offset);
    pms.send(e); // throws → Spring moves it to the next retry topic
  }

  @DltHandler
  public void onDeadLetter(BookingEvent e, @Header(name = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false) String error) {
    deadLetters.incrementAndGet();
    log.error("DLT    {} {} v{} parked: {}", e.bookingId(), e.type(), e.version(), error);
    // real system: save to a table, alert, and offer a "replay" button
  }

  public int deadLetterCount() {
    return deadLetters.get();
  }
}
