package com.example.kafkalab.messaging;

import com.example.kafkalab.config.KafkaTopicConfig;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

@Service
public class BookingEventProducer {

  private static final Logger log = LoggerFactory.getLogger(BookingEventProducer.class);

  private final KafkaTemplate<String, BookingEvent> kafka;
  private final AtomicReference<BookingEvent> last = new AtomicReference<>();

  public BookingEventProducer(KafkaTemplate<String, BookingEvent> kafka) {
    this.kafka = kafka;
  }

  public CompletableFuture<SendResult<String, BookingEvent>> publish(BookingEvent event) {
    last.set(event);
    // KEY = bookingId  →  same booking always lands on the same partition  →  ordered
    return kafka.send(KafkaTopicConfig.BOOKING_EVENTS, event.bookingId(), event)
        .whenComplete((result, ex) -> {
          if (ex != null) {
            log.error("SEND FAILED {} {}", event.bookingId(), event.type(), ex);
          } else {
            var md = result.getRecordMetadata();
            log.info("SENT   key={} type={} v{} → partition={} offset={}",
                event.bookingId(), event.type(), event.version(), md.partition(), md.offset());
          }
        });
  }

  /** Re-sends the last event with the SAME eventId, to prove consumers are idempotent. */
  public CompletableFuture<SendResult<String, BookingEvent>> resendLast() {
    BookingEvent e = last.get();
    if (e == null) throw new IllegalStateException("Nothing sent yet");
    return publish(e);
  }
}
