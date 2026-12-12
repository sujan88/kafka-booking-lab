package com.example.kafkalab.pms;

import com.example.kafkalab.config.KafkaTopicConfig;
import com.example.kafkalab.messaging.BookingEvent;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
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

  private final Map<String, Long> applied = new ConcurrentHashMap<>();
  private final Map<String, TreeMap<Long, BookingEvent>> parked = new ConcurrentHashMap<>();
  private final KafkaTemplate<String, BookingEvent> kafka;   // ← the producer

  private final Map<String, Object> locks = new ConcurrentHashMap<>();
  private final Counter dltCounter;                          // metric: booking.dlt{group=pms-sync}

  public PmsSyncConsumer(FakePmsClient pms, KafkaTemplate<String, BookingEvent> kafka, MeterRegistry registry) {
    this.pms = pms;
    this.kafka = kafka;
    this.dltCounter = Counter.builder("booking.dlt")
        .description("Events that failed all retries and landed in the DLT")
        .tag("group", "pms-sync")
        .register(registry);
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

      // one booking at a time (main + retry-topic threads); different bookings run in parallel
      synchronized (locks.computeIfAbsent(e.bookingId(), k -> new Object())) {
          applyInOrder(e);
      }
  }


  private void applyInOrder(BookingEvent e) {
      String id = e.bookingId();
      long last = applied.getOrDefault(id, 0L);

      // 1. Stale or duplicate: already applied this version (or a newer one)
      if (e.version() <= last) {
          log.warn("PMS    skip stale {} {} v{} (already at v{})", id, e.type(), e.version(), last);
          return;
      }

      // 2. Gap: an earlier version hasn't arrived yet (e.g. it's in a retry topic) → park it
      if (e.version() > last + 1) {
          parked.computeIfAbsent(id, k -> new TreeMap<>()).put(e.version(), e);
          log.warn("PMS    park {} {} v{} (waiting for v{})", id, e.type(), e.version(), last + 1);
          return;
      }


      // 3. Next in line: apply it. If send() throws, nothing is stored → the retry topic retries it
      pms.send(e);
      applied.put(id, e.version());


      // 4. Drain: apply any parked events that are now next in line
      TreeMap<Long, BookingEvent> waiting = parked.get(id);
      while (waiting != null && waiting.containsKey(applied.get(id) + 1)) {
          BookingEvent next = waiting.remove(applied.get(id) + 1);
          try {
              pms.send(next);
              applied.put(id, next.version());
              log.info("PMS    applied parked {} {} v{}", id, next.type(), next.version());
          } catch (RuntimeException ex) {
              log.warn("PMS    drain failed {} v{}, re-publishing", id, next.version());
              kafka.send("booking-events", id, next);   // same key → same partition → normal retry/DLT path
              break;                                    // stop draining; later versions stay parked until v2 is applied
          }
      }

      if (waiting != null && waiting.isEmpty()) {
          parked.remove(id);
      }
  }



  @DltHandler
  public void onDeadLetter(BookingEvent e, @Header(name = KafkaHeaders.EXCEPTION_MESSAGE, required = false) String error) {
    deadLetters.incrementAndGet();
    dltCounter.increment();                                  // alert on this: anything > 0 needs a human
    log.error("DLT    {} {} v{} parked: {}", e.bookingId(), e.type(), e.version(), error);
    // replay transient failures later with POST /admin/dlt/replay (see DltReplayer)
  }

  public int deadLetterCount() {
    return deadLetters.get();
  }
}
