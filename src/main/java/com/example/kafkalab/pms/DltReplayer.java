package com.example.kafkalab.pms;

import com.example.kafkalab.config.KafkaTopicConfig;
import com.example.kafkalab.messaging.BookingEvent;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.event.ListenerContainerIdleEvent;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

/**
 * Replays the pms-sync DLT once the PMS is back.
 *
 * - Off by default; started by POST /admin/dlt/replay (refused while the PMS is down,
 *   otherwise the replayed events would just fail and land in the DLT again).
 * - Own consumer group "dlt-replay": its committed offsets remember what was already replayed,
 *   so pressing the button twice never resends the same record.
 * - Replays only TRANSIENT failures (PMS unavailable). Bad data stays in the DLT for a human.
 * - Republishes with the same key and value (same eventId), so idempotent consumers
 *   (loyalty dedupe, PMS version check) ignore anything they already processed.
 * - Stops itself when it has caught up (no records for idle-event-interval).
 */
@Component
public class DltReplayer {

  static final String DLT_LISTENER_ID = "dlt-replay";
  private static final String REPLAYABLE = FakePmsClient.PmsUnavailableException.class.getName();
  private static final Logger log = LoggerFactory.getLogger(DltReplayer.class);

  private final KafkaTemplate<String, BookingEvent> kafka;
  private final KafkaListenerEndpointRegistry listeners;
  private final FakePmsClient pms;
  private final Counter replayed;
  private final Counter skipped;

  public DltReplayer(KafkaTemplate<String, BookingEvent> kafka, KafkaListenerEndpointRegistry listeners,
                     FakePmsClient pms, MeterRegistry registry) {
    this.kafka = kafka;
    this.listeners = listeners;
    this.pms = pms;
    this.replayed = Counter.builder("booking.dlt.replayed").tag("result", "replayed").register(registry);
    this.skipped = Counter.builder("booking.dlt.replayed").tag("result", "skipped").register(registry);
  }

  /** Start one replay run. Returns what happened, for the admin endpoint. */
  public String start() {
    if (pms.isDown()) {
      return "refused: PMS is still down";
    }
    MessageListenerContainer container = listeners.getListenerContainer(DLT_LISTENER_ID);
    if (container.isRunning()) {
      return "already running";
    }
    container.start();
    log.info("REPLAY started");
    return "started";
  }

  @KafkaListener(
          id = DLT_LISTENER_ID,
          topics = KafkaTopicConfig.DLT_EVENTS,
          groupId = "dlt-replay",
          autoStartup = "false")
  public void replay(ConsumerRecord<String, BookingEvent> rec) throws Exception {
    // Read the DLT headers straight from the Kafka record (raw bytes), not via @Header:
    // Spring's header mapper/converter doesn't reliably turn these byte[] headers into Strings.
    // With @RetryableTopic the recorded exception is usually Spring's wrapper; the real one is the cause.
    String causeFqcn = header(rec, KafkaHeaders.EXCEPTION_CAUSE_FQCN);
    String fqcn = header(rec, KafkaHeaders.EXCEPTION_FQCN);
    String reason = causeFqcn != null ? causeFqcn : fqcn;

    if (reason == null) {   // show what IS there, so we can see why
      log.warn("REPLAY no exception header on {} p{} @{}; headers: {}", rec.key(), rec.partition(), rec.offset(),
          Arrays.stream(rec.headers().toArray()).map(Header::key).toList());
    }

    if (!REPLAYABLE.equals(reason)) {
      skipped.increment();
      log.warn("REPLAY skip {} p{} @{} ({})", rec.key(), rec.partition(), rec.offset(), reason);
      return;
    }

    // same key → same partition → per-booking order kept; wait for the ack before committing the DLT offset
    kafka.send(KafkaTopicConfig.BOOKING_EVENTS, rec.key(), rec.value()).get(30, TimeUnit.SECONDS);
    replayed.increment();
    log.info("REPLAY sent {} v{} back to {}", rec.key(), rec.value().version(), KafkaTopicConfig.BOOKING_EVENTS);
  }

  private static String header(ConsumerRecord<?, ?> rec, String name) {
    Header h = rec.headers().lastHeader(name);
    return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
  }

  /** Caught up: no DLT records for a while → stop, so a new outage can't create a replay loop. */
  @EventListener(condition = "event.listenerId.startsWith('" + DLT_LISTENER_ID + "')")
  public void onIdle(ListenerContainerIdleEvent event) {
    MessageListenerContainer container = listeners.getListenerContainer(DLT_LISTENER_ID);
    if (container != null && container.isRunning()) {
      // stop from another thread: this event runs on the consumer thread being stopped
      CompletableFuture.runAsync(() -> {
        container.stop();
        log.info("REPLAY finished (caught up)");
      });
    }
  }
}
