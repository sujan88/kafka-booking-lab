package com.example.kafkalab.outbox;

import com.example.kafkalab.messaging.BookingEvent;
import com.example.kafkalab.messaging.BookingEventProducer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.TimeUnit;

@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository outbox;
    private final ObjectMapper mapper;
    private final BookingEventProducer producer;

    public OutboxRelay(OutboxRepository outbox,  ObjectMapper mapper,
                       BookingEventProducer producer, MeterRegistry registry) {
        this.outbox = outbox;
        this.mapper = mapper;
        this.producer = producer;

        // Backlog: rows waiting to reach Kafka. Should hover near 0; a climbing value = relay or Kafka stuck.
        Gauge.builder("outbox.pending", outbox, r -> r.countByStatus(OutboxStatus.PENDING))
             .description("Outbox rows not yet sent to Kafka")
             .register(registry);
        // Rows set aside because their JSON can't be read: needs a human.
        Gauge.builder("outbox.failed", outbox, r -> r.countByStatus(OutboxStatus.FAILED))
             .description("Outbox rows that could not be sent (bad payload)")
             .register(registry);
    }

    @Scheduled(fixedDelay = 500)
    @Transactional
    public void relay() {
        for (OutboxEvent row : outbox.findTop100ByStatusOrderByIdAsc(OutboxStatus.PENDING)) {
            try {
                BookingEvent event = mapper.readValue(row.getPayload(), BookingEvent.class);

                var md = producer.publish(event).get(30, TimeUnit.SECONDS).getRecordMetadata();
                row.markSent();

                log.info("RELAY  sent outbox #{} {} → p{} @{}", row.getId(), row.getMessageKey(), md.partition(), md.offset());

            } catch (JsonProcessingException e) {          // bad row: will never work → park it, continue
                row.markFailed();
                log.error("RELAY  outbox #{} unreadable, FAILED: {}", row.getId(), e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                row.recordFailure();
                log.warn("RELAY  outbox #{} failed (attempt {}): {}", row.getId(), row.getAttempts(), e.getMessage());
                break;                                   // keep order: don't send later rows
            }
        }
    }
}
