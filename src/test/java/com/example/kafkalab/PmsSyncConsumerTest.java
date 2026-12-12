package com.example.kafkalab;

import com.example.kafkalab.messaging.BookingEvent;
import com.example.kafkalab.pms.FakePmsClient;
import com.example.kafkalab.pms.PmsSyncConsumer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Instant;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class PmsSyncConsumerTest {

    FakePmsClient pms = mock(FakePmsClient.class);
    KafkaTemplate<String, BookingEvent> kafka = mock(KafkaTemplate.class);
    PmsSyncConsumer consumer = new PmsSyncConsumer(pms, kafka, new SimpleMeterRegistry());


    @Test
    void outOfOrderEventsAreAppliedInVersionOrder() {
        BookingEvent v1 = event("B-ord", 1, "CONFIRMED");
        BookingEvent v2 = event("B-ord", 2, "MODIFIED");

        consumer.onEvent(v2, "booking-events", 0, 10);   // arrives first → parked
        verify(pms, never()).send(any());                // nothing applied yet

        consumer.onEvent(v1, "booking-events", 0, 11);   // fills the gap → v1, then drains v2

        InOrder order = inOrder(pms);
        order.verify(pms).send(v1);
        order.verify(pms).send(v2);
    }

    @Test
    void staleEventIsSkipped() {
        BookingEvent v1 = event("B-stale", 1, "CONFIRMED");
        BookingEvent v2 = event("B-stale", 2, "MODIFIED");

        consumer.onEvent(v1, "booking-events", 0, 1);
        consumer.onEvent(v2, "booking-events", 0, 2);
        consumer.onEvent(v1, "booking-events", 0, 3);   // old version again (e.g. redelivered)

        verify(pms, times(1)).send(v1);                 // applied only once
    }

    @Test
    void drainFailureRepublishesParkedEvent() {
        BookingEvent v1 = event("B-drain", 1, "CONFIRMED");
        BookingEvent v2 = event("B-drain", 2, "MODIFIED");
        doThrow(new FakePmsClient.PmsUnavailableException("down")).when(pms).send(v2);

        consumer.onEvent(v2, "booking-events", 0, 1);   // parked
        consumer.onEvent(v1, "booking-events", 0, 2);   // v1 applied, drain of v2 fails

        verify(pms).send(v1);
        verify(kafka).send("booking-events", "B-drain", v2);   // handed back to Kafka for retry
    }


    private BookingEvent event(String id, long version, String type) {
        return new BookingEvent(UUID.randomUUID().toString(), id, "G1", type, version, 100, Instant.now());
    }
}
