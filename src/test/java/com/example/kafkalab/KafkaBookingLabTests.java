package com.example.kafkalab;

import com.example.kafkalab.loyalty.PointsRepository;
import com.example.kafkalab.messaging.BookingEvent;
import com.example.kafkalab.messaging.BookingEventProducer;
import com.example.kafkalab.outbox.OutboxEvent;
import com.example.kafkalab.outbox.OutboxRepository;
import com.example.kafkalab.outbox.OutboxStatus;
import com.example.kafkalab.pms.PmsSyncConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/** Starts a real Kafka in Docker for the test, then throws it away. Needs Docker running. */
@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class KafkaBookingLabTests {

  @Container
  static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.8.0");

  @DynamicPropertySource
  static void kafkaProps(DynamicPropertyRegistry registry) {
    registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
  }

  @Autowired BookingEventProducer producer;
  @Autowired PointsRepository points;
  @Autowired PmsSyncConsumer pmsConsumer;
  @Autowired MockMvc mvc;
  @Autowired OutboxRepository outbox;

  @Test
  void duplicateEventAwardsPointsOnlyOnce() {
    var event = new BookingEvent(UUID.randomUUID().toString(), "B-dup", "G-dup",
        "CONFIRMED", 1, 100, Instant.now());

    producer.publish(event).join();
    producer.publish(event).join();          // same eventId: a duplicate

    await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
        assertThat(points.totalFor("G-dup")).isEqualTo(100));
    // give the duplicate time to arrive, then check it was ignored
    await().pollDelay(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
        assertThat(points.totalFor("G-dup")).isEqualTo(100));
  }

  @Test
  void badDataGoesStraightToDeadLetterTopic() {
    int before = pmsConsumer.deadLetterCount();
    var bad = new BookingEvent(UUID.randomUUID().toString(), "B-bad", "G1",
        "BOGUS", 1, 0, Instant.now());

    producer.publish(bad).join();

    await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
        assertThat(pmsConsumer.deadLetterCount()).isEqualTo(before + 1));
  }

  // ---------- Session 6.1: the real flow, through HTTP → DB → outbox → relay → Kafka ----------

  /** POST → booking + outbox row (PENDING) → relay sends it (SENT) → loyalty consumer awards points. */
  @Test
  void postGoesThroughOutboxAndRelayToConsumers() throws Exception {
    mvc.perform(post("/bookings/B-flow/CONFIRMED").param("guestId", "G-flow"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.status").value("PENDING"))
        .andExpect(jsonPath("$.version").value(1));

    // the relay runs every 500 ms: wait until it has sent the row
    await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
        assertThat(outbox.findTopByMessageKeyOrderByIdDesc("B-flow"))
            .map(OutboxEvent::getStatus)
            .contains(OutboxStatus.SENT));

    // and the loyalty consumer has read it from Kafka
    await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
        assertThat(points.totalFor("G-flow")).isEqualTo(100));
  }

  /** Another guest can't change someone else's booking, and the failed request leaves nothing behind. */
  @Test
  void wrongGuestGets404AndBookingIsUnchanged() throws Exception {
    mvc.perform(post("/bookings/B-own/CONFIRMED")
                    .param("guestId", "G-owner"))
        .andExpect(status().isOk());

    mvc.perform(post("/bookings/B-own/MODIFIED")
                    .param("guestId", "G-other"))
        .andExpect(status().isNotFound());

    // the transaction rolled back: still version 1, still CONFIRMED
    mvc.perform(get("/guests/G-owner/bookings/B-own"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.version").value(1))
        .andExpect(jsonPath("$.status").value("CONFIRMED"));
  }

  /** Lower-case types are accepted and stored upper-case; unknown types get 400. */
  @Test
  void typeIsNormalisedAndValidated() throws Exception {
    mvc.perform(post("/bookings/B-type/confirmed")
                    .param("guestId", "G-type"))
        .andExpect(status().isOk());

    mvc.perform(get("/guests/G-type/bookings/B-type"))
        .andExpect(jsonPath("$.status").value("CONFIRMED"));

    mvc.perform(post("/bookings/B-type/hello")
                    .param("guestId", "G-type"))
        .andExpect(status().isBadRequest());
  }
  @Test
  void monthlyEndpointIncludesCreationTimeAndRejectsInvalidMonth() throws Exception {
    mvc.perform(post("/bookings/B-month/CONFIRMED").param("guestId", "G-month"))
        .andExpect(status().isOk());
    String month = java.time.YearMonth.now(java.time.ZoneOffset.UTC).toString();
    mvc.perform(get("/guests/G-month/bookings").param("month", month))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].bookingId").value("B-month"))
        .andExpect(jsonPath("$[0].createdAt").exists());
    mvc.perform(get("/guests/G-month/bookings").param("month", "2026-13"))
        .andExpect(status().isBadRequest());
  }

}
