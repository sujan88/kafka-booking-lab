package com.example.kafkalab;

import com.example.kafkalab.loyalty.PointsRepository;
import com.example.kafkalab.messaging.BookingEvent;
import com.example.kafkalab.messaging.BookingEventProducer;
import com.example.kafkalab.pms.PmsSyncConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/** Starts a real Kafka in Docker for the test, then throws it away. Needs Docker running. */
@SpringBootTest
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
}
