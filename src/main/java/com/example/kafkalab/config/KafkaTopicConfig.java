package com.example.kafkalab.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

  public static final String BOOKING_EVENTS = "booking-events";
  public static final String DLT_EVENTS  = "booking-events-dlt";
  /** Spring creates the topic on startup if it does not exist. */
  @Bean
  public NewTopic bookingEvents() {
    return TopicBuilder.name(BOOKING_EVENTS)
        .partitions(3)   // try changing this and watch how keys spread
        .replicas(1)     // 1 broker locally; production would use 3
        .build();
  }
}
