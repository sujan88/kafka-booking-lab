package com.example.kafkalab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling // gives @RetryableTopic a task scheduler for delayed retries
public class KafkaBookingLabApplication {
  public static void main(String[] args) {
    SpringApplication.run(KafkaBookingLabApplication.class, args);
  }
}
