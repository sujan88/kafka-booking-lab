package com.example.kafkalab.pms;

import com.example.kafkalab.messaging.BookingEvent;

import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Stands in for a hotel PMS API. You can switch it "down" to watch retries and the DLT. */
@Component
public class FakePmsClient {

  private static final Logger log = LoggerFactory.getLogger(FakePmsClient.class);
  private static final Set<String> VALID = Set.of("CONFIRMED", "MODIFIED", "CANCELLED");

  private final AtomicBoolean down = new AtomicBoolean(false);

  public void setDown(boolean value) {
    down.set(value);
    log.warn("PMS is now {}", value ? "DOWN" : "UP");
  }

  public boolean isDown() {
    return down.get();
  }

  public void send(BookingEvent e) {
    if (!VALID.contains(e.type())) {
      throw new InvalidBookingException("Unknown event type: " + e.type()); // bad data: never retry
    }
    if (down.get()) {
      throw new PmsUnavailableException("PMS is down");                    // temporary: retry later
    }
    log.info("PMS    applied {} {} v{}", e.bookingId(), e.type(), e.version());
  }

  public static class PmsUnavailableException extends RuntimeException {
    public PmsUnavailableException(String m) { super(m); }
  }

  public static class InvalidBookingException extends RuntimeException {
    public InvalidBookingException(String m) { super(m); }
  }
}
