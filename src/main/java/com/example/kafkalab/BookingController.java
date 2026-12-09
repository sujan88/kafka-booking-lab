package com.example.kafkalab;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.web.bind.annotation.*;

@RestController
public class BookingController {

  private final BookingEventProducer producer;
  private final FakePmsClient pms;
  private final PointsRepository points;
  private final Map<String, AtomicLong> versions = new ConcurrentHashMap<>();

  public BookingController(BookingEventProducer producer, FakePmsClient pms, PointsRepository points) {
    this.producer = producer;
    this.pms = pms;
    this.points = points;
  }

  /** POST /bookings/B1/CONFIRMED?guestId=G1   (types: CONFIRMED, MODIFIED, CANCELLED, or BOGUS to test the DLT) */
  @PostMapping("/bookings/{bookingId}/{type}")
  public Map<String, Object> send(@PathVariable String bookingId, @PathVariable String type,
                                  @RequestParam(defaultValue = "G1") String guestId) {
    long version = versions.computeIfAbsent(bookingId, k -> new AtomicLong()).incrementAndGet();
    var event = new BookingEvent(UUID.randomUUID().toString(), bookingId, guestId,
        type.toUpperCase(), version, 100, Instant.now());
    var md = producer.publish(event).join().getRecordMetadata();
    return Map.of("eventId", event.eventId(), "key", bookingId, "version", version,
        "partition", md.partition(), "offset", md.offset());
  }

  /** POST /bookings/resend-last  →  sends the same event (same eventId) again: a duplicate */
  @PostMapping("/bookings/resend-last")
  public Map<String, Object> resendLast() {
    var md = producer.resendLast().join().getRecordMetadata();
    return Map.of("partition", md.partition(), "offset", md.offset(), "note", "same eventId as before");
  }

  /** POST /admin/pms/down/true  or  /admin/pms/down/false  →  simulate the hotel PMS being down */
  @PostMapping("/admin/pms/down/{down}")
  public Map<String, Object> pmsDown(@PathVariable boolean down) {
    pms.setDown(down);
    return Map.of("pmsDown", down);
  }

  /** GET /loyalty/G1/points  →  should stay correct even when events are duplicated */
  @GetMapping("/loyalty/{guestId}/points")
  public Map<String, Object> points(@PathVariable String guestId) {
    return Map.of("guestId", guestId, "points", points.totalFor(guestId));
  }
}
