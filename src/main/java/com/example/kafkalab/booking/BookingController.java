package com.example.kafkalab.booking;

import com.example.kafkalab.loyalty.PointsRepository;
import com.example.kafkalab.messaging.BookingEvent;
import com.example.kafkalab.messaging.BookingEventProducer;
import com.example.kafkalab.pms.DltReplayer;
import com.example.kafkalab.pms.FakePmsClient;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.time.YearMonth;
import java.time.format.DateTimeParseException;
import java.util.Map;

@RestController
public class BookingController {

  private final BookingEventProducer producer;
  private final FakePmsClient pms;
  private final PointsRepository points;

  private final BookingService bookingService;
  private final DltReplayer dltReplayer;

  public BookingController(BookingEventProducer producer, FakePmsClient pms, PointsRepository points,
                           BookingService bookingService, DltReplayer dltReplayer) {
    this.producer = producer;
    this.pms = pms;
    this.points = points;
    this.bookingService = bookingService;
    this.dltReplayer = dltReplayer;
  }

  /** POST /bookings/B1/CONFIRMED?guestId=G1   (types: CONFIRMED, MODIFIED, CANCELLED, or BOGUS to test the DLT) */
  @PostMapping("/bookings/{bookingId}/{type}")
  public Map<String, Object> send(@PathVariable String bookingId, @PathVariable String type,
                                  @RequestParam(defaultValue = "G1") String guestId) {



      BookingEvent event = bookingService.record(bookingId, type, guestId);
      return Map.of(
              "eventId", event.eventId(),
              "bookingId", bookingId,
              "version", event.version(),
              "status", "PENDING",
              "Points",event.points(),
              "buildLabel", "lab4-v6");  // Kafka is the relay's job now

  }
    @GetMapping("/guests/{guestId}/bookings/{bookingId}")
  public BookingInfo retrieveStatus(@PathVariable String bookingId,@PathVariable String guestId) {
     return bookingService.retriveStatus(bookingId, guestId);
  }

  /** GET /guests/G1/bookings?month=2026-12 */
  @GetMapping("/guests/{guestId}/bookings")
  public java.util.List<BookingSummary> bookingsForMonth(
          @PathVariable String guestId,
          @RequestParam String month) {

    try {
        YearMonth monthValue = YearMonth.parse(month);

        return bookingService.bookingsForMonth(guestId, monthValue);

    } catch (DateTimeParseException e) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "month must be YYYY-MM");
    }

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

  /** POST /admin/dlt/replay  →  once PMS is back: resend transient DLT failures to booking-events, then stop */
  @PostMapping("/admin/dlt/replay")
  public Map<String, Object> replayDlt() {
    return Map.of("replay", dltReplayer.start());
  }

  /** GET /loyalty/G1/points  →  should stay correct even when events are duplicated */
  @GetMapping("/loyalty/{guestId}/points")
  public Map<String, Object> points(@PathVariable String guestId) {
    return Map.of("guestId", guestId, "points", points.totalFor(guestId));
  }
}
