package com.example.kafkalab.loyalty;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;

@Entity
public class PointsEntry {

  @Id
  @GeneratedValue
  private Long id;
  private String guestId;
  private String bookingId;
  private int points;

  protected PointsEntry() {
  }

  public PointsEntry(String guestId, String bookingId, int points) {
    this.guestId = guestId;
    this.bookingId = bookingId;
    this.points = points;
  }

  public Long getId() {
    return id;
  }

  public String getGuestId() {
    return guestId;
  }

  public String getBookingId() {
    return bookingId;
  }

  public int getPoints() {
    return points;
  }
}
