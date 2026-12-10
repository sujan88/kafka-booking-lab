package com.example.kafkalab.loyalty;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface PointsRepository extends JpaRepository<PointsEntry, Long> {

  @Query("select coalesce(sum(p.points), 0) from PointsEntry p where p.guestId = :guestId")
  int totalFor(@Param("guestId") String guestId);
}
