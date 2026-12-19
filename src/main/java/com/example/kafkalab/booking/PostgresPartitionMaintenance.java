package com.example.kafkalab.booking;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Creates upcoming monthly partitions while the app keeps running (startup SQL alone only covers
 * last, this and next month). The SQL function takes a transaction-scoped advisory lock, so only
 * one application instance runs the DDL; the others skip.
 */
@Component
@Profile("postgres")
@ConditionalOnProperty(name = "booking.partitions.enabled", havingValue = "true", matchIfMissing = true)
public class PostgresPartitionMaintenance {
    private static final Logger log = LoggerFactory.getLogger(PostgresPartitionMaintenance.class);
    private final JdbcTemplate jdbc;
    private final int monthsAhead;

    public PostgresPartitionMaintenance(JdbcTemplate jdbc,
            @Value("${booking.partitions.months-ahead:3}") int monthsAhead) {
        if (monthsAhead < 0 || monthsAhead > 12) {
            throw new IllegalArgumentException("booking.partitions.months-ahead must be between 0 and 12");
        }
        this.jdbc = jdbc;
        this.monthsAhead = monthsAhead;
    }

    @EventListener(ApplicationReadyEvent.class)
    @Scheduled(cron = "${booking.partitions.cron:0 0 2 * * *}", zone = "UTC")
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public void maintain() {
        try {
            Boolean ran = jdbc.queryForObject("SELECT maintain_booking_partitions(?)", Boolean.class, monthsAhead);
            if (Boolean.TRUE.equals(ran)) {
                log.info("PostgreSQL booking partitions ensured through {} months ahead (UTC)", monthsAhead);
            } else {
                log.info("PostgreSQL partition maintenance already running on another instance; skipped");
            }
        } catch (DataAccessException e) {
            log.error("PostgreSQL booking partition maintenance failed; next scheduled run will retry", e);
        }
    }
}
