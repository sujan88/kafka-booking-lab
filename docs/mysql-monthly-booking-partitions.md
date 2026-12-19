# Monthly bookings with MySQL in IntelliJ IDEA

Use the same booking API and Java `createdAt` field with MySQL 8.4. Select exactly one database profile: `mysql`, `postgres`, or no profile for H2. Each database has separate data; this change does not migrate existing H2/PostgreSQL bookings.

## 1. Start Docker services

From the project directory in IntelliJ's Terminal:

```bash
docker compose --profile mysql up -d
```

This starts Kafka, Kafka UI, and MySQL on localhost port **3307**. MySQL has its own persistent `booking-mysql` volume. The credentials below are local learning defaults.

## 2. Run in IntelliJ

Reload the Maven project to download MySQL Connector/J. Open **Run → Edit Configurations** and select `KafkaBookingLabApplication`:

| Setting | Value |
|---|---|
| Main class | `com.example.kafkalab.KafkaBookingLabApplication` |
| JRE | Java 17 |
| Program arguments | `--spring.profiles.active=mysql` |

Use **Modify options → Program arguments** if the field is hidden. Replace any old `--spring.profiles.active=postgres` argument. Do not enable both database profiles. Stop the previously running application to free port 8080, then Run. The log should show the `mysql` profile.

Terminal alternative:

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=mysql
```

## 3. Browser console

The MySQL learning profile enables the H2 Console as a JDBC browser. Open http://localhost:8080/h2-console and enter:

| Field | Value |
|---|---|
| Driver Class | `com.mysql.cj.jdbc.Driver` |
| JDBC URL | `jdbc:mysql://localhost:3307/booking_lab?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&preserveInstants=true&allowPublicKeyRetrieval=true&useSSL=false` |
| User | `lab` |
| Password | `lab` |

The console is just an interface: this connection uses MySQL, not the H2 database. TLS-disabled/public-key-retrieval settings are for this local Docker lab only. IntelliJ's Database tool can use the same host, port, database and credentials.

## 4. Create a booking

```bash
curl -X POST 'http://localhost:8080/bookings/MYSQL-1/CONFIRMED?guestId=G1'
curl 'http://localhost:8080/guests/G1/bookings/MYSQL-1'
```

Use the UTC creation month from the response in the monthly endpoint, for example:

```bash
curl 'http://localhost:8080/guests/G1/bookings?month=2026-12'
```

```mermaid
flowchart TD
  API[Spring Boot booking API] --> B[INSERT into booking]
  B --> DB[MySQL RANGE COLUMNS created_at]
  DB --> D[p202612: December]
  DB --> J[p202701: January]
  B --> O[Outbox row: same transaction]
```

## 5. Inspect partitions

In the console:

```sql
SELECT * FROM booking;

SELECT PARTITION_NAME, PARTITION_DESCRIPTION
FROM information_schema.PARTITIONS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'booking'
ORDER BY PARTITION_ORDINAL_POSITION;
```

On the first startup, the database creates monthly partitions for the previous UTC month, current month, and next three months. Names use `pYYYYMM`. Unlike PostgreSQL, they are not standalone tables:

```sql
-- Example, provided p202612 appears in the partition list:
SELECT * FROM booking PARTITION (p202612);

EXPLAIN SELECT * FROM booking
WHERE created_at >= '2026-12-01 00:00:00'
  AND created_at <  '2027-01-01 00:00:00';
```

The `partitions` column in EXPLAIN should list only `p202612`. Normal application queries still use the parent `booking` table and date bounds.

**Historical catch-all:** `p_history` contains timestamps earlier than the first monthly partition established when this database was initialized. It is deliberately named as a catch-all, not as a month. Historical imports before that boundary will not have monthly separation. Monthly boundaries and this history cutoff persist across restarts. Future dates beyond the highest partition fail; there is no future catch-all.

## 6. Automatic Spring job and stored procedure

`MySqlPartitionMaintenance` is active only with the `mysql` profile. It runs on `ApplicationReadyEvent` and daily at **02:00 UTC** with `@Scheduled`. Existing application scheduling is already enabled.

```sql
CALL maintain_booking_partitions(3);
```

The stored procedure calculates the target month using MySQL `UTC_DATE()`, acquires a database-specific `GET_LOCK`, and calls `ensure_booking_month` to add each missing partition. It releases the lock on success and SQL exceptions. Calls from competing application instances on the same MySQL server fail immediately while the lock is held; the Spring job logs failures and retries at its next scheduled execution. The job suspends any Spring transaction because MySQL DDL implicitly commits.

Three months ahead means current month plus three, inclusive: December 2026 gets monthly partitions through March 2027. Repeated runs preserve data and do not recreate existing partitions. SQL initialization also calls this wrapper with 3 before startup completes.

```yaml
booking:
  partitions:
    enabled: true
    months-ahead: 3
    cron: "0 0 2 * * *"
```

The horizon is limited to 0–12. Change the cron to `"0 * * * * *"` for an every-minute local demonstration and restart. The zone remains UTC. Observe success/failure in application logs and inspect `information_schema.PARTITIONS` to see coverage. `enabled: false` disables the Spring component; SQL initialization still ensures three months ahead.

The new wrapper installs on existing lab databases when the application restarts. Existing procedures use `IF NOT EXISTS`; future edits to their bodies require explicit migration. The lower-level `CALL ensure_booking_month('2027-06-01')` remains available for a fixed target but bypasses the wrapper lock; use it only with other maintenance stopped. The job does not delete old partitions or split `p_history`. If maintenance remains unavailable until the horizon is exhausted, future inserts fail. Monitor maintenance error logs.

## What changed

- `pom.xml`: MySQL JDBC driver and MySQL Testcontainers module.
- `docker-compose.yml`: isolated MySQL service/profile/volume; localhost:3307.
- `application-mysql.yml`: JDBC credentials, UTC settings, SQL initialization and browser console.
- `db/partitioned-booking-mysql.sql`: partitioned `booking`, procedures and identity triggers.
- `MySqlPartitionMaintenance`: startup and daily partition maintenance outside booking transactions.
- `MySqlBookingPartitionTest`: real MySQL checks for routing, pruning, JPA/outbox behavior, uniqueness and missing partitions.

The Java entities and API are shared with the PostgreSQL lesson. `created_at` is `DATETIME(6)` stored/interpreted as UTC. `(booking_id, created_at)` remains the primary key. A separate `booking_identity` registry prevents duplicate booking IDs across months, and updates cannot change booking identity or creation time. Both tables use a case-sensitive collation. Existing outbox and loyalty tables are created by Hibernate `update`, as in the PostgreSQL learning profile.

This SQL initializes a fresh MySQL schema. It does not convert an existing unpartitioned booking table. `IF NOT EXISTS` also does not upgrade stored procedures/triggers after editing them: use an explicit migration for an existing database. Never remove the Docker volume unless you intend to erase its data.

## Tests

Docker and Java 17 are required:

```bash
mvn -Dtest=MySqlBookingPartitionTest test
```

If Maven chooses Java 25 on this Mac, use the installed Java 17 test runtime:

```bash
mvn -Djvm=/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home/bin/java test
```
