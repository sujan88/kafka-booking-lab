# Learning monthly database partitions

This lesson uses **one PostgreSQL database**. It is not sharding, and it is independent of Kafka topic partitions. H2 remains the default Kafka-only lab.

```mermaid
flowchart TD
  API[POST booking] --> Service[BookingService: createdAt assigned once in UTC]
  Service --> Parent[booking: logical parent table]
  Parent --> Jan[booking_2026_01]
  Parent --> Feb[booking_2026_02]
  Service --> Outbox[outbox_event: same transaction]
  Outbox --> Kafka[Kafka topic partitions: unchanged]
```

## What changed

- `Booking.createdAt` is an immutable `Instant`, assigned for new bookings. Updates reuse it. It is **creation month**, not stay/check-in month or event month.
- `BookingKey` is `(bookingId, createdAt)`, because PostgreSQL requires the partition column in the primary key. The repository now uses `BookingKey`; ID-only API lookups use `findByBookingId`.
- PostgreSQL has a `booking_identity` registry and trigger to keep booking IDs globally unique. A composite key alone would permit `B1` in two different months. The registry is in the same transaction as the booking, and intentionally reserves IDs even after deletion.
- The `postgres` profile initializes the partitioned parent via SQL. Hibernate `update` creates the remaining lab tables; it does not define the partition layout. This is a local learning setup, not a production migration strategy.
- `GET /guests/{guestId}/bookings?month=YYYY-MM` selects a half-open UTC range: start included, next month excluded. It returns booking status/version/creation time, not per-booking PMS delivery status. The existing single-booking GET also includes `createdAt`.
- API requests cannot override creation time. Historical examples below use SQL deliberately.

## Start the lab

Requires Docker and Java 17. Use Java 17 for tests: the existing Mockito/Byte Buddy version does not support Java 25.

```bash
docker compose --profile postgres up -d
mvn spring-boot:run -Dspring-boot.run.profiles=postgres
```

PostgreSQL is on localhost:5433; credentials `lab` / `lab` and database `booking_lab` are for local learning only. Override `BOOKING_DB_URL`, `BOOKING_DB_USER`, and `BOOKING_DB_PASSWORD` as needed.

Create a booking through the existing API:

```bash
curl -X POST 'http://localhost:8080/bookings/PART-1/CONFIRMED?guestId=G1'
curl 'http://localhost:8080/guests/G1/bookings/PART-1'
```

Use the UTC creation month from the response (example: December 2026):

```bash
curl 'http://localhost:8080/guests/G1/bookings?month=2026-12'
curl -X POST 'http://localhost:8080/bookings/PART-1/MODIFIED?guestId=G1'
```

The version increases; `createdAt` and physical partition stay unchanged.

## See the physical tables

```bash
docker compose exec postgres psql -U lab -d booking_lab
```

```sql
SELECT booking_id, created_at, tableoid::regclass AS physical_partition
FROM booking ORDER BY created_at;

SELECT relid::regclass, parentrelid::regclass, isleaf
FROM pg_partition_tree('booking');
```

`tableoid` identifies the actual table storing a row. Java inserts into `booking`; PostgreSQL routes it.

## Reproducible two-month demonstration

Run in psql. This creates fixtures only; direct SQL does not create outbox events or invoke Kafka consumers.

```sql
SELECT ensure_booking_month(DATE '2026-01-01');
SELECT ensure_booking_month(DATE '2026-02-01');

INSERT INTO booking (booking_id, created_at, guest_id, type, version)
VALUES
 ('DEMO-JAN', '2026-01-31 23:59:59.999999+00', 'DEMO', 'CONFIRMED', 1),
 ('DEMO-FEB', '2026-02-01 00:00:00+00', 'DEMO', 'CONFIRMED', 1)
ON CONFLICT (booking_id, created_at) DO NOTHING;

SELECT booking_id, created_at, tableoid::regclass AS physical_partition
FROM booking WHERE guest_id = 'DEMO';

EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM booking
WHERE guest_id = 'DEMO'
  AND created_at >= TIMESTAMPTZ '2026-01-01 00:00:00+00'
  AND created_at < TIMESTAMPTZ '2026-02-01 00:00:00+00';
```

Expect `DEMO-JAN` in `booking_2026_01` and `DEMO-FEB` in `booking_2026_02`. The January plan should scan January only. The small dataset proves routing/pruning, not a speed benchmark.

Compare with `EXPLAIN SELECT * FROM booking WHERE booking_id = 'DEMO-JAN';`: without a date filter, PostgreSQL may inspect all month partitions. Partitioning is not an automatic speedup for every query.

## Monthly maintenance and limits

At startup the SQL creates last month, this month and next month. `PostgresPartitionMaintenance` then runs at startup and daily at 02:00 UTC, creating partitions `booking.partitions.months-ahead` months ahead (default 3). The SQL function `maintain_booking_partitions` takes a transaction-scoped advisory lock, so with several app instances only one runs the DDL and the others skip. To create a month by hand:

```sql
SELECT ensure_booking_month(DATE '2027-02-01');
```

## Lookups by booking ID

A query on `booking_id` alone cannot be pruned: PostgreSQL probes every month's partition, and the cost grows every month. `PartitionedBookingLocator` first reads `created_at` from the small `booking_identity` table, then loads the booking by its full key `(booking_id, created_at)`, which touches exactly one partition. Rule: partitioning only helps queries that filter on the partition key.

## Concurrent first events

Two simultaneous first events for one booking both create a `Booking` with a different `createdAt`. The identity trigger rejects the second as a duplicate key, and `BookingConflictHandler` returns **409** so the caller retries; the retry finds the existing row. Other integrity errors, such as a missing month partition, stay **500**.

Missing partitions cause inserts to fail; there is no catch-all default partition hiding maintenance mistakes. Boundaries are explicitly UTC. The function uses quoted identifiers and literals, not concatenated user SQL.

Use this profile with a fresh PostgreSQL database. It does not import H2 data or convert an existing unpartitioned PostgreSQL `booking` table. A real migration requires backfilling an agreed creation timestamp and moving existing rows safely. PostgreSQL data persists in the `booking-postgres` Docker volume; do not delete the volume unless you intend to erase this lab database.

The global ID registry has a storage cost, and this lesson does not solve the lab's existing concurrent version-update problem. It also does not add authentication: guest IDs are supplied by the caller, as in the original lab. Do not expose this learning API publicly.

## Tests

```bash
mvn test
# If Maven selects a newer unsupported JVM, explicitly choose your Java 17 executable:
# mvn -Djvm=/path/to/jdk-17/bin/java test
```

Docker is required. `BookingPartitionTest` runs against real PostgreSQL and checks month-boundary routing, guest/month filtering, unchanged creation month on updates, outbox insertion, global ID uniqueness, pruning, and failure when no partition exists. Existing Kafka tests still use H2.

**Try explaining this:** Why does changing a January booking in February not move it to February's table? Because `createdAt` represents when the booking was first created, not when it was last modified.
