# kafka-booking-lab

A Spring Boot + Spring Kafka project built to learn Kafka hands-on with a hotel-booking example:
keyed partitions for per-booking ordering, two independent consumer groups, non-blocking retries with a
dead-letter topic (DLT), a version check that restores order after retries, an idempotent consumer,
and a **transactional outbox** so no event is lost when Kafka is down.

## Architecture

```mermaid
flowchart LR
    client(["Client<br/>curl / Postman"])

    subgraph app["Spring Boot app"]
        direction LR
        ctrl["BookingController<br/>POST /bookings/id/type<br/>GET /guests/g/bookings/id"]
        svc["BookingService.record()<br/>@Transactional"]
        relay["OutboxRelay<br/>@Scheduled every 500 ms"]
        prod["BookingEventProducer<br/>acks=all · idempotent"]
        pms["PmsSyncConsumer<br/>@RetryableTopic + applyInOrder"]
        loy["LoyaltyConsumer<br/>dedupe by eventId"]
    end

    subgraph db["H2 database"]
        direction TB
        booking[("BOOKING<br/>one row per booking<br/>status + version")]
        outbox[("OUTBOX_EVENT<br/>one row per event<br/>PENDING / SENT / FAILED")]
        dedupe[("PROCESSED_EVENT<br/>+ POINTS_ENTRY")]
    end

    subgraph kafka["Kafka (Docker)"]
        direction TB
        topic{{"booking-events<br/>3 partitions · key = bookingId"}}
        retry{{"booking-events-retry-0/1/2<br/>2 s · 4 s · 8 s"}}
        dlt{{"booking-events-dlt"}}
    end

    fakepms[["Hotel PMS<br/>FakePmsClient"]]

    client --> ctrl --> svc
    svc -- "ONE transaction" --> booking
    svc -- "ONE transaction" --> outbox
    relay -- "oldest PENDING first" --> outbox
    relay --> prod -- "send + wait for ack → SENT" --> topic
    topic -- "group pms-sync" --> pms
    topic -- "group loyalty" --> loy
    pms -- "next version only<br/>(park gaps, skip stale)" --> fakepms
    pms -- "PMS fails" --> retry -- "still failing / bad data" --> dlt
    retry -. "read again after delay" .-> pms
    loy -- "same tx" --> dedupe
```

### How an event flows

1. **Request:** `POST /bookings/B1/CONFIRMED` → `BookingService.record()` loads the booking, bumps its
   version, and saves the **booking row + an outbox row (PENDING) in one transaction**. It returns at once,
   even if Kafka is down.
2. **Relay:** every 500 ms `OutboxRelay` takes PENDING rows **in id order**, publishes each with
   **key = bookingId**, waits for the ack, and marks it **SENT**. If Kafka is down, the row stays PENDING and
   the relay stops (keeping order) and retries on the next run.
3. **Topic:** the key sends all of a booking's events to **one partition**, so they stay in order.
4. **Two consumer groups each get every event:**
   - **pms-sync** applies events to the hotel PMS. Failures go to **retry topics** (2 s, 4 s, 8 s), then the
     **DLT**; bad data goes straight to the DLT. Because retries can reorder events, `applyInOrder` applies only
     the **next version**, skips stale ones and parks early ones until the gap fills.
   - **loyalty** awards points, recording each **eventId** in the same transaction so duplicates are ignored.

### Code layout

```
com.example.kafkalab
├── config/      KafkaTopicConfig            topic booking-events, 3 partitions
├── messaging/   BookingEvent, BookingEventProducer
├── booking/     Booking, BookingService, BookingController, BookingInfo, BookingRepository
├── outbox/      OutboxEvent, OutboxStatus, OutboxRepository, OutboxRelay
├── pms/         PmsSyncConsumer, FakePmsClient
└── loyalty/     LoyaltyConsumer, ProcessedEvent, PointsEntry (+ repositories)
```

### Endpoints

| Method | Path | What it does |
|---|---|---|
| POST | `/bookings/{bookingId}/{type}?guestId=G1` | Record CONFIRMED / MODIFIED / CANCELLED (or BOGUS to test the DLT) |
| GET | `/guests/{guestId}/bookings/{bookingId}` | Booking status, version and outbox delivery status |
| POST | `/bookings/resend-last` | Re-send the last event with the same eventId (duplicate test) |
| POST | `/admin/pms/down/{true\|false}` | Simulate the hotel PMS being down |
| GET | `/loyalty/{guestId}/points` | Points total (stays correct with duplicates) |

Kafka UI: http://localhost:8085 · H2 console: http://localhost:8080/h2-console (JDBC URL `jdbc:h2:mem:lab`, user `sa`, no password)

## You need

- Java 17 and Maven (`brew install maven`)
- Docker Desktop, running
- IntelliJ (open the folder as a Maven project)

## 1. Start Kafka and Kafka UI

```bash
docker compose up -d
```

Open **http://localhost:8085** (Kafka UI). You'll see the cluster, topics, partitions,
messages with their offsets, and consumer groups with their lag.

## 2. Run the app

```bash
mvn spring-boot:run
```

Watch the console: every line starting `RELAY`, `SENT`, `PMS-SYNC`, `LOYALTY` or `DLT` shows
what Kafka is doing.

## 3. Experiments (do them in order)

**A. Keys keep order.** Send a few events for one booking and a few for others:

```bash
curl -X POST localhost:8080/bookings/B1/CONFIRMED
curl -X POST localhost:8080/bookings/B1/MODIFIED
curl -X POST localhost:8080/bookings/B1/CANCELLED
curl -X POST localhost:8080/bookings/B2/CONFIRMED
curl -X POST localhost:8080/bookings/B3/CONFIRMED
```

Each response shows the version and `PENDING`; a moment later the console shows `RELAY sent outbox #… B1 → p… @…` with the partition and offset. **B1 always gets the same partition**,
with offsets going up. In Kafka UI → Topics → booking-events → Messages, check it.

**B. Two groups each get everything.** In the console, every event is logged by
both `PMS-SYNC` and `LOYALTY`. In Kafka UI → Consumers you'll see both groups and their offsets.

**C. Duplicates are harmless.**

```bash
curl localhost:8080/loyalty/G1/points        # note the number
curl -X POST localhost:8080/bookings/resend-last
curl localhost:8080/loyalty/G1/points        # unchanged; console shows "duplicate ... ignored"
```

**D. Retries don't block.** Take the PMS down, send events, bring it back:

```bash
curl -X POST localhost:8080/admin/pms/down/true
curl -X POST localhost:8080/bookings/B4/CONFIRMED
curl -X POST localhost:8080/bookings/B5/CONFIRMED
# watch: PMS-SYNC retries from booking-events-retry-* topics after 2s, 4s, 8s
curl -X POST localhost:8080/admin/pms/down/false   # bring it back within ~14 s and they succeed
```

Leave it down longer than ~14 seconds and the events land in `booking-events-dlt` (`DLT ... parked`).
Loyalty keeps working the whole time: one failing system doesn't block the others.

**E. Bad data goes straight to the DLT.**

```bash
curl -X POST localhost:8080/bookings/B6/BOGUS     # no retries, straight to DLT
```

**F. Rebalance and lag.** Run a second copy of the app on another port:

```bash
mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081
```

In Kafka UI → Consumers, the 3 partitions are now shared between the two instances.
Stop one: its partitions move to the other (a rebalance). Start a third and fourth: with
3 partitions, one instance sits idle.

**G. Replay.** In Kafka UI → Consumers → loyalty, reset offsets to the earliest and restart
the app (H2 is in-memory, so it will re-award points). This shows why Kafka keeps messages and
why consumers need durable dedupe in real systems.

**H. Outbox: Kafka down, nothing lost.**

```bash
docker compose stop kafka
curl -X POST "localhost:8080/bookings/B92/CONFIRMED?guestId=G1"   # returns at once: PENDING
curl localhost:8080/guests/G1/bookings/B92                         # event status PENDING
docker compose start kafka                                          # relay sends it: RELAY sent outbox #…
curl localhost:8080/guests/G1/bookings/B92                         # event status SENT
```

## 4. Tests

```bash
mvn test
```

Testcontainers starts a throwaway Kafka in Docker. The tests prove that a duplicate event
awards points once, and that bad data goes to the DLT.

## 5. Stop

```bash
docker compose down
```

## Optional: AWS MSK (managed Kafka) later

Do this only after the local lab works. Things to know first:

- **It costs money while it exists**, even when idle (brokers or serverless cluster-hours plus storage).
  Check the current MSK pricing page and **delete the cluster when you finish**.
- MSK runs inside a VPC, so your laptop **cannot connect to it directly**. The simple path is a small
  EC2 instance in the same VPC that runs this app (or the Kafka CLI).
- **MSK Serverless** uses IAM authentication: add `software.amazon.msk:aws-msk-iam-auth` and set
  `security.protocol=SASL_SSL`, `sasl.mechanism=AWS_MSK_IAM`, with the matching JAAS config and IAM policy.
- The Spring code doesn't change; only `bootstrap-servers` and the security properties do.

For interviews, the local lab already lets you say truthfully: "I built and tested a booking-events
pipeline with Spring Kafka: keys for ordering, non-blocking retries with a DLT, an idempotent consumer,
and Testcontainers tests."

## Next lesson: monthly booking table partitions

Use the optional PostgreSQL profile to store bookings by their UTC creation month, while keeping the existing Kafka flow. See [the hands-on partitioning lesson](docs/monthly-booking-partitions.md) for startup commands, a diagram, two-month fixtures, `tableoid`, pruning with `EXPLAIN`, maintenance, and tests. Sharding is not part of this lesson.

### MySQL alternative: run in IntelliJ IDEA

The `mysql` profile uses MySQL 8.4 and stores bookings in monthly partitions based on their immutable UTC `createdAt`. MySQL, PostgreSQL and H2 have separate data. Select one database profile at a time; switching profiles does not migrate bookings.

#### 1. Start the services

Start Docker Desktop, then run from the project directory in IntelliJ's Terminal:

```bash
docker compose --profile mysql up -d
```

This starts MySQL on `localhost:3307`, Kafka on `localhost:9092`, and Kafka UI on `http://localhost:8085`. MySQL data persists in its own `booking-mysql` volume.

#### 2. Configure IntelliJ

Reload the Maven project to download the MySQL JDBC driver. Open **Run → Edit Configurations** and select `KafkaBookingLabApplication`:

| Setting | Value |
|---|---|
| Main class | `com.example.kafkalab.KafkaBookingLabApplication` |
| JRE | Java 17 |
| Program arguments | `--spring.profiles.active=mysql` |

If Program arguments is hidden, enable it under **Modify options**. Replace any existing `postgres` profile argument. Stop the previously running application to free port 8080, then click **Run**. Confirm that the startup log shows the `mysql` profile.

Alternatively, run from the terminal:

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=mysql
```

#### 3. Open the browser console

Open [H2 Console](http://localhost:8080/h2-console). The MySQL profile enables this JDBC interface; it connects to MySQL using these settings:

| Field | Value |
|---|---|
| Driver Class | `com.mysql.cj.jdbc.Driver` |
| JDBC URL | `jdbc:mysql://localhost:3307/booking_lab?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&preserveInstants=true&allowPublicKeyRetrieval=true&useSSL=false` |
| User Name | `lab` |
| Password | `lab` |

Click **Connect**. These credentials and TLS settings are for the local learning database. IntelliJ's Database tool can also connect using host `localhost`, port `3307`, database `booking_lab`, and the same credentials.

#### 4. Create and query bookings

```bash
curl -X POST 'http://localhost:8080/bookings/MYSQL-1/CONFIRMED?guestId=G1'
curl 'http://localhost:8080/guests/G1/bookings/MYSQL-1'
```

Use the UTC creation month returned by the API, for example:

```bash
curl 'http://localhost:8080/guests/G1/bookings?month=2026-12'
```

In the browser console, run:

```sql
-- All bookings across partitions
SELECT * FROM booking;

-- List available partitions and their exclusive upper boundaries
SELECT PARTITION_NAME, PARTITION_DESCRIPTION
FROM information_schema.PARTITIONS
WHERE TABLE_SCHEMA = DATABASE()
  AND TABLE_NAME = 'booking'
ORDER BY PARTITION_ORDINAL_POSITION;

-- Only December 2026 bookings, if p202612 exists in the list above
SELECT * FROM booking PARTITION (p202612);

-- Normal date-filtered query: inspect the partitions column in EXPLAIN
EXPLAIN SELECT * FROM booking
WHERE created_at >= '2026-12-01 00:00:00'
  AND created_at <  '2027-01-01 00:00:00';
```

MySQL partitions are named `pYYYYMM` inside `booking`; they are not standalone tables. Each row is stored once. The application inserts into `booking`, and MySQL selects the partition from `created_at`. Modifying a booking preserves its creation month.

#### 5. Automatic partition maintenance (Spring + stored procedure)

With the `mysql` profile, `MySqlPartitionMaintenance` runs after application startup and **daily at 02:00 UTC**. It calls:

```sql
CALL maintain_booking_partitions(3);
```

This ensures the current month **and the next three calendar months** exist. For example, in December 2026, monthly coverage extends through March 2027 (upper boundary April 1). SQL initialization also ensures this default horizon before the application starts serving requests.

```mermaid
flowchart TD
  S[Application ready or daily 02:00 UTC] --> J[MySqlPartitionMaintenance]
  J --> P[CALL maintain_booking_partitions 3]
  P --> L[Acquire MySQL named lock for this database]
  L --> E[ensure_booking_month adds missing months]
  E --> R[Release lock and log success]
```

The wrapper procedure coordinates application instances connected to the same MySQL server using `GET_LOCK`. It releases its session lock on success or SQL errors. If another instance holds the lock, that call fails immediately and is logged; the scheduled job retries the next day. Calls are idempotent: existing partitions and rows are retained. MySQL DDL implicitly commits, so the job runs outside booking transactions.

Configuration in `application-mysql.yml`:

```yaml
booking:
  partitions:
    enabled: true
    months-ahead: 3
    cron: "0 0 2 * * *"
```

`months-ahead` accepts 0–12. The cron uses Spring's six fields (seconds first), always in UTC. To observe frequent runs locally, set `cron: "0 * * * * *"` (every minute), then restart. Look for `MySQL booking partitions ensured` or a maintenance failure in the application log. Disabling `enabled` stops the Spring job; schema initialization still creates the default three-month horizon.

Manual maintenance uses the same coordinated procedure:

```sql
CALL maintain_booking_partitions(3);
```

`ensure_booking_month('2027-06-01')` remains the lower-level procedure for an explicit target month. It is not independently locked: use it only when other maintenance is stopped. Existing historical rows remain in `p_history`; maintenance does not split or delete historical partitions. No future catch-all exists, so prolonged maintenance failure can eventually make booking inserts fail. Monitor the failure logs.

The new wrapper procedure installs on existing lab volumes on restart. `IF NOT EXISTS` does not replace edited routines; later procedure changes need an explicit migration. The profile does not migrate data from H2/PostgreSQL or convert an existing unpartitioned MySQL table. Do not delete the Docker volume unless you intend to erase the lab data.

#### 6. Run tests

With Docker running and Java 17 selected:

```bash
mvn test
```

The suite includes real MySQL and PostgreSQL partition tests, Kafka integration tests, and consumer unit tests. If Maven selects Java 25 on this Mac, explicitly select the installed Java 17 test runtime:

```bash
mvn -Djvm=/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home/bin/java test
```

See [the detailed MySQL partitioning lesson](docs/mysql-monthly-booking-partitions.md) for implementation details, limitations and maintenance examples.
