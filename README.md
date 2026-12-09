# kafka-booking-lab

A small Spring Boot project to learn Kafka hands-on with a booking example:
keys and partitions, consumer groups, offsets, retries, a dead-letter topic (DLT)
and an idempotent consumer.

```
POST /bookings/B1/CONFIRMED ──► producer ──► topic booking-events (3 partitions, key = bookingId)
                                                 │
                         ┌───────────────────────┴───────────────────────┐
                 group "pms-sync"                                  group "loyalty"
          FakePmsClient (can be switched down)            awards points once per eventId
          fail → retry topics (2s, 4s, 8s) → booking-events-dlt
```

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

Watch the console: every line starting `SENT`, `PMS-SYNC`, `LOYALTY` or `DLT` shows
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

Each response shows the partition and offset. **B1 always gets the same partition**,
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
