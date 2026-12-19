# Archival Service

One of the services of the Kafka producer/consumer demo. To run it together with Kafka, Redis and the other services,
clone it next to [kafka-producer-consumer-integration](https://github.com/gaganichake/kafka-producer-consumer-integration) and follow that repo's README.

## Features

A proof of concept that archives a copy of every reservation message to an H2 database.

- **Own consumer group:** it reads `test-topic` as `group-B`, so it receives every message, independently of
  `group-A`. Compose runs one instance (`consumer-B1`) with 9 listener threads, one for each partition.
- **Validation:** the same JSON Schema and positive-ID checks as the consumer.
- **Archive table:** each valid message becomes one row in `reservations`: the `reservationId` (primary key), the
  `eventId`, the message JSON, the Kafka topic, partition and offset it came from, and the time it was archived.
- **Idempotent without Redis:** a `reservationId` that is already archived is skipped and its offset committed, so
  redelivered or resent messages do not create a second row; the first copy is kept. It deliberately does not use the
  Redis dedup store: `group-A` writes every `reservationId` there, so this service would treat them all as duplicates.
- **Manual acknowledgment:** the offset is committed only after the row is saved.
- **Dead-letter topic:** failures are published to `archival-dlq-topic` by Spring Kafka's
  `DeadLetterPublishingRecoverer`, with the cause in `kafka_dlt-*` headers:
  - Invalid messages (schema, IDs) go there immediately, without retry.
  - A value that is not JSON at all goes there too, instead of blocking its partition (`ErrorHandlingDeserializer`).
  - Other errors, such as database failures, are retried twice, 1 s apart, first.
- **Persistent archive:** H2 stores the data in a file (`/data/archive` in the `archive_data` volume under Compose,
  `data/` when run locally), so it survives restarts. See [View archived data](https://github.com/gaganichake/kafka-producer-consumer-integration#view-archived-data).

## Build and run

```bash
./gradlew build                # compile and run the tests
./gradlew bootRun              # run locally (needs Kafka; see the integration repo)
./build-docker-image.sh        # build the archival-service:latest image (linux/amd64)
```

## Tests

| Test                                            | What it covers                                                                               |
|-------------------------------------------------|----------------------------------------------------------------------------------------------|
| `.../ArchivalIntegrationTest`  | The whole service against embedded Kafka and in-memory H2: archive, duplicate, DLQ, non-JSON |
