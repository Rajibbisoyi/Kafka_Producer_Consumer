# Event-Driven Order Processing System

A Spring Boot-based event-driven order processing system built to explore
reliable communication between PostgreSQL and Apache Kafka.

The project implements the Transactional Outbox Pattern to ensure that
business data and outgoing events are persisted atomically in PostgreSQL
before being published to Kafka.

## Architecture

```mermaid
flowchart TD
    A[Client] --> B[Order REST API]
    B --> C[OrderService]

    C --> D["@Transactional"]

    D --> E[(PostgreSQL)]
    D --> F[(Outbox Events<br/>status = NEW)]

    F --> G[Outbox Publisher]
    G --> H[Apache Kafka<br/>order-events-v2]

    H --> I[Kafka Consumer]
    I --> J{Idempotency Check}

    J -->|Already processed| K[Ignore Duplicate]
    J -->|New event| L[Process Order]
    L --> M[(processed_events)]
```
