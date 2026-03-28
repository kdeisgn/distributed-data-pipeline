# Distributed Data Processing Pipeline

A distributed pipeline focused on **infrastructure, concurrency, and scaling behavior**. The business logic (crawling, analysis, AI recommendations) is intentionally minimal — the project studies how the system scales, where bottlenecks form, and how it recovers from failure.

## Architecture

```
[Producer (Go)]  ---> [Kafka/MSK] ---> [Consumer (Python)] ---> [Kafka] ---> [AI Service (Python)]
  ECS tasks x N          |               ECS tasks x N                         ECS tasks x N
  goroutine-based    3 brokers           consumer groups                       circuit breaker
  concurrency        multi-AZ            Redis + PostgreSQL                    backpressure
                     partitioned                                               mock for load test
                     by domain
```

### Components

1. **Producer (Go)** — Lightweight crawler publishing to Kafka. Focus: goroutine concurrency, Kafka partition-based ordering, horizontal ECS scaling.

2. **Consumer (Python)** — Kafka consumer group member. Focus: consumer group rebalancing, cache-aside with Redis, DB write throughput under load.

3. **AI Service (Python)** — External API caller (Claude, mocked). Focus: circuit breaker, backpressure propagation, exponential backoff — resilience patterns for external dependency bottlenecks.

4. **Kafka (MSK)** — 3 brokers, multi-AZ, replication. The backbone enabling decoupled scaling and fault tolerance.

## Infrastructure (Terraform)

| Service | AWS Resource | Purpose |
|---------|-------------|---------|
| Compute | ECS Fargate | All services, horizontally scalable |
| Messaging | MSK (Kafka) | Inter-service communication, partitioning |
| Caching | ElastiCache (Redis) | Dedup, cached fallback for AI service |
| Storage | RDS (PostgreSQL) | Persistence layer |

## Experiments

| # | Experiment | Isolates | Key Metrics |
|---|-----------|----------|-------------|
| 1 | Producer horizontal scaling (2→5→10 tasks) | Kafka ingestion throughput, partition contention | msg/sec, CPU/mem per task |
| 2 | Consumer group scaling (5, 20, 50 concurrent) | Bottleneck migration across pipeline stages | Consumer lag, cache hits, e2e latency |
| 3 | Resilience pattern comparison (backoff vs backpressure vs circuit breaker) | External dependency degradation handling | p50/p95/p99 latency, throughput |
| 4 | Fault tolerance (kill producer, consumer, Redis, Kafka broker) | Recovery behavior per infrastructure layer | Recovery time, message loss |
