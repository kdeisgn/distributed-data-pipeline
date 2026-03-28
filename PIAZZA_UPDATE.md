# Project Update: Distributed Data Processing Pipeline

## Group Members
Kaige Zheng (solo project)

## The System
A distributed pipeline with three services on AWS ECS Fargate, connected by Kafka (MSK):

Producer (Go): crawls websites and publishes page metadata to Kafka, partitioned by domain. Scales horizontally via ECS task count.

Consumer (Python): consumes pages from Kafka, scores them, caches in Redis, persists to PostgreSQL. Focuses on consumer group behavior under load.

AI Service (Python): consumes analysis results and calls Claude API (mocked for testing). Implements circuit breaker, backpressure, and backoff to handle external API bottlenecks.

All infrastructure is Terraform-managed: ECS, MSK, ElastiCache, RDS across multiple AZs.

## Experiments

### Experiment 1: Producer Horizontal Scaling
Scale producer tasks from 2 → 5 → 10. Measure messages/second and whether throughput scales linearly.

Why: tests if adding producers actually increases throughput, or if Kafka ingestion or partition contention becomes the real bottleneck first.

### Experiment 2: Consumer Group Scaling & Bottleneck Migration
Push 5, 20, 50 concurrent workloads through the pipeline. Measure consumer lag, cache hit rates, DB write throughput, and end-to-end latency.

Why: the pipeline stages have different resource profiles (CPU, I/O, API-bound). As load grows, the bottleneck shifts between stages. This experiment finds where and when that shift happens — the key to capacity planning.

### Experiment 3: Resilience Patterns Under External Dependency Failure
Hit the AI service with 50, 100, 200 concurrent requests under simulated API rate limits. Compare three strategies: (A) exponential backoff, (B) backpressure to upstream consumers, (C) circuit breaker with fallback response. Measure p50/p95/p99 latency and throughput.

Why: API rate limits are the one bottleneck you can't solve by adding tasks. This benchmarks three resilience patterns head-to-head to quantify the actual latency/throughput trade-off of each.

### Experiment 4: Fault Tolerance & Recovery
Under load, kill: (a) a producer task, (b) a consumer with in-flight messages, (c) Redis, (d) a Kafka broker. Measure recovery time and message loss.

Why: each kill targets a different layer (compute, cache, messaging), mapping the system's real resilience profile — not theoretical, but measured under load.

## How I Am Adding Value Above and Beyond AI
AI handles the service code and Terraform boilerplate — the services are simple on purpose. My contribution is the architecture and infrastructure decisions (Kafka partitioning strategy, AZ placement, replication trade-offs), the experiment design (each one isolates a specific distributed systems variable), and interpreting the results (figuring out why a bottleneck appears where it does, whether the behavior matches real-world expectations, and what to change). The analysis and conclusions are mine.

## Timeline
Week 1 (Mar 24–30): Terraform infrastructure. Producer and Consumer connected through Kafka end-to-end.

Week 2 (Mar 31–Apr 6): AI service with mock and resilience patterns. Run Experiments 1 and 2.

Week 3 (Apr 7–14): Run Experiments 3 and 4. Results analysis, report, and presentation.
