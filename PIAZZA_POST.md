# Project Update: Distributed Data Processing Pipeline

## Team

Solo project — Kaige Zheng. Not looking for additional teammates.

## System Overview (Quick Recap)

A distributed pipeline with minimal business logic — the focus is on **infrastructure, concurrency, and scaling behavior**, not on the crawling or analysis features themselves.

The services are intentionally simple so the experiments isolate infrastructure and concurrency concerns:

1. **Producer Service (Go)** — Lightweight HTTP crawler that publishes page metadata to Kafka. The crawling logic is trivial (fetch + extract title/meta tags). The interesting part is Go's goroutine-based concurrency model for parallel crawling, Kafka partitioning by domain for ordered processing, and horizontal scaling via ECS task count.

2. **Consumer Service (Python)** — Consumes from Kafka, does basic scoring (simple heuristic, not the point), writes to Redis and PostgreSQL. The focus is on consumer group coordination, cache-aside pattern with Redis, and how consumer lag behaves under different partition/task configurations.

3. **AI Service (Python)** — Consumes analysis results and calls an external API (Claude, mocked for load testing). The service itself is a thin wrapper — it exists to study **resilience patterns** (circuit breaker, backpressure, exponential backoff) when an external dependency becomes a bottleneck.

4. **Kafka (MSK)** — 3 brokers across AZs. The messaging backbone that decouples producers from consumers and enables independent scaling.

**Infrastructure (Terraform-managed):** ECS Fargate, MSK, ElastiCache, RDS — all provisioned as code with multi-AZ deployment.

## Experiments — What and Why

The experiments are designed around the core distributed systems questions: **How does the system scale? Where do bottlenecks form? What happens when things break?**

### Experiment 1: Producer Horizontal Scaling

**What:** Scale producer ECS tasks from 2 → 5 → 10. Measure messages/second into Kafka, per-task CPU/memory, and whether throughput scales linearly.

**Why:** This directly tests whether the system's producer layer scales horizontally — the foundational promise of the architecture. If adding tasks doesn't proportionally increase throughput, the bottleneck is in Kafka ingestion, network, or partition contention, not compute. Identifying this early determines whether the rest of the pipeline can even be fed enough data to stress-test.

---

### Experiment 2: Consumer Group Scaling & Bottleneck Migration

**What:** Push 5, 20, 50 concurrent workloads through the pipeline. Measure consumer lag, Kafka partition assignment, cache hit rates, DB write throughput, and end-to-end latency.

**Why:** The three pipeline stages have different resource profiles: CPU-bound (producer), I/O-bound (consumer writing to DB), and API-bound (AI service). As load increases, the bottleneck *migrates* from one stage to another. This experiment maps exactly where and when that migration happens — that's the insight needed for capacity planning. It also tests whether Kafka consumer groups correctly rebalance partitions as consumer count changes.

---

### Experiment 3: Resilience Patterns Under External Dependency Failure

**What:** Hit the AI service with 50, 100, 200 concurrent requests while simulating API rate limits. Run three configurations:
- (A) Exponential backoff only
- (B) Backpressure propagation to upstream Kafka consumers
- (C) Circuit breaker with cached fallback

Measure p50/p95/p99 latency and sustained throughput for each.

**Why:** External API rate limits are the most realistic bottleneck in this system — it's the one constraint you can't solve by adding more tasks. This experiment benchmarks three industry-standard resilience patterns head-to-head under identical conditions. The goal isn't to show "circuit breakers work" — it's to quantify the latency/throughput trade-off of each approach so you can make an informed choice in production. This is the kind of comparison that's described in textbooks but rarely measured.

---

### Experiment 4: Fault Tolerance & Recovery

**What:** Under sustained load, kill: (a) a producer task, (b) a consumer with in-flight messages, (c) Redis cache, (d) a Kafka broker. Measure recovery time, message loss, and downstream throughput impact.

**Why:** Experiments 1–3 test the system under stress. This one tests it under *failure*. Each kill targets a different infrastructure layer — compute, caching, and messaging — so together they map the system's actual resilience profile. The key metrics (recovery time, message loss) are what matter for real SLA commitments. ECS task replacement, Kafka partition leader election, and Redis reconnection are all infrastructure-level behaviors that you can only understand by observing them under load.

## How I'm Adding Value Beyond AI

AI generates the scaffolding — service boilerplate, Terraform modules, Kafka consumer templates. The services are intentionally simple so that AI can handle most of the code. My focus is on everything above and below the code:

**Infrastructure architecture.** I'm deciding how to partition Kafka topics, how many brokers across which AZs, what replication factor trades off durability vs latency, and how ECS task placement interacts with MSK broker locality. These are infrastructure topology decisions that require understanding the specific workload characteristics and AWS constraints.

**Concurrency design.** Choosing Go's goroutine model for the producer (fan-out crawling with bounded concurrency), Python's async consumers with Kafka consumer groups, and how partition count relates to max parallelism — these decisions come from understanding concurrency primitives and their trade-offs, not from prompting AI.

**Experiment design.** Each experiment targets a specific distributed systems principle from the course. The experiments aren't "run load test, see what happens" — they're structured to isolate one variable at a time (task count, consumer count, resilience strategy, component failure). Designing experiments that produce meaningful, interpretable results requires understanding what you're trying to prove.

**Interpreting results.** When consumer lag spikes at 20 concurrent workloads but not 50, or when the circuit breaker shows worse p50 but better p99 than backpressure — understanding *why* requires correlating metrics across services, forming hypotheses, and reasoning about the system as a whole. That interpretation is the core skill this project develops.

**Evaluating realism.** AI can implement a circuit breaker, but it can't tell me whether the simulated rate limits reflect real API behavior, or whether the recovery times I measure on ECS match what happens in production. Judging whether the experiments produce meaningful conclusions is a human responsibility.

## Timeline

| Week | Dates | Focus |
|------|-------|-------|
| 1 | Mar 24–30 | **Infrastructure & basic pipeline.** Terraform for ECS, MSK, ElastiCache, RDS. Producer and Consumer services connected through Kafka. Verify messages flow end-to-end. |
| 2 | Mar 31–Apr 6 | **Resilience layer & first experiments.** AI service with mock + circuit breaker/backpressure. Redis caching. Run Experiments 1 (producer scaling) & 2 (consumer scaling). |
| 3 | Apr 7–14 | **Failure experiments & analysis.** Run Experiments 3 (resilience patterns) & 4 (fault tolerance). Analyze results. Final report & presentation. |
