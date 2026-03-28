# Distributed Data Processing Pipeline — Reader Q&A

This document is structured around the questions a reader (instructor, peer, or grader) would naturally ask about this project. Each section maps to a component of the final report.

---

## Problem & Motivation

**Q: What problem does this system solve?**

Distributed systems promise horizontal scalability, but the reality is more nuanced — adding more instances doesn't always mean proportional throughput. This project builds a multi-service pipeline to empirically measure where that promise holds and where it breaks down. The pipeline processes web page metadata through three stages (crawling, scoring, AI analysis), each with different resource profiles (CPU-bound, I/O-bound, API-bound), creating natural conditions for bottleneck migration.

**Q: Why does it matter?**

Every team that runs microservices eventually hits the question: "We added more containers, why didn't throughput increase?" This project produces concrete data — not theoretical models — showing exactly where bottlenecks form, how they migrate under load, and which resilience patterns perform best when external dependencies degrade.

**Q: Who are the stakeholders?**

Engineers doing capacity planning. The results directly inform decisions like: how many Kafka partitions, when to add consumer instances, and which circuit breaker configuration to use when your system depends on a rate-limited API.

---

## Architecture & Design

**Q: Why this architecture (Producer → Kafka → Consumer → Kafka → AI Service)?**

Each stage has a different bottleneck profile. The producer is CPU/network-bound (HTTP crawling), the consumer is I/O-bound (database writes), and the AI service is API-bound (external rate limits). Kafka decouples them so each can scale independently. This separation is what makes the experiments meaningful — you can isolate one variable at a time.

**Q: Why Kafka over SQS or RabbitMQ?**

Kafka's partition-based model maps directly to the scaling experiments. Partitions are the unit of parallelism — you can't have more active consumers than partitions. This constraint is itself worth studying. SQS hides this complexity; Kafka exposes it, which is the point for a distributed systems course.

**Q: Why Go for the producer and Python for the consumers?**

Go's goroutines are a natural fit for fan-out HTTP crawling — lightweight concurrency without thread overhead. Python is used downstream because the consumer and AI service are I/O-bound (waiting on DB, cache, or API), where Python's ecosystem (confluent-kafka, psycopg2, redis-py) is mature and the GIL doesn't matter.

**Q: How does the API Gateway fit — isn't it outside the experiment scope?**

The Gateway is a thin HTTP layer that accepts crawl requests and queries results. It exists because the long-term vision is a product sourcing platform with a frontend. For experiments, it also serves as the load injection point — you can throw concurrent requests at it to stress the pipeline end-to-end.

**Q: What are the Kafka topics and how do services communicate?**

```
Gateway → [crawl-jobs] → Producer → [page-metadata] → Consumer → [analysis-results] → AI Service
```

Three topics, each decoupling a pipeline stage. `crawl-jobs` is partitioned by URL, `page-metadata` by domain (ordered processing per domain), and `analysis-results` by page ID.

---

## Scaling & Performance

**Q: Does adding more producers actually increase throughput linearly?**

That's Experiment 1. We scale from 2 → 5 → 10 producer tasks and measure messages/second. Linear scaling would mean the bottleneck is purely compute. Sub-linear scaling reveals contention — likely Kafka partition write throughput or network bandwidth.

**Q: Where does the bottleneck form first, and where does it migrate?**

Experiment 2 answers this. At low load (5 concurrent), the pipeline is producer-bound — crawling is the slowest step. As load increases (20, 50 concurrent), the bottleneck shifts to the consumer (DB writes become the constraint) and eventually to the AI service (API rate limits cap throughput regardless of compute).

**Q: What's the theoretical max throughput of this pipeline?**

It's determined by the tightest constraint: `min(producer_throughput, kafka_partition_throughput, consumer_write_throughput, ai_api_rate_limit)`. The experiments measure each independently and together to find the actual ceiling.

---

## Resilience & Fault Tolerance

**Q: What happens when the external AI API hits rate limits?**

Three strategies are compared head-to-head in Experiment 3:

| Strategy | Behavior | Trade-off |
|----------|----------|-----------|
| Exponential backoff | Retry with increasing delay | Simple but adds latency |
| Backpressure | Stop consuming from Kafka until API recovers | Preserves resources but increases consumer lag |
| Circuit breaker | Reject calls, serve fallback response | Fast response but incomplete results |

**Q: Which resilience pattern wins?**

It depends on what you optimize for. Backoff minimizes data loss but has worst p99 latency. Circuit breaker has best p99 but drops data. Backpressure is the middle ground. The experiment quantifies these trade-offs under identical conditions.

**Q: What happens when you kill a Kafka broker under load?**

Experiment 4 tests this. Kafka's replication means the partition leader election should happen automatically. We measure: how long until the cluster recovers, how many messages (if any) are lost, and what happens to downstream throughput during the transition.

**Q: How long does recovery take for each component failure?**

Each layer has a different recovery profile:
- ECS task (producer/consumer): ~30-60s for Fargate to spin up a replacement
- Redis: immediate reconnection, but cache is cold — expect a spike in DB queries
- Kafka broker: partition leader election in seconds, but consumer rebalancing adds delay

---

## AI Usage

**Q: How is AI used in the development process?**

AI (Claude) generates service scaffolding — Kafka consumer boilerplate, Terraform modules, Docker configurations. The services are intentionally simple so AI handles most of the code. My focus is on architecture decisions, experiment design, and results interpretation.

**Q: How is AI used within the system itself?**

The AI service calls Claude's API to generate summaries and recommendations for crawled pages. For load testing, this is mocked — the mock simulates realistic latency and rate limiting behavior so resilience patterns can be tested under controlled conditions.

**Q: What are the costs and benefits?**

| Benefit | Cost |
|---------|------|
| Fast scaffolding — services built in hours, not days | Less intuitive understanding of boilerplate code |
| Consistent patterns across services | Risk of cargo-culting patterns that don't fit |
| More time for experiment design and analysis | Must verify AI-generated infra configs carefully |

---

## Observability

**Q: How do you monitor this system?**

Structured JSON logs from each service, parsed by collection scripts. Key metrics per service:

- **Producer:** messages/sec, crawl latency, goroutine count
- **Consumer:** consumer lag, cache hit rate, DB write latency, end-to-end latency
- **AI Service:** API call latency (p50/p95/p99), circuit breaker state, backpressure events

CloudWatch captures ECS-level metrics (CPU, memory, network).

**Q: How do you detect and diagnose bottlenecks?**

Consumer lag is the primary signal. If lag grows while producers are stable, the consumers can't keep up. Cross-referencing with cache hit rates and DB write latency pinpoints whether the bottleneck is compute, cache misses, or database contention.

---

## Future Work

**Q: How does this scale beyond the course project?**

The architecture supports any pipeline workload by swapping service logic. The infrastructure (ECS + Kafka + Redis + Postgres) and scaling patterns are workload-agnostic.

**Q: What would change for the raw material sourcing use case?**

The producer would crawl commodity pricing sites instead of general web pages. The consumer would extract and normalize pricing data. The AI service would generate market analysis and price trend predictions. The pipeline topology and infrastructure stay the same — only the business logic inside each service changes.

---

## Related Work

**Q: How does this compare to other class projects?**

_(To be filled in after reviewing 3 Piazza project posts)_

**Q: What course readings inform the design decisions?**

_(To be filled in with specific references to course material on: Kafka partitioning, consumer groups, circuit breaker pattern, horizontal scaling, CAP theorem implications)_
