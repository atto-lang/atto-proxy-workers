# Resident queue listener and serverless dispatch

Status: draft design; no implementation or test evidence claimed.

## Goal
Maintain long-lived TCP/broker connectivity while business workers scale to zero, using existing managed infrastructure or a specialized Atto listener.

## Proposed contract and work
Build a specialized resident listener runtime with one logical actor per subscription and a shared nonblocking reactor. Adapters: SQS long poll, Pub/Sub streaming pull, Kafka consumer groups, AMQP subscriptions and framed TCP. Dispatch adapters: local actor, AWS Lambda, GCP authenticated HTTP function, Vercel authenticated HTTP function. Prefer native managed queue triggers where available; use the listener for unsupported brokers/protocols or routing requirements. Use bounded per-subscription and global in-flight budgets, fair scheduling, durable inbox/outbox, stable message IDs, retry with jitter, dead-letter policy, lease renewal and graceful drain. Never acknowledge solely because an HTTP invocation was accepted unless durable ownership transferred. Configure destinations explicitly; use least-privilege workload identity, TLS and secret references. Reconnect with backoff; raw TCP peers need explicit replay protocol for loss recovery. Prototype first with a fake broker and worker, then real integration tests. Measure idle RSS, CPU, connection count, throughput and p99 dispatch latency; do not claim results before measurement.

## Admission gate
Implementation, meaningful failure tests and documented capability limits are required before promotion.
