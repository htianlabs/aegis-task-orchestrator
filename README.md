# `aegis-task-orchestrator`

[![CI](https://github.com/htianlabs/aegis-task-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/htianlabs/aegis-task-orchestrator/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/htianlabs/aegis-task-orchestrator?color=brightgreen)](https://github.com/htianlabs/aegis-task-orchestrator/releases)
[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8.svg)](./go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)

Zero-dependency, race-detector-verified **distributed async task orchestrator** in Go featuring **Kleppmann monotonic lease-fencing tokens**, **per-tenant concurrency quotas & token-bucket rate limiting**, **idempotency-key request coalescing**, and **automatic quota recovery on worker stalls**.

Distilled from real-world multi-model AIGC video/image generation backends by **Hongliang Tian** ([H. Tian Labs](https://htianlabs.com)).

---

## Why Lease Fencing Matters in Async AI & Media Pipelines

In naive Redis/DB queue workers, a worker (`Worker A`) can claim a 60-second GPU transcoding job, freeze during a network or runtime stall past `t = 60s`, and wake up at `t = 65s`—overwriting the output already claimed and committed by `Worker B` (or double-charging the tenant's concurrency quota).

`aegis-task-orchestrator` prevents split-brain execution deterministically:

```text
Worker A claims job-0001  ---> issued FencingToken = #41 (Tenant In-Flight: 1/1)
   |
   |  [Worker A stalls past LeaseExpiry]
   v
ReapExpiredLeases() fires ---> releases Tenant Quota (0/1) & invalidates token #41
   |
   v
Worker B claims job-0001  ---> issued FencingToken = #42 (Tenant In-Flight: 1/1)
Worker B calls Complete(#42) -> SUCCEEDED (Tenant In-Flight: 0/1)
   |
   v
Zombie Worker A wakes up & calls Complete(#41) ---> REJECTED (ErrStaleFencingToken)
```

---

## Core Guarantees

1. **Monotonic Fencing Tokens (`ErrStaleFencingToken`)**: Every lease claim and lease expiration increments a global monotonic token; stale `RenewLease`, `Complete`, and `Fail` calls from zombie workers are rejected in O(1).
2. **Per-Tenant Concurrency & Rate Isolation**: Fair round-robin claiming across tenants with independent `MaxConcurrent` in-flight caps and token-bucket submission rate limiters—preventing noisy-neighbor starvation.
3. **Guaranteed Quota Convergence**: Active tenant concurrency slots are released atomically across all terminal transitions (`Complete`, `Fail`, `ReapExpiredLeases`, and `DEAD_LETTER`), verified by chaos testing under `go test -race`.
4. **Idempotency Coalescing**: Duplicate client retries carrying the same `(TenantID, IdempotencyKey)` coalesce onto the original job ticket without re-running expensive upstream tasks.
5. **Full-Jitter Exponential Backoff & Prometheus Exposition**: Built-in AWS-style full-jitter retry scheduling and zero-dependency Prometheus text metrics (`PrometheusMetrics()`).

---

## Chaos Simulation Snapshot (`go run ./cmd/aegis-sim`)

```text
================================================================
 aegis-task-orchestrator :: Distributed Lease-Fenced Chaos Sim
================================================================
Jobs Converged   : 2000 multi-tenant async tasks in 170ms
Prometheus Metrics Exposition:
aegis_jobs_submitted_total 2000
aegis_jobs_idempotent_hits_total 0
aegis_jobs_leased_total 2220
aegis_jobs_succeeded_total 2000
aegis_jobs_retried_total 220
aegis_jobs_dead_letter_total 0
aegis_leases_expired_reaped_total 110
aegis_fencing_rejects_total 110
================================================================
```

---

## Quick Verification

```bash
# Run deterministic split-brain fencing test + 12-worker chaos suite under Go Race Detector
go test -race -v ./...

# Run 2,000-job multi-tenant chaos simulation & print Prometheus metrics
go run ./cmd/aegis-sim
```

---

## License

MIT © [Hongliang Tian](https://htianlabs.com) (`hongliang@htianlabs.com`)
