# Multi-Tenant Analytics Engine
### PostgreSQL performance engineering across 15 million records — from 1.8 seconds to 61 microseconds.

A backend analytics platform that simulates a real SaaS telemetry system (think Datadog or New Relic) — 100 tenants, 530 devices, 15 million log records. The project isn't about the API. It's about understanding how PostgreSQL executes queries under the hood, and systematically proving that with EXPLAIN ANALYZE benchmarks at every step.

**Stack:** Node.js · PostgreSQL 16 · PgBouncer · Express.js · AWS EC2 (t3.medium)

---

## What This Project Demonstrates

Most backend engineers know how to add an index. This project goes further — it benchmarks five distinct database strategies on the same query, reads the query planner output at each step, and makes data-backed decisions about tradeoffs between speed, storage, and architecture.

---

## The Performance Journey

Same query. Same data. Five different strategies.

```sql
SELECT tenant_id, status, COUNT(*), ROUND(AVG(cpu_utilization), 2) AS avg_cpu
FROM telemetry_logs
WHERE tenant_id = 5 AND status = 'ERROR'
  AND created_at >= '2026-06-01' AND created_at <= '2026-06-30'
GROUP BY tenant_id, status;
```

| Strategy | Rows Evaluated | Execution Time | Gain |
|---|---|---|---|
| Flat heap table, no indexes | 15,000,000 | 1,831 ms | Baseline |
| Range partitioning, no indexes | ~5,000,000 | 32 ms | 56x |
| Partitioning + composite B-Tree | 380 | 1.4 ms | 1,300x |
| Pre-aggregated rollup table | 3 | **0.061 ms** | **30,000x** |

---

## Milestone Breakdown

### Milestone 1 — Bulk Data Ingestion
**Problem:** Standard `INSERT` statements can't load 15M rows without crashing Node's memory heap.

**Solution:** Stream data directly into PostgreSQL using the `COPY` protocol via `pg-copy-streams`. Instead of the application touching each row individually, raw data flows through as a stream — no heap allocation spikes, no row-level locking.

**Result:** 236 seconds → 83 seconds. Memory stayed flat throughout.

---

### Milestone 2 — Connection Pooling (PgBouncer)
**Problem:** PostgreSQL forks a new backend process per connection. Under concurrent load, this causes memory exhaustion.

**Solution:** PgBouncer in `transaction` pool mode sits on port `6432` and multiplexes up to 1,000 client connections through a fixed pool of 20 real PostgreSQL backend processes. Connections are released back to the pool the moment a transaction completes.

**Config:**
```ini
pool_mode = transaction
max_client_conn = 1000
default_pool_size = 20
```

---

### Milestone 3 — Range Partitioning
**Problem:** A flat 15M row table forces PostgreSQL to scan every record even when you only want one month of data.

**Solution:** Partition `telemetry_logs` by month on `created_at`. The parent table acts as a router — queries with date filters trigger automatic partition pruning, and PostgreSQL doesn't read April or May data at all when you ask for June.

**Result:** 1,831 ms → 32 ms. Zero indexes. Pure disk organisation.

```
telemetry_logs (parent — logical router)
├── telemetry_logs_m1  (April)
├── telemetry_logs_m2  (May)
└── telemetry_logs_m3  (June)  ← only this gets touched for June queries
```

---

### Milestone 4 — B-Tree vs BRIN Indexing
**Problem:** Which index is right for time-series telemetry data — and what does the tradeoff actually look like in practice?

**Benchmark:**

| Index Type | Columns | Size | Query Time |
|---|---|---|---|
| Composite B-Tree | `(tenant_id, status, created_at)` | 1,776 kB | 1.4 ms |
| BRIN | `(created_at)` | 24 kB | ~30 ms (forced) |

**Finding:** BRIN is 74x smaller but loses on granular tenant queries. It tracks min/max per 1MB block range — useful for full time-range scans, not for filtering by `tenant_id + status`. The B-Tree's Bitmap Index Scan wins because it maps exact row locations.

Column order in the B-Tree matters: `tenant_id` first (equality), `status` second (equality), `created_at` last (range). Reversing this order breaks the index's effectiveness.

---

### Milestone 5 — Pre-Aggregated Rollup Table
**Problem:** Running `COUNT` and `AVG` across millions of rows at query time is expensive for dashboard endpoints that run constantly.

**Solution:** A batch job pre-computes metrics and stores them in `daily_telemetry_rollups`, keyed by `(log_date, tenant_id, status)`. Dashboard queries read 3 rows instead of millions.

**Result:** 1,831 ms → 0.061 ms. The planner used 25kB of memory. The query was done before it started.

---

### Milestone 6 — Intelligent Query Routing (API)
The Express API routes requests to the appropriate database layer based on what's being asked.

```
Incoming Request
├── /analytics/dashboard  → daily_telemetry_rollups  (0.061ms — pre-aggregated)
├── /analytics/realtime   → telemetry_logs            (1.4ms — partition + B-Tree)
└── /telemetry [POST]     → telemetry_logs via PgBouncer (high-throughput ingestion)
```

---

### Milestone 7 — Security Hardening
- `helmet` — HTTP header sanitisation (XSS, clickjacking, MIME sniffing)
- `hpp` — blocks parameter pollution on query filters like `tenant_id`
- 10kB payload cap on ingestion endpoints — prevents memory exhaustion via large body attacks

---

## API Reference

| Method | Endpoint | Source | Use Case |
|---|---|---|---|
| `GET` | `/api/v1/analytics/dashboard` | Rollup table | Dashboard charts, date-range trends |
| `GET` | `/api/v1/analytics/realtime` | Partitioned fact table | Live diagnostics, recent lookbacks |
| `GET` | `/api/v1/tenants/:id/status` | Partitioned fact table | 7-day status distribution |
| `POST` | `/api/v1/telemetry` | Partitioned fact table | Device telemetry ingestion |

### Quick Start

```bash
# Clone and install
git clone https://github.com/anooptechie/multi-tenant-analytics
cd multi-tenant-analytics
npm install

# Configure environment
cp .env.example .env
# Set DATABASE_URL in .env

# Deploy schema
node schema.js

# Seed 15M records (~83 seconds)
node seeder.js

# Start the API
node index.js
```

---

## Infrastructure

- **EC2:** t3.medium (2 vCPU, 4GB RAM), 20GB gp3 EBS
- **PostgreSQL tuning:** `shared_buffers = 1GB`, `effective_cache_size = 3GB`, `maintenance_work_mem = 256MB`
- **PgBouncer:** Transaction pool mode, port 6432
- **OS:** Ubuntu 24.04 LTS
