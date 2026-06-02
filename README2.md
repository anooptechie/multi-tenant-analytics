---

## 💎 Technical Specifications by Milestone

### Milestone 1: High-Velocity Streamed Ingestion Engine
* **Core Mechanics:** Bypasses standard application-overhead row inserts by buffering mock telemetry linearly into temporary disk-allocated Tab-Separated Value (TSV) structures. Data is piped straight into PostgreSQL using the low-overhead binary `COPY` protocol via an asynchronous Node.js `pg-copy-streams` pipeline.
* **Database Action:** Disables transactional line-by-line locking overhead, executing bulk memory-to-disk block writes.
* **Performance Metric:** Total ingestion duration for 15,000,000 rows dropped from **236.68 seconds** to **83.71 seconds** (a **2.8x raw throughput acceleration**).

### Milestone 2: Proxy Connection Layer (PgBouncer)
* **Core Mechanics:** Intercepts direct application database socket requests on port `6432` and regulates traffic down to port `5432` to mitigate heavy process fork overhead inside PostgreSQL.
* **Configuration Profile (`pgbouncer.ini`):**
  * `pool_mode = transaction` (Instantly releases server worker threads back to the pool upon individual transaction completion).
  * `max_client_conn = 1000` (Enforces high concurrent client boundaries).
  * `default_pool_size = 20` (Constrains active server backend processes to an optimized thread pool).
* **Database Action:** Eradicates backend connection memory allocation thrashing under concurrent query spikes.

### Milestone 3: Physical Range Partitioning Layout
* **Core Mechanics:** Segregates a flat 15M row dataset into independent monthly sub-tables anchored to the `created_at` timestamp column. The parent logical table (`telemetry_logs`) serves purely as a structural router.
* **Database Action:** Automatically invokes **Partition Pruning**. The query compiler assesses incoming date filters and drops non-matching partition tables (`telemetry_logs_m1` for April, `telemetry_logs_m2` for May) out of the scan path before executing reads.
* **Performance Metric:** Query execution cost drops from **1,831.259 ms** to **32.573 ms** (a **56x speedup** derived strictly from physical disk organization).

### Milestone 4: Indexing Strategies (Composite B-Tree vs. BRIN)
* **Core Mechanics:** Deploys and benchmarks two contrasting indexing models within the active monthly tablespace block (`telemetry_logs_m3`) to measure storage overhead against traversal speeds:
  1. *Composite B-Tree:* Grouped on `(tenant_id, status, created_at)`. Maps exact row storage addresses. Footprint: **1,776 kB**.
  2. *Block Range Index (BRIN):* Anchored on `(created_at)`. Tracks ranges across 1MB block configurations. Footprint: **24 kB** (a **74x storage saving savings delta**).
* **Database Action:** The query planner bypasses lossy BRIN range scans for granular high-traffic queries because the exact page filtering offered by a B-Tree Bitmap Scan limits CPU evaluation loops.
* **Performance Metric:** Traversal time drops down to **1.400 ms** using the composite B-Tree setup.

### Milestone 5: Pre-Aggregated Summary Rollups
* **Core Mechanics:** Implements a batch-oriented compilation pipeline that condenses millions of fine-grained transactional events into explicit summary states within a specialized data cache table (`daily_telemetry_rollups`).
* **Database Action:** Translates live, compute-heavy aggregate operations (`COUNT`, `AVG`) into standard single-row index reads by grouping metrics cleanly by `(log_date, tenant_id, status)`.
* **Performance Metric:** Analytical data access scales down from seconds to **0.061 ms (61 Microseconds)** (a **30,000x optimization leap** over baseline tables).

### Milestone 6: Intelligent Query Performance Routing (API)
* **Core Mechanics:** Connects Express.js router channels directly to specific database layers depending on requested query data density:
  * *High-Resolution Diagnostics (`/api/v1/analytics/realtime`):* Directly targets the logical `telemetry_logs` fact table, enforcing partition pruning constraints for immediate live log streams.
  * *Historical Trends (`/api/v1/analytics/dashboard`):* Routes directly to the condensed cache table (`daily_telemetry_rollups`), extracting status-segregated analytics seamlessly.
* **Database Action:** Segregates heavy transactional ingestion processes from computational analytical reporting pipelines.

### Milestone 7: Route Hardening & Edge Security
* **Core Mechanics:** Deploys strict middleware validation points across the application router interface:
  * *HTTP Header Sanitization (`helmet`):* Drops cross-site scripting (XSS) and clickjacking injection attempts at the interface border.
  * *Parameter Pollution Defenses (`hpp`):* Validates queries against array pollution vectors targeting sensitive filters like `tenant_id`.
  * *Ingestion Bounds:* Caps request bodies at a strict **10kB size limit** to block memory exhaustion vectors on the high-throughput pipeline.

---

## 📊 Performance Ledger Overview

| Milestone Stage | Strategy Implemented | Active Index Size | System Rows Evaluated | Analytical Query Speed | Cumulative Velocity Gain |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Milestone 1** | Raw Flat Heap Table | 0 MB | 15,000,000 | 1,831.259 ms | *Baseline Reference* |
| **Milestone 3** | Range Partitioning | 0 MB | ~5,000,000 | 32.573 ms | **56x Performance Gain** |
| **Milestone 4** | Composite B-Tree | 1.77 MB | 380 | 1.400 ms | **1,300x Performance Gain** |
| **Milestone 5** | Pre-Aggregated Rollups | 24 KB (Summary) | **3** | **0.061 ms (61 μs)** | **30,000x Performance Gain** |

---

## 🔌 API Reference Matrix

| Method | Endpoint | Data Source Layer | Parameters Required | Target Core Use Case |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/api/v1/analytics/dashboard` | `daily_telemetry_rollups` | `tenant_id`, `start_date`, `end_date` | Executive reporting charts, wide trend tracking |
| `GET` | `/api/v1/analytics/realtime` | `telemetry_logs` (Fact Table) | `tenant_id`, `hours_back` | Live hardware system diagnostics |
| `GET` | `/api/v1/tenants/:id/status` | `telemetry_logs` (Fact Table) | `id` (URL Router Param) | Weekly operational health distribution |
| `POST` | `/api/v1/telemetry` | `telemetry_logs` (Fact Table) | `tenant_id`, `device_id`, `status`, payloads | High-velocity system metrics ingestion streaming |
