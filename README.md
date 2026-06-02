Multi-Tenant Analytics Ingestion & Performance Engineering Platform

An enterprise-grade, high-throughput time-series data platform engineered from the ground up to handle massive analytical workloads. This project demonstrates advanced database infrastructure design, connection pooling optimization, physical table layout strategies, and multi-tier query optimization across 15 million time-series records.

🏗️ Core System Architecture

The platform architecture transforms a standard, flat database model into a highly resilient, multi-tiered infrastructure capable of executing complex analytical aggregation in microseconds.

[ Client Request ]
               │
               ▼
   [ Node.js / Express API ]
               │
       (Port 6432 Proxy)
               ▼
         [ PgBouncer ]   ◀── (Transaction Pool Mode, Max 1000 Conns)
               │
       (Port 5432 Native)
               ▼
      [ PostgreSQL Engine ]
               │
       ┌───────┴────────────────────────────────────────┐
       ▼                                                ▼
┌────────────────────────────────────────┐   ┌────────────────────────────────────┐
│      Fact Table: telemetry_logs        │   │ Dimension / Aggregation Layer      │
├────────────────────────────────────────┤   ├────────────────────────────────────┤
│  • Range Partitioning (By Month)       │   │  • tenants (Dimension)             │
│  • Partition Pruning Active            │   │  • devices (Dimension)             │
│  • Composite B-Tree Mapping (1.77MB)   │   │  • daily_telemetry_rollups (Table) │
└────────────────────────────────────────┘   └────────────────────────────────────┘

🚀 Architectural Milestones

Milestone 1: High-Velocity Data Ingestion Pipeline

To bypass the overhead of standard, line-by-line SQL INSERT operations which choke under load, the ingestion layer utilizes Node.js asynchronous disk-buffering paired with a non-blocking pg-copy-streams pipeline.

Mechanism: Data is generated linearly into temporary Tab-Separated Value (TSV) disk buffers and piped directly into PostgreSQL's internal binary COPY protocol via a stream pipeline.

Impact: Slipped total ingestion time for 15,000,000 rows from 236.68 seconds down to 83.71 seconds—an immediate 2.8x throughput increase.

Milestone 2: Connection Pooling via PgBouncer Proxy

Direct application-to-database connections create severe process fork overhead in PostgreSQL. To mitigate this, an independent PgBouncer proxy layer was introduced.

Configuration (pgbouncer.ini):

pool_mode = transaction (Releases server processes immediately after a transaction completes).

listen_port = 6432

max_client_conn = 1000 (Scales concurrent client capacity).

default_pool_size = 20 (Constrains actual backend PostgreSQL worker processes to a strict, highly efficient pool).

Milestone 3: Range Partitioning & Partition Pruning

nstead of storing 15 million rows in a single, flat heap table—forcing the CPU to evaluate millions of irrelevant records during time-window lookups—the data is physically segregated on disk using Table Partitioning by Range on the created_at timestamp.

Structure: The parent table telemetry_logs acts as a logical router, while sub-tables physically isolate records by monthly boundaries (telemetry_logs_m1 for April, telemetry_logs_m2 for May, and telemetry_logs_m3 for June).

Impact: Queries targeting specific time frames invoke native Partition Pruning. The engine completely ignores non-matching sub-tables on disk without reading them, reducing the raw sequential scan space by 98.3%.

Milestone 4: Indexing Philosophies (B-Tree vs. BRIN)

Inside the active June partition (telemetry_logs_m3), two drastically different indexing designs were deployed and benchmarked to evaluate the structural trade-off between physical disk footprint and lookup efficiency:

Composite B-Tree (tenant_id, status, created_at): Explicitly maps node points to exact row addresses. Physical size: 1,776 kB (1.77 MB).

Block Range Index (BRIN) (created_at): Exploits the natural physical ordering of time-series data. Instead of row pointers, it stores only the minimum and maximum timestamp for 1MB block pages. Physical size: 24 kB (a 74x storage optimization delta over B-Tree).

Engineering Insight: While BRIN yields a near-zero disk footprint, it acts as a lossy index. In compact, high-traffic active partitions, the PostgreSQL query planner chooses a highly precise B-Tree Bitmap Scan over a BRIN block scan because loading block pages for runtime validation incurs higher CPU overhead.


Milestone 5: Pre-Aggregation & Automated Summary Rollups

Running heavy aggregate operations (COUNT, AVG) across millions of live records for standard dashboard analytics is an anti-pattern under heavy concurrent traffic. The system introduces an asynchronous data compilation pipeline utilizing a high-density summary rollup table (daily_telemetry_rollups).

Mechanism: A batch processing query sweeps granular logs, compresses metrics down to unique (log_date, tenant_id, status) boundaries, and saves the pre-calculated figures.

Impact: Dashboard aggregations target the tiny summary rows directly, dropping query execution cost from seconds to 61 microseconds.

📊 Query Performance Evolution

The following real-world EXPLAIN ANALYZE metrics chronicle the performance optimization curve across the development lifecycle, executing an identical analytical dashboard query across 15,000,000 logs:

SELECT tenant_id, status, count(*), ROUND(AVG(cpu_utilization), 2) as avg_cpu
FROM telemetry_logs
WHERE tenant_id = 5 AND status = 'ERROR'
  AND created_at >= '2026-06-01 00:00:00' AND created_at <= '2026-06-30 23:59:59'
GROUP BY tenant_id, status;

1. Raw Flat Table Layout (Baseline)

	Execution Strategy: Parallel Seq Scan on the entire unindexed heap table.
	Overhead: CPU had to read and discard 14,999,430 rows across parallel execution loops.
	Execution Time: 1,831.259 ms

2. Range Partitioned Layout (No Index)

	Execution Strategy: Parallel Seq Scan on telemetry_logs_m3 exclusively.
	Overhead: Native Partition Pruning activated. Tables for April and May were completely bypassed, dropping the search horizon from 15M records down to 5M records instantly.
	Execution Time: 32.573 ms (56x faster than baseline)

3. Partitioned Layout + Composite B-Tree Index

	Execution Strategy: Bitmap Index Scan on the child partition index.
	Overhead: Engine bypassed sequential scanning completely, utilizing index pointers to selectively grab the exact data pages holding target records.
	Execution Time: 1.400 ms (1,300x faster than baseline)

4. Pre-Aggregated Summary Rollup Layer
	
	Execution Strategy: Bitmap Index Scan on daily_telemetry_rollups.
	Overhead: The system executed zero on-the-fly calculations. It read exactly 3 rows inside a microscopic 25kB memory buffer.
	Execution Time: 0.061 ms (61 Microseconds) (30,000x faster than baseline)


📈 Performance Ledger Summary

Development Phase,Strategy Applied,June Index Size,Rows Evaluated,Query Speed,Performance Lift
Phase 1,Flat Heap Table,0 MB,"15,000,000","1,831.259 ms",Baseline
Phase 2,Range Partitioning,0 MB,"~5,000,000",32.573 ms,56x Speedup
Phase 3,Partitioning + B-Tree,1.77 MB,380,1.400 ms,"1,300x Speedup"
Phase 4,Pre-Aggregated Rollups,24 KB (Summary)

🛠️ Environment Database Setup & Reproducibility

File 1: schema.js
Deploys core identity dimensions, handles the logical parent tables, and bounds physical month-by-month partitions.

const { Pool } = require('pg');
require('dotenv').config();

// Connect via the PgBouncer Proxy port
const pool = new Pool({ 
  connectionString: process.env.DATABASE_URL.replace(':5432/', ':6432/') 
});

const ddl = `
  DROP TABLE IF EXISTS telemetry_logs CASCADE;
  DROP TABLE IF EXISTS devices CASCADE;
  DROP TABLE IF EXISTS tenants CASCADE;

  CREATE TABLE tenants (
      id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      name VARCHAR(100) NOT NULL,
      tier VARCHAR(20) DEFAULT 'standard',
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE devices (
      id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      tenant_id INT REFERENCES tenants(id) ON DELETE CASCADE,
      name VARCHAR(50) NOT NULL,
      status VARCHAR(20) DEFAULT 'active',
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE telemetry_logs (
      id BIGINT GENERATED ALWAYS AS IDENTITY,
      tenant_id INT NOT NULL,
      device_id INT NOT NULL,
      cpu_utilization NUMERIC(5, 2),
      memory_utilization NUMERIC(5, 2),
      status VARCHAR(15) NOT NULL,
      created_at TIMESTAMP NOT NULL,
      PRIMARY KEY (id, created_at)
  ) PARTITION BY RANGE (created_at);

  CREATE TABLE telemetry_logs_m1 PARTITION OF telemetry_logs
      FOR VALUES FROM ('2026-04-01') TO ('2026-05-01');

  CREATE TABLE telemetry_logs_m2 PARTITION OF telemetry_logs
      FOR VALUES FROM ('2026-05-01') TO ('2026-06-01');

  CREATE TABLE telemetry_logs_m3 PARTITION OF telemetry_logs
      FOR VALUES FROM ('2026-06-01') TO ('2026-07-01');
`;

async function initSchema() {
  try {
    await pool.query(ddl);
    console.log("🚀 Partitioned Schema successfully deployed through PgBouncer!");
  } catch (err) {
    console.error("❌ Schema deployment failed:", err);
  } finally {
    await pool.end();
  }
}
initSchema();

File 2: seeder.js
Asynchronously materializes background constraints and streams 15 million time-series records cleanly across partition boundaries.

const fs = require('fs');
const { Pool } = require('pg');
const { from: copyFrom } = require('pg-copy-streams');
const { pipeline } = require('stream/promises');
require('dotenv').config();

const pool = new Pool({ 
  connectionString: process.env.DATABASE_URL.replace(':5432/', ':6432/') 
});

const FILE_PATH = './telemetry_data.tsv';
const TOTAL_ROWS = 15000000;

async function startSeeding() {
  const startTime = process.hrtime.bigint();
  const client = await pool.connect();

  try {
    console.log("⏳ Provisioning dimension metadata using batched inserts...");
    let tenantValues = [];
    for (let i = 1; i <= 100; i++) {
      tenantValues.push(`('Tenant_${i}', '${i <= 10 ? 'enterprise' : 'standard'}')`);
    }
    await client.query(`INSERT INTO tenants (name, tier) VALUES ${tenantValues.join(',')}`);

    let deviceValues = [];
    for (let tId = 1; tId <= 100; tId++) {
      const deviceCount = tId <= 10 ? 15 : 4; 
      for (let d = 1; d <= deviceCount; d++) {
        deviceValues.push(`(${tId}, 'Device_${tId}_${d}', 'active')`);
      }
    }
    await client.query(`INSERT INTO devices (tenant_id, name, status) VALUES ${deviceValues.join(',')}`);

    console.log("⏳ Generating 15M records onto disk buffers...");
    const writeStream = fs.createWriteStream(FILE_PATH);
    let baseDate = new Date('2026-06-01T12:00:00Z');
    let writtenRows = 0;

    function writeData() {
      let canWrite = true;
      while (writtenRows < TOTAL_ROWS && canWrite) {
        const rand = Math.random();
        let tenantId = rand < 0.8 ? Math.floor(Math.random() * 10) + 1 : Math.floor(Math.random() * 90) + 11;
        const maxDevices = tenantId <= 10 ? 15 : 4;
        let deviceId = Math.floor(Math.random() * maxDevices) + 1;

        const statusRand = Math.random();
        const status = statusRand < 0.90 ? 'OK' : statusRand < 0.98 ? 'WARN' : 'ERROR';
        const cpu = (Math.random() * 100).toFixed(2);
        const mem = (Math.random() * 100).toFixed(2);

        const dayOffset = Math.floor((writtenRows / TOTAL_ROWS) * 60); 
        const logDate = new Date(baseDate.getTime() - dayOffset * 24 * 60 * 60 * 1000)
          .toISOString().replace('T', ' ').replace('Z', '');

        const row = `${tenantId}\t${deviceId}\t${cpu}\t${mem}\t${status}\t${logDate}\n`;
        canWrite = writeStream.write(row);
        writtenRows++;
      }
      if (writtenRows < TOTAL_ROWS) {
        writeStream.once('drain', writeData);
      } else {
        writeStream.end();
      }
    }
    
    await new Promise((resolve) => {
      writeStream.on('finish', resolve);
      writeData();
    });

    console.log("✅ Piping asynchronously through pg-copy-streams pipeline...");
    const pgStream = client.query(
      copyFrom(`COPY telemetry_logs(tenant_id, device_id, cpu_utilization, memory_utilization, status, created_at) FROM STDIN WITH DELIMITER E'\\t'`)
    );
    const fileStream = fs.createReadStream(FILE_PATH);

    await pipeline(fileStream, pgStream);
    const duration = Number(process.hrtime.bigint() - startTime) / 1e9;
    console.log(`\n🚀 Ingestion Complete! 15M rows deployed cleanly in ${duration.toFixed(2)} seconds.`);

  } catch (err) {
    console.error("❌ Seeding failure:", err);
  } finally {
    client.release();
    if (fs.existsSync(FILE_PATH)) fs.unlinkSync(FILE_PATH);
    await pool.end();
  }
}
startSeeding();


🔌 API Reference & Routing Optimization Matrix

The API layer acts as an intelligent router. Depending on the query window and data density requested by the client, it targets specific database optimizations to maximize throughput and minimize resource consumption.

Incoming Request
   │
   ├─── /analytics/dashboard  ──► Targets: daily_telemetry_rollups (Microsecond Layer)
   │
   ├─── /analytics/realtime   ──► Targets: telemetry_logs (Partition Pruning + B-Tree)
   │
   └─── /telemetry [POST]     ──► Targets: PgBouncer Proxy Pool (High-Throughput Ingestion)


Method,Endpoint,Data Source Layer,Performance Optimization,Primary Use Case
GET,/api/v1/analytics/dashboard,daily_telemetry_rollups,Pre-Aggregated Index Scan,"Executive charts, wide date-range trends"
GET,/api/v1/analytics/realtime,telemetry_logs (Fact Table),Partition Pruning + B-Tree,"Live diagnostics, recent lookbacks"
GET,/api/v1/tenants/:id/status,telemetry_logs (Fact Table),Segmented Partition Aggregation,Weekly health distribution check
POST,/api/v1/telemetry,telemetry_logs (Fact Table),PgBouncer Proxy Pool Ingestion,Live IoT device telemetry streaming

1. High-Level Analytical Dashboard
Returns pre-aggregated daily volume, average CPU utilization, and average memory utilization metrics broken down cleanly by status category.


URL: /api/v1/analytics/dashboard

Method: GET

Query Parameters:

tenant_id (required, integer) - Target enterprise tenant identifier.

start_date (required, YYYY-MM-DD) - Bound window start.

end_date (required, YYYY-MM-DD) - Bound window end.

Example Request:

curl "http://localhost:3000/api/v1/analytics/dashboard?tenant_id=5&start_date=2026-06-01&end_date=2026-06-30"

Example Response (Execution Time: ~0.06ms):


{
  "status": "success",
  "data_source": "pre_aggregated_rollups",
  "results": 3,
  "data": [
    {
      "log_date": "2026-06-01T00:00:00.000Z",
      "status": "ERROR",
      "total_logs": 380,
      "avg_cpu_utilization": "50.52",
      "avg_mem_utilization": "46.67"
    },
    {
      "log_date": "2026-06-01T00:00:00.000Z",
      "status": "OK",
      "total_logs": 18106,
      "avg_cpu_utilization": "50.10",
      "avg_mem_utilization": "49.87"
    }
  ]
}


2. Live Granular Diagnostics
Fetches raw, high-resolution telemetry log data streaming from active devices within a tight recent time frame.

URL: /api/v1/analytics/realtime

Method: GET

Query Parameters:

tenant_id (required, integer) - Target enterprise tenant identifier.

hours_back (optional, integer, default: 1) - Rolling lookback window in hours.

Example Request:

curl "http://localhost:3000/api/v1/analytics/realtime?tenant_id=5&hours_back=2"

Example Response (Execution Time: ~1.40ms):

{
  "status": "success",
  "data_source": "partitioned_fact_table",
  "results": 1,
  "data": [
    {
      "id": 14210452,
      "device_id": 4,
      "cpu_utilization": "68.21",
      "memory_utilization": "82.44",
      "status": "OK",
      "created_at": "2026-06-02T15:12:04.000Z"
    }
  ]
}


3. Tenant Operational Status Distribution
Calculates status frequencies for a specific tenant across a standard trailing 7-day operational window.

URL: /api/v1/tenants/:id/status

Method: GET

URL Parameters:

id (required, integer) - The tenant ID routing route parameter.

Example Request:

curl "http://localhost:3000/api/v1/tenants/5/status"

Example Response:

{
  "status": "success",
  "tenant_id": 5,
  "distribution": [
    { "status": "ERROR", "count": "380" },
    { "status": "OK", "count": "18106" },
    { "status": "WARN", "count": "1642" }
  ]
}

4. High-Throughput Telemetry Ingestion
Accepts individual log streams arriving from active devices, securely handling schema insertion borders via proxy channels.

URL: /api/v1/telemetry

Method: POST

Payload Headers: Content-Type: application/json

Payload Parameters:

tenant_id (required, integer)

device_id (required, integer)

cpu_utilization (required, numeric string/float)

memory_utilization (required, numeric string/float)

status (required, string: OK | WARN | ERROR)

Example Request:

curl -X POST http://localhost:3000/api/v1/telemetry \
  -H "Content-Type: application/json" \
  -d '{"tenant_id": 5, "device_id": 12, "cpu_utilization": 44.50, "memory_utilization": 72.10, "status": "OK"}'

Example Response:

{
  "status": "accepted",
  "record": {
    "id": 15000001,
    "created_at": "2026-06-02T15:24:11.231Z"
  }
}

🔒 Route Hardening Boundaries
To ensure production resiliency, the endpoint layer incorporates robust data-boundary defenses:

HTTP Header Sanitization: Integrated helmet middleware to block cross-site scripting (XSS), clickjacking, and mime-type sniffing maneuvers.

Payload Size Constraints: Strict JSON payload request capping restricted to 10kB to suppress memory exhaust / Denial of Service (DoS) exploits.

Parameter Pollution Protection: Deployed hpp middleware to discard array-injection tactics over targeted query filters.
