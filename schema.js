const { Pool } = require('pg');
require('dotenv').config();

// Connect to PgBouncer pool on port 6432 instead of native Postgres!
const pool = new Pool({ 
  connectionString: process.env.DATABASE_URL.replace(':5432/', ':6432/') 
});

const ddl = `
  DROP TABLE IF EXISTS telemetry_logs CASCADE;
  DROP TABLE IF EXISTS devices CASCADE;
  DROP TABLE IF EXISTS tenants CASCADE;

  -- 1. Core Dimension Tables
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

  -- 2. Partitioned Fact Table (The Parent Wrapper)
  CREATE TABLE telemetry_logs (
      id BIGINT GENERATED ALWAYS AS IDENTITY,
      tenant_id INT NOT NULL,
      device_id INT NOT NULL,
      cpu_utilization NUMERIC(5, 2),
      memory_utilization NUMERIC(5, 2),
      status VARCHAR(15) NOT NULL,
      created_at TIMESTAMP NOT NULL,
      PRIMARY KEY (id, created_at) -- Partition key must be part of the primary key!
  ) PARTITION BY RANGE (created_at);

  -- 3. Physical Sub-Table Partitions (3-Month Range)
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
