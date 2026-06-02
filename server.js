const express = require('express');
const { Pool } = require('pg');
const helmet = require('helmet');
const hpp = require('hpp');
require('dotenv').config();

const app = express();
const PORT = process.env.PORT || 3000;

// ==========================================
// SECURITY & BOUNDARY ENFORCEMENT MIDDLEWARE
// ==========================================
app.use(helmet());                 // Sets protective HTTP headers
app.use(express.json({ limit: '10kb' })); // Guard against large payload DoS attacks
app.use(hpp());                    // Prevents HTTP Parameter Pollution attacks

// Connect securely via the PgBouncer Proxy port (6432)
const pool = new Pool({
  connectionString: process.env.DATABASE_URL.replace(':5432/', ':6432/')
});

// Log proxy connection pool health updates
pool.on('error', (err) => console.error('⚙️ Unexpected PgBouncer proxy error:', err));

// ==========================================
// 1. DASHBOARD ENDPOINT (Microsecond Layer)
// ==========================================
// Targets pre-aggregated daily summaries for high-level metrics
app.get('/api/v1/analytics/dashboard', async (req, res, next) => {
  try {
    const { tenant_id, start_date, end_date } = req.query;

    // Boundary Enforcement: Validate parameters exist
    if (!tenant_id || !start_date || !end_date) {
      return res.status(400).json({ error: 'Missing tenant_id, start_date, or end_date parameters.' });
    }

    const query = `
      SELECT log_date, status, total_logs, avg_cpu_utilization, avg_mem_utilization
      FROM daily_telemetry_rollups
      WHERE tenant_id = $1 
        AND log_date >= $2 AND log_date <= $3
      ORDER BY log_date DESC, status ASC;
    `;
    
    const { rows } = await pool.query(query, [parseInt(tenant_id, 10), start_date, end_date]);
    res.json({ status: 'success', data_source: 'pre_aggregated_rollups', results: rows.length, data: rows });
  } catch (err) {
    next(err);
  }
});

// ==========================================
// 2. REALTIME ENDPOINT (Granular Index Layer)
// ==========================================
// Uses Partition Pruning and B-Tree indexes for recent data lookups
app.get('/api/v1/analytics/realtime', async (req, res, next) => {
  try {
    const { tenant_id, hours_back } = req.query;

    if (!tenant_id) {
      return res.status(400).json({ error: 'tenant_id is required.' });
    }

    const lookback = parseInt(hours_back, 10) || 1;
    const query = `
      SELECT id, device_id, cpu_utilization, memory_utilization, status, created_at
      FROM telemetry_logs
      WHERE tenant_id = $1
        AND created_at >= NOW() - $2 * INTERVAL '1 hour'
      ORDER BY created_at DESC
      LIMIT 100;
    `;

    const { rows } = await pool.query(query, [parseInt(tenant_id, 10), lookback]);
    res.json({ status: 'success', data_source: 'partitioned_fact_table', results: rows.length, data: rows });
  } catch (err) {
    next(err);
  }
});

// ==========================================
// 3. TENANT DISTRIBUTION ENDPOINT
// ==========================================
// Tracks operational health metrics for the trailing 7 days
app.get('/api/v1/tenants/:id/status', async (req, res, next) => {
  try {
    const tenantId = parseInt(req.params.id, 10);
    
    const query = `
      SELECT status, COUNT(*) as count
      FROM telemetry_logs
      WHERE tenant_id = $1
        AND created_at >= NOW() - INTERVAL '7 days'
      GROUP BY status;
    `;

    const { rows } = await pool.query(query, [tenantId]);
    res.json({ status: 'success', tenant_id: tenantId, distribution: rows });
  } catch (err) {
    next(err);
  }
});

// ==========================================
// 4. INGESTION DATA PIPELINE ENDPOINT
// ==========================================
// High-throughput entry point mapping directly to connection proxies
app.post('/api/v1/telemetry', async (req, res, next) => {
  try {
    const { tenant_id, device_id, cpu_utilization, memory_utilization, status } = req.body;

    // Structural validation constraint checks
    if (tenant_id === undefined || device_id === undefined || !status) {
      return res.status(400).json({ error: 'Missing mandatory payload fields.' });
    }

    const query = `
      INSERT INTO telemetry_logs (tenant_id, device_id, cpu_utilization, memory_utilization, status, created_at)
      VALUES ($1, $2, $3, $4, $5, CURRENT_TIMESTAMP)
      RETURNING id, created_at;
    `;

    const { rows } = await pool.query(query, [
      parseInt(tenant_id, 10), 
      parseInt(device_id, 10), 
      parseFloat(cpu_utilization), 
      parseFloat(memory_utilization), 
      String(status).toUpperCase()
    ]);
    
    res.status(201).json({ status: 'accepted', record: rows[0] });
  } catch (err) {
    next(err);
  }
});

// ==========================================
// GLOBAL APPLICATION ERROR BOUNDARY
// ==========================================
app.use((err, req, res, next) => {
  console.error('⚙️ API Error Boundary Triggered:', err.message);
  res.status(500).json({ error: 'Internal Server Error', security_boundary: true });
});

app.listen(PORT, () => {
  console.log(`🚀 Production API server listening via PgBouncer on port ${PORT}`);
});
