const fs = require('fs');
const { Pool } = require('pg');
const { from: copyFrom } = require('pg-copy-streams');
const { pipeline } = require('stream/promises');
require('dotenv').config();

// Connect through the PgBouncer Proxy
const pool = new Pool({ 
  connectionString: process.env.DATABASE_URL.replace(':5432/', ':6432/') 
});

const FILE_PATH = './telemetry_data.tsv';
const TOTAL_ROWS = 15000000;
const BATCH_SIZE = 50000;

async function startSeeding() {
  const startTime = process.hrtime.bigint();
  const client = await pool.connect();

  try {
    console.log("⏳ Step 1: Provisioning metadata using batched inserts...");
    
    // Batch Insert Tenants
    let tenantValues = [];
    for (let i = 1; i <= 100; i++) {
      const tier = i <= 10 ? 'enterprise' : 'standard';
      tenantValues.push(`('Tenant_${i}', '${tier}')`);
    }
    await client.query(`INSERT INTO tenants (name, tier) VALUES ${tenantValues.join(',')}`);

    // Batch Insert Devices
    let deviceValues = [];
    for (let tId = 1; tId <= 100; tId++) {
      const deviceCount = tId <= 10 ? 15 : 4; 
      for (let d = 1; d <= deviceCount; d++) {
        deviceValues.push(`(${tId}, 'Device_${tId}_${d}', 'active')`);
      }
    }
    await client.query(`INSERT INTO devices (tenant_id, name, status) VALUES ${deviceValues.join(',')}`);
    console.log("✅ Core dimensions populated.");

    console.log("⏳ Step 2: Generating 15M records onto temporary disk buffers...");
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

        // Skew dates linearly backwards across 3 partition windows
        const dayOffset = Math.floor((writtenRows / TOTAL_ROWS) * 60); 
        const logDate = new Date(baseDate.getTime() - dayOffset * 24 * 60 * 60 * 1000)
          .toISOString().replace('T', ' ').replace('Z', '');

        const row = `${tenantId}\t${deviceId}\t${cpu}\t${mem}\t${status}\t${logDate}\n`;
        canWrite = writeStream.write(row);
        writtenRows++;

        if (writtenRows % 1000000 === 0) {
          console.log(`   Processed: ${writtenRows / 1000000}M rows...`);
        }
      }

      if (writtenRows < TOTAL_ROWS) {
        writeStream.once('drain', writeData);
      } else {
        writeStream.end();
      }
    }
    
    // Start generating data
    await new Promise((resolve) => {
      writeStream.on('finish', resolve);
      writeData();
    });

    console.log("✅ CSV generation finished. Piping asynchronously through pg-copy-streams pipeline...");
    
    const pgStream = client.query(
      copyFrom(`COPY telemetry_logs(tenant_id, device_id, cpu_utilization, memory_utilization, status, created_at) FROM STDIN WITH DELIMITER E'\\t'`)
    );
    const fileStream = fs.createReadStream(FILE_PATH);

    await pipeline(fileStream, pgStream);

    const endTime = process.hrtime.bigint();
    const duration = Number(endTime - startTime) / 1e9;
    console.log(`\n🚀 Ingestion Complete! 15M rows deployed cleanly via PgBouncer in ${duration.toFixed(2)} seconds.`);

  } catch (err) {
    console.error("❌ Seeding failure:", err);
  } finally {
    client.release();
    if (fs.existsSync(FILE_PATH)) fs.unlinkSync(FILE_PATH);
    await pool.end();
  }
}

startSeeding();
