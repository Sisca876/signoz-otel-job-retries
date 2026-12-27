// Send realistic retry traces to a real SigNoz instance for screenshots.
// Usage:
//   OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="https://ingest.<region>.signoz.cloud:443/v1/traces" \
//   SIGNOZ_INGESTION_KEY="<key>" node seed.js
// Self-hosted: OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="http://localhost:4318/v1/traces" node seed.js
require('./instrumentation');
const { trace } = require('@opentelemetry/api');
const { processJob } = require('./job');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const tracer = trace.getTracer('job-worker', '1.0.0');

async function child(name, ms, fail) {
  return tracer.startActiveSpan(name, async (span) => {
    await sleep(ms);
    if (fail) {
      const err = new Error('SMTP connection timed out');
      span.recordException(err);
      span.end();
      throw err;
    }
    span.end();
  });
}

// job-42: fails attempts 1-2 (SMTP timeout), succeeds attempt 3.
async function run() {
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      await processJob(
        { id: 'job-42', type: 'send-receipt', attempt, queue: 'redis' },
        async () => {
          await child('SELECT receipt', 40 + attempt * 15, false);
          await child('SMTP send', 120, attempt < 3);
        },
      );
    } catch { /* expected on attempts 1-2 */ }
  }
  // Background mix so group-by views are not empty.
  const mix = [
    ['send-receipt', 1, true], ['send-receipt', 2, false],
    ['generate-report', 1, false], ['generate-report', 1, true],
    ['generate-report', 2, true], ['generate-report', 3, false],
    ['resize-image', 1, false], ['resize-image', 1, false],
  ];
  let n = 100;
  for (const [type, attempt, fail] of mix) {
    try {
      await processJob({ id: `job-${n++}`, type, attempt, queue: 'redis' },
        async () => { await child('handler work', 30 + attempt * 20, fail); });
    } catch { /* expected */ }
  }
  await sleep(3000); // let the batch exporter flush
  console.log('Seed traces sent: job-42 attempts 1-3 plus 8 mixed jobs.');
  process.exit(0);
}
run();
