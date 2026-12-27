const assert = require('node:assert/strict');
const { InMemorySpanExporter, SimpleSpanProcessor } = require('@opentelemetry/sdk-trace-base');
const { NodeSDK } = require('@opentelemetry/sdk-node');
const { SpanKind, trace } = require('@opentelemetry/api');
const exporter = new InMemorySpanExporter();
const sdk = new NodeSDK({ serviceName: 'job-worker', spanProcessors: [new SimpleSpanProcessor(exporter)] });
sdk.start();
const { processJob } = require('./job');
async function main() {
  const result = await processJob({ id: 'job-42', type: 'send-receipt', attempt: 2, queue: 'redis' }, async () => {
    const child = trace.getTracer('test').startSpan('smtp.send');
    child.end(); return 'done';
  });
  assert.equal(result, 'done');
  await assert.rejects(processJob({ id: 'job-43', type: 'send-receipt', attempt: 3, queue: 'redis' }, async () => { throw 'SMTP timeout'; }), /SMTP timeout/);
  await new Promise((r) => setTimeout(r, 50));
  const spans = exporter.getFinishedSpans();
  const jobs = spans.filter((s) => s.name === 'process job');
  assert.equal(jobs.length, 2);
  assert.equal(jobs[0].kind, SpanKind.CONSUMER);
  assert.equal(jobs[0].attributes['messaging.destination.name'], 'redis');
  assert.equal(jobs[0].attributes['job.outcome'], 'succeeded');
  assert.equal(jobs[0].status.code, 1);
  const child = spans.find((s) => s.name === 'smtp.send');
  assert.equal(child.parentSpanContext.spanId, jobs[0].spanContext().spanId);
  assert.equal(jobs[1].attributes['job.outcome'], 'failed');
  assert.equal(jobs[1].attributes['job.attempt'], 3);
  assert.equal(jobs[1].attributes['error.type'], 'Error');
  assert.equal(jobs[1].status.code, 2);
  assert.equal(jobs[1].events[0].name, 'exception');
  console.log('PASS: consumer spans, child nesting, outcomes, and exception verified');
  await sdk.shutdown();
}
main().catch((e) => { console.error(e); process.exit(1); });
