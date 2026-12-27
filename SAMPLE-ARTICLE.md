# Trace Background Job Retries in Node.js with OpenTelemetry and SigNoz

Most SigNoz Node.js guides trace an HTTP request. A queue worker is different: there is no request, the same job runs several times, and success on attempt three can hide two failures. This tutorial traces that retry semantics, not just the handler.

You will instrument a Node.js worker so every attempt becomes a SigNoz span with type, attempt, queue, and outcome—then answer which types fail most, whether retries succeed, and how long attempts take.

## Why job attempts belong in traces

Logs say an error happened. A span shows duration, try one or five, and what happened inside; database/HTTP/SMTP calls become child spans.

Three attributes do most of the work in this setup:

- `job.type` separates receipt emails from report generation, so one noisy job type does not hide another.
- `job.attempt` shows whether failures cluster on first attempts, which usually means a bad payload, or on later attempts, which usually means a struggling dependency.
- `job.outcome` lets you count successes and failures without parsing log messages.

Keep values low-cardinality; a user email or payload inflates storage and can leak data. Job ID is the exception — hash it if it embeds user data.

## Prerequisites

You need the following before you start:

- Node.js 20 or later. The sample was tested on Node.js 24.
- A SigNoz Cloud account, or a self-hosted SigNoz instance reachable from your worker.
- An existing job handler function. This tutorial wraps a handler; it does not depend on a specific queue library, so it works with BullMQ, Bee-Queue, or a hand-rolled Redis consumer.

## Step 1: Install the OpenTelemetry packages

Run this command in your worker project to install the API your code calls, the Node.js SDK that collects spans, and the OTLP HTTP exporter that sends them to SigNoz:

```bash
npm install @opentelemetry/api@1.9.0 @opentelemetry/sdk-node@0.200.0 @opentelemetry/exporter-trace-otlp-http@0.200.0
```

The versions are pinned because the OpenTelemetry JavaScript packages release together, and mixing majors across the API, SDK, and exporter is a common source of "no spans arrive" bugs. Pin a matching set, then upgrade the set together.

## Step 2: Start the SDK before your worker code

Create `instrumentation.js`. This file starts the SDK and must be loaded before the modules you want to trace, because auto-instrumentation patches libraries as they are imported:

```js
const { NodeSDK } = require('@opentelemetry/sdk-node');
const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-http');

const sdk = new NodeSDK({
  serviceName: process.env.OTEL_SERVICE_NAME || 'job-worker',
  traceExporter: new OTLPTraceExporter({
    url: process.env.OTEL_EXPORTER_OTLP_TRACES_ENDPOINT,
    headers: process.env.SIGNOZ_INGESTION_KEY
      ? { 'signoz-ingestion-key': process.env.SIGNOZ_INGESTION_KEY }
      : {},
  }),
});

sdk.start();

for (const signal of ['SIGTERM', 'SIGINT']) {
  process.on(signal, async () => {
    await sdk.shutdown();
    process.exit(0);
  });
}
```

Keep the ingestion key in an environment variable, never source. Signal handlers flush buffered spans before exit; without them, deploys drop the last batch—often failed attempts.

Load the file first in your entry point, before requiring your queue or handler modules:

```js
require('./instrumentation');
```

## Step 3: Point the exporter at SigNoz

Set the endpoint for your SigNoz deployment. For SigNoz Cloud, use the ingestion endpoint for your region and set your ingestion key:

```bash
export OTEL_SERVICE_NAME="job-worker"
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="https://ingest.<region>.signoz.cloud:443/v1/traces"
export SIGNOZ_INGESTION_KEY="<your-ingestion-key>"
```

Replace `<region>` with the region shown in your SigNoz Cloud settings. For a self-hosted SigNoz on the same machine, the OTLP HTTP endpoint is local and needs no key:

```bash
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="http://localhost:4318/v1/traces"
```

## Step 4: Wrap each job attempt in a span

Create `job.js`. The wrapper starts one span per attempt, stamps the job attributes on it, records the exception if the handler throws, and always ends the span:

```js
const { SpanKind, SpanStatusCode, trace } = require('@opentelemetry/api');

const tracer = trace.getTracer('job-worker', '1.0.0');

async function processJob(job, handler) {
  if (!job || typeof handler !== 'function') throw new TypeError('job and handler are required');
  return tracer.startActiveSpan('process job', { kind: SpanKind.CONSUMER }, async (span) => {
    span.setAttributes({
      'messaging.operation.name': 'process',
      'messaging.destination.name': job.queue,
      'messaging.message.id': String(job.id),
      'job.type': job.type,
      'job.attempt': job.attempt,
      'job.queue': job.queue,
    });
    try {
      const result = await handler(job);
      span.setAttribute('job.outcome', 'succeeded');
      span.setStatus({ code: SpanStatusCode.OK });
      return result;
    } catch (error) {
      const err = error instanceof Error ? error : new Error(String(error));
      span.recordException(err);
      span.setAttributes({ 'job.outcome': 'failed', 'error.type': err.name });
      span.setStatus({ code: SpanStatusCode.ERROR, message: err.message });
      throw error;
    } finally { span.end(); }
  });
}
module.exports = { processJob };
```

The span is a `CONSUMER` span and carries `messaging.*` attributes, so SigNoz and other OpenTelemetry tools recognise queue processing; `job.*` adds retry semantics no standard attribute covers. The wrapper rethrows the original value—even a non-`Error`—so queue retry/backoff is unchanged: instrumentation observes behaviour, it does not change it. Each attempt is its own trace, correlated by `messaging.message.id`; do not force attempts into one trace that stays open for hours.

`startActiveSpan` also makes this span the active context while the handler runs. If you add OpenTelemetry auto-instrumentation for HTTP or database clients, those child spans nest under `process job` automatically, which is how you later prove that a slow attempt was waiting on SMTP rather than on your own code.

Call the wrapper wherever your queue delivers a job:

```js
const { processJob } = require('./job');

queue.process(async (job) => {
  return processJob(
    { id: job.id, type: job.name, attempt: job.attemptsMade + 1, queue: 'redis' },
    () => sendReceipt(job.data),
  );
});
```

Field names differ by library (BullMQ: `attemptsMade`); pass a stable ID, type, and one-based attempt.

## Step 5: Verify the spans before you trust the dashboard

Before deploying, prove the wrapper records what you expect with an in-memory exporter. This test runs one succeeding job and one failing job, then asserts on the finished spans:

Install the matching in-memory exporter as a dev dependency; the test passes `spanProcessors` so spans stay local:

```bash
npm install --save-dev @opentelemetry/sdk-trace-base@2.0.0
```

Save the full test as `test.js` (key assertions below) and run `node test.js`:

```js
const assert = require('node:assert/strict');
const { InMemorySpanExporter, SimpleSpanProcessor } = require('@opentelemetry/sdk-trace-base');
const { NodeSDK } = require('@opentelemetry/sdk-node');
const { SpanKind } = require('@opentelemetry/api');
const exporter = new InMemorySpanExporter();
const sdk = new NodeSDK({ serviceName: 'job-worker', spanProcessors: [new SimpleSpanProcessor(exporter)] });
sdk.start();
const { processJob } = require('./job');
// Run one success (with a child span) and one non-Error failure, then:
const jobs = exporter.getFinishedSpans().filter((s) => s.name === 'process job');
assert.equal(jobs[0].kind, SpanKind.CONSUMER);
assert.equal(jobs[0].attributes['job.outcome'], 'succeeded');
assert.equal(jobs[1].attributes['job.attempt'], 3);
assert.equal(jobs[1].events[0].name, 'exception');
console.log('PASS: consumer spans, child nesting, outcomes, and exception verified');
```

Expected output, reproduced on Node.js v24.22.1 with the pinned packages above:

```text
PASS: consumer spans, child nesting, outcomes, and exception verified
```

That line is evidence, not decoration: assertions prove consumer kind, queue destination, both outcomes, attempt `3`, exception event, non-`Error` handling, and a child span nested under the job span. Read spans before `sdk.shutdown()`, because shutdown clears the in-memory exporter.

## Step 6: Read retry behaviour in SigNoz

Open **Traces Explorer**, choose the **Table** view (aggregation and Group By live in Table/Time Series, not the raw trace list), and run these exact filters:

```text
service.name = 'job-worker' AND name = 'process job'
```

Group by `job.type` and `job.outcome` with a `count` aggregation: this is your failure mix per job type. Then narrow to failures and group by attempt:

```text
service.name = 'job-worker' AND job.outcome = 'failed'
```

Group by `job.attempt`. Failures concentrated on attempt `1` point at invalid payloads; failures spread across attempts point at a flaky dependency. For one job's full story, filter `messaging.message.id = 'job-42'` — each attempt is its own span sharing that ID, with the exception on the failed ones.

<!-- SCREENSHOT 1 (real capture pending): Traces Explorer Table view, filter above, count grouped by job.type + job.outcome. Caption: "Failure mix per job type: send-receipt failures cluster on early attempts." -->
<!-- SCREENSHOT 2 (real capture pending): messaging.message.id = 'job-42' trace list/detail showing attempts 1-2 failed with SMTP exception child span, attempt 3 succeeded. Caption: "One job, three attempts: two SMTP timeouts hidden by the eventual success." -->
<!-- SCREENSHOT 3 (real capture pending): failed spans grouped by job.attempt. Caption: "Failures by attempt number separate bad payloads (attempt 1) from flaky dependencies (later attempts)." --> Sort by duration to find the slowest attempt, then open its trace: child spans show whether time went to a database, an HTTP call, or your handler.

If no spans appear, check in this order: endpoint region/key, `instrumentation.js` loaded before handler modules, and graceful shutdown on deploy. Do not debug the dashboard before the local test in Step 5 passes.

## Conclusion

You configured a Node.js worker so every background job attempt is a span in SigNoz, with job type, attempt number, queue, and outcome recorded as attributes and exceptions captured on failures. You verified the instrumentation locally with an in-memory exporter before deploying it, and you can now group attempts by type and outcome, spot whether failures cluster on first attempts or later retries, and open a single job's trace to see where its time went.

Next, add auto-instrumentation for your HTTP and database clients so dependency calls appear as child spans, and create a trace-based alert from the failed-attempt query above—`count()` grouped by `job.type`, threshold set from your normal baseline—so a retry storm pages you before the queue backs up. Alert on failed attempts plus queue depth, not failures alone: healthy retries fail sometimes.
