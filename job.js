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
