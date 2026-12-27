# Trace Background Job Retries in Node.js with OpenTelemetry

Tutorial sample (~1,524 words in `SAMPLE-ARTICLE.md`) plus a tested Node.js worker:
attempt/outcome span attributes, child spans per attempt, exception recording, and
queries/alerts for jobs that only succeed after hiding failures.

## Run the tests
```bash
npm install
npm test        # node test.js
```
Expected: `PASS: consumer spans, child nesting, outcomes, and exception verified`
(see `TEST-OUTPUT.txt`, captured 27 Dec 2026; CI re-runs it on every push).

## Honest scope
Tests verify span structure locally with an in-memory exporter. Live SigNoz
dashboard screenshots are not included; the article's SigNoz query/alert sections
describe the workflow against the same span/attribute names the code emits.

## What this does not prove
No live collector, sampling, or production signal validation is shown; span names/
attributes are verified, dashboard behaviour is described, not demonstrated.
