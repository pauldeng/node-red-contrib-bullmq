# Telemetry Guide

## What It Gives You

This package gives OpenTelemetry traces for producer, consumer, and internal BullMQ operations (such as `add`, `process`, and `addFlow`) on Queue, Worker, and FlowProducer. Span names follow `{operation} {destination}`. The destination is normally the queue name, for example `process myQueue`. For `add`, the destination includes the job name, for example `add myQueue.myJobName`. Metrics are optional. A separate switch controls them.

Telemetry is off by default. If the master switch is off, the word `telemetry` never reaches a BullMQ constructor. The package loads `bullmq-otel` only if you enable `telemetry`.

Telemetry needs an OpenTelemetry SDK in the Node-RED process. See [BullMQ telemetry](https://docs.bullmq.io/guide/telemetry).

## Config Fields

`bullmq-queue-server` has three telemetry fields:

- `telemetry` (boolean, default `false`): the master switch.
- `telemetryServiceName` (string, default `""`): the tracer name and the meter name. If it is blank, the queue name is used.
- `telemetryMetrics` (boolean, default `false`): sets `enableMetrics` on the telemetry client.

The package builds one telemetry client for each config node. The Queue, Worker, and FlowProducer of that config node share it.

## Installation

`bullmq-otel` is an optional peer dependency, pinned to `>=2.0.0`. It is not installed automatically. Install it next to Node-RED:

```sh
npm install bullmq-otel
```

If `telemetry` is on and `bullmq-otel` cannot be required, the node reports one `node.error` that names `npm install bullmq-otel`. The node keeps running without traces. Jobs continue in both cases.

## Host Requirements

This package does not own the OpenTelemetry SDK or an exporter. The host process registers the `TracerProvider`. For metrics, it also registers the `MeterProvider`. Use `NODE_OPTIONS` auto-instrumentation, or SDK setup in the `settings.js` of Node-RED.

If nothing is registered, the OpenTelemetry API does nothing. A telemetry toggle that is on, without a configured host, is harmless but exports nothing.

## Metrics

`telemetryMetrics` requires a `MeterProvider` that is registered _before_ the queue is first used. BullMQ reads it when it builds the telemetry client.

BullMQ emits:

- Counters, one for each job state change: `bullmq.jobs.completed`, `bullmq.jobs.failed`, `bullmq.jobs.delayed`, `bullmq.jobs.retried`, `bullmq.jobs.waiting`, `bullmq.jobs.waiting_children`. Attributes: `bullmq.queue.name`, `bullmq.job.name`, `bullmq.job.state`.
- Histogram `bullmq.job.duration` (milliseconds). BullMQ records it with the state-change counter when the job has a `processedOn` timestamp. It has the same attributes.
- Counter `bullmq.jobs.added` (BullMQ 6.9.0 and later), one for each successful add: `add` and `addBulk` in `bullmq cmd`, and each parent and child job in `bullmq flow`. An add that BullMQ deduplicates to an existing job also counts. Attributes: `bullmq.queue.name`, `bullmq.job.name`.
- Gauge `bullmq.queue.jobs`, the job count for each state. Attributes: `bullmq.queue.name`, `bullmq.queue.jobs.state`. BullMQ records this gauge only when something calls `queue.recordJobCountsMetric()`. This package does not call it on a timer. The gauge stays empty unless a host script calls that method directly.

## `bullmq events` Is Not Traced

BullMQ 6.9.3 types `QueueEventsOptions` as `Omit<QueueBaseOptions, 'telemetry'>`. `QueueEvents` accepts no telemetry client. Thus `bullmq events` never emits spans or metrics, whatever the toggles of the config node are.

## Zero-Dependency Alternative

`msg.cmd` `exportPrometheusMetrics` (see `docs/COMMANDS.md`) needs no OpenTelemetry stack. If you only need Prometheus to scrape metrics, install nothing more.

## Security

Do not put a secret in `telemetryServiceName`. It appears as an attribute on every span and every metric that this package emits.
