"use strict";

// Preload for a Node-RED child (`startNodeRed({ nodeArgs: ["--require", <this file>] })`):
// registers a global tracer provider and meter provider that record instead of export, and
// reports each recorded span and metric point as one stdout line, "otel:" + JSON, which the
// parent reads as a log record (nr.waitFor("log", ...)). bullmq-otel reads both providers when
// the config node builds its telemetry client, so this must load before any flow deploys.
const { metrics, trace } = require("@opentelemetry/api");

function report(record) {
  process.stdout.write(`otel:${JSON.stringify(record)}\n`);
}

trace.setGlobalTracerProvider({
  getTracer() {
    return {
      startSpan(name) {
        report({ kind: "span", name });
        return {
          setAttribute() {},
          setAttributes() {},
          addEvent() {},
          recordException() {},
          end() {},
        };
      },
    };
  },
});

metrics.setGlobalMeterProvider({
  getMeter() {
    return {
      createCounter(name) {
        return {
          add: (value, attributes) =>
            report({ kind: "metric", name, value, attributes }),
        };
      },
      createHistogram(name) {
        return {
          record: (value, attributes) =>
            report({ kind: "metric", name, value, attributes }),
        };
      },
      createGauge(name) {
        return {
          record: (value, attributes) =>
            report({ kind: "metric", name, value, attributes }),
        };
      },
    };
  },
});
