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

// A span is reported when it ends, with the attributes BullMQ set on it, its kind (the
// OpenTelemetry SpanKind number: 3 producer, 4 consumer) and the tracer name.
trace.setGlobalTracerProvider({
  getTracer(tracer, version) {
    return {
      startSpan(name, options) {
        const attributes = { ...options?.attributes };
        return {
          setAttribute(key, value) {
            attributes[key] = value;
          },
          setAttributes(values) {
            Object.assign(attributes, values);
          },
          addEvent() {},
          recordException() {},
          end() {
            report({
              kind: "span",
              name,
              spanKind: options?.kind,
              tracer,
              version,
              attributes,
            });
          },
        };
      },
    };
  },
});

metrics.setGlobalMeterProvider({
  getMeter(meter, version) {
    return {
      createCounter(name) {
        return {
          add: (value, attributes) =>
            report({ kind: "metric", name, value, attributes, meter, version }),
        };
      },
      createHistogram(name) {
        return {
          record: (value, attributes) =>
            report({ kind: "metric", name, value, attributes, meter, version }),
        };
      },
      createGauge(name) {
        return {
          record: (value, attributes) =>
            report({ kind: "metric", name, value, attributes, meter, version }),
        };
      },
    };
  },
});
