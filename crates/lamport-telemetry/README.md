# lamport-telemetry

Telemetry for Lamport.

Code records metrics through the `metrics` facade. This crate owns the recorder behind it,
which always feeds the Prometheus text rendering and, when OpenTelemetry export is
configured, also feeds OpenTelemetry instruments.

`init` sets up logging and, if an OTLP endpoint is configured through the standard `OTEL_*`
environment variables, exports metrics, traces, and logs to it.
