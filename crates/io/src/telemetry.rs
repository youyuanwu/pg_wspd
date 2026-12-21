//! Service-local OTLP export. PostgreSQL and the IPC protocol have no SDK dependency.
use std::{env, io, time::Instant};

use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, MeterProvider},
    trace::TracerProvider,
};
use opentelemetry_otlp::{MetricExporter, SpanExporter};
use opentelemetry_sdk::{
    Resource,
    metrics::SdkMeterProvider,
    trace::{Sampler, SdkTracerProvider},
};
use pg_wspd_protocol::external::{Completion, Operation};
use tracing_subscriber::{filter, prelude::*};

pub(super) struct Telemetry {
    traces: SdkTracerProvider,
    metrics: SdkMeterProvider,
    requests: Counter<u64>,
    errors: Counter<u64>,
    duration: Histogram<f64>,
}

impl Telemetry {
    pub fn start() -> io::Result<Option<Self>> {
        if env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_none()
            || env::var("OTEL_SDK_DISABLED").is_ok_and(|s| s.eq_ignore_ascii_case("true"))
        {
            return Ok(None);
        }
        let resource = Resource::builder().with_service_name("pg_wspd_io").build();
        let mut builder = SdkTracerProvider::builder().with_resource(resource.clone());
        if env::var_os("OTEL_TRACES_SAMPLER").is_none() {
            builder = builder.with_sampler(Sampler::ParentBased(Box::new(
                Sampler::TraceIdRatioBased(0.01),
            )));
        }
        let traces = builder
            .with_batch_exporter(
                SpanExporter::builder()
                    .with_http()
                    .build()
                    .map_err(io::Error::other)?,
            )
            .build();
        let metrics = SdkMeterProvider::builder()
            .with_resource(resource)
            .with_periodic_exporter(
                MetricExporter::builder()
                    .with_http()
                    .build()
                    .map_err(io::Error::other)?,
            )
            .build();
        let layer = tracing_opentelemetry::layer()
            .with_tracer(traces.tracer("pg_wspd"))
            .with_location(false)
            .with_threads(false)
            .with_tracked_inactivity(false)
            .with_target(false)
            .with_filter(filter::filter_fn(|m| {
                m.is_span() && m.target().starts_with("pg_wspd_")
            }));
        tracing_subscriber::registry()
            .with(layer)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(io::stderr)
                    .with_filter(filter::LevelFilter::WARN),
            )
            .try_init()
            .map_err(io::Error::other)?;

        let meter = metrics.meter("pg_wspd");
        Ok(Some(Self {
            traces,
            metrics,
            requests: meter.u64_counter("pg_wspd.storage.requests").build(),
            errors: meter.u64_counter("pg_wspd.storage.errors").build(),
            duration: meter
                .f64_histogram("pg_wspd.storage.duration")
                .with_unit("s")
                .with_boundaries((0..=22).map(|n| 2f64.powi(n) / 1e6).collect())
                .build(),
        }))
    }

    pub fn observe<'a>(
        &self,
        op: Operation<'a>,
        dispatch: impl FnOnce(Operation<'a>) -> io::Result<Completion>,
    ) -> io::Result<Completion> {
        let operation = match op {
            Operation::Write { .. } => "write",
            Operation::Flush { .. } => "flush",
            Operation::Read { .. } => "read",
            Operation::Remove { .. } => "remove",
            Operation::Start(_) => "start",
            Operation::CheckEmpty { .. } => "check_empty",
            Operation::Confirm { .. } => "confirm",
            Operation::VerifyImport { .. } => "verify_import",
            Operation::Activate { .. } => "activate",
            Operation::Attach => "attach",
            Operation::Checkpointer { .. } => "checkpointer",
            Operation::Pin { .. } => "pin",
            Operation::Status => "status",
            Operation::Resume { .. } => "resume",
        };
        let span = tracing::info_span!(parent: None, "storage.request", otel.kind = "server",
            operation, otel.status_code = tracing::field::Empty);
        let start = Instant::now();
        let result = span.in_scope(|| dispatch(op));
        let elapsed = start.elapsed().as_secs_f64();
        let labels = [KeyValue::new("operation", operation)];
        self.requests.add(1, &labels);
        self.duration.record(elapsed, &labels);
        // The protocol encodes the first unallocated segment as a normal end-of-WAL reply.
        if let Err(e) = &result
            && !(operation == "read" && e.kind() == io::ErrorKind::NotFound)
        {
            span.record("otel.status_code", "ERROR");
            self.errors.add(1, &labels);
        }
        result
    }
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        if let Err(e) = self.traces.shutdown() {
            eprintln!("pg_wspd_io: trace export shutdown failed: {e}");
        }
        if let Err(e) = self.metrics.shutdown() {
            eprintln!("pg_wspd_io: metric export shutdown failed: {e}");
        }
    }
}
