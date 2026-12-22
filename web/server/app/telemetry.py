"""Traces (D1.4, D4.3): with OTEL_ENABLED=on every process sends spans to Jaeger through otel-collector.

One operation is one trace across processes. The context travels like this:

    HTTP request (app) -> outbox.add: `traceparent` in the CloudEvents envelope (extension "Distributed Tracing")
      -> publisher: PRODUCER span, its context in the Kafka header `traceparent`
        -> worker: CONSUMER span -> CLIENT span of the insurer call -> outbox.add of the notification
          -> publisher -> gateway: CONSUMER span "deliver"

The envelope is written in the transaction of the request, so the trace survives a crash of the publisher: a repeated
publication continues the same trace. With OTEL_ENABLED=off every function here does nothing.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from fastapi import FastAPI

from . import config

TRACEPARENT = "traceparent"


def install(app: FastAPI | None = None) -> None:
    """`app` - an HTTP process; None - a background process (publisher, worker)."""
    if not config.OTEL_ENABLED:
        return

    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.psycopg import PsycopgInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.sdk.trace.sampling import ALWAYS_OFF, ALWAYS_ON, ParentBased

    # A background process polls the database several times a second: without a parent it starts no trace of its own.
    sampler = ParentBased(root=ALWAYS_ON if app is not None else ALWAYS_OFF)
    provider = TracerProvider(resource=Resource.create({"service.name": config.INSTANCE}), sampler=sampler)
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{config.OTEL_ENDPOINT}/v1/traces")))
    trace.set_tracer_provider(provider)

    PsycopgInstrumentor().instrument()
    if app is not None:
        FastAPIInstrumentor.instrument_app(app, excluded_urls="health,ready,metrics")


def carrier() -> dict[str, str]:
    """The current context as {"traceparent": ...}; empty when there is no recorded trace."""
    if not config.OTEL_ENABLED:
        return {}
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

    out: dict[str, str] = {}
    TraceContextTextMapPropagator().inject(out)
    return {TRACEPARENT: out[TRACEPARENT]} if TRACEPARENT in out else {}


@contextmanager
def span(name: str, kind: str, parent: str | None = None, **attributes: Any) -> Iterator[None]:
    """A span of kind PRODUCER | CONSUMER | CLIENT. `parent` - traceparent from a message; None - the current context."""
    if not config.OTEL_ENABLED:
        yield
        return
    from opentelemetry import trace
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

    context = TraceContextTextMapPropagator().extract({TRACEPARENT: parent}) if parent else None
    with trace.get_tracer("clinic").start_as_current_span(name, context=context, kind=trace.SpanKind[kind],
                                                          attributes=attributes):
        yield


def trace_field() -> dict[str, str]:
    """trace_id for a log line: the log and the trace are found by one identifier."""
    value = carrier().get(TRACEPARENT)
    return {"trace_id": value.split("-")[1]} if value else {}
