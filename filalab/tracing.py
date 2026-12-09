"""Rastreamento OTLP/HTTP. Identificadores W3C atravessam a fila no MongoDB."""
import os
import re
from contextlib import contextmanager
from datetime import timezone
from urllib.parse import urlsplit

from flask import g, request

try:
    from opentelemetry import context, trace
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
except ImportError:  # Uma instalação sem exportador ainda serve e processa a fila.
    trace = None


TRACEPARENT = re.compile(r"00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})")


def _valid_parent(value):
    match = TRACEPARENT.fullmatch(value) if isinstance(value, str) else None
    if match and int(match[1], 16) and int(match[2], 16):
        return match
    return None


def _http_url(value):
    try:
        url = urlsplit(value)
        # O navegador e o exportador recebem somente endereços HTTP configurados pelo operador.
        return (url.scheme in {"http", "https"} and bool(url.hostname) and url.username is None
                and url.password is None and not url.query and not url.fragment
                and not any(c.isspace() or c == "\\" for c in value))
    except ValueError:
        return False


def public_trace(parent):
    match = _valid_parent(parent)
    trace_id = match[1] if match else None
    viewer = os.environ.get("FILALAB_TRACE_VIEWER_URL", "").rstrip("/")
    url = None
    if trace_id and int(match[3], 16) & 1 and _http_url(viewer):
        url = f"{viewer}/trace/{trace_id}"
    return {"trace_id": trace_id, "trace_url": url}


def current_traceparent():
    if trace is None:
        return None
    carrier = {}
    TraceContextTextMapPropagator().inject(carrier)
    return carrier.get("traceparent")


def _epoch_ns(timestamp):
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    return int(timestamp.timestamp() * 1_000_000_000)


class Tracing:
    def __init__(self, provider=None):
        self._provider = provider
        endpoint = os.environ.get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "").strip()
        base = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip()
        if not endpoint and base:
            endpoint = base.rstrip("/") + "/v1/traces"
        if provider is None and endpoint and os.environ.get("OTEL_SDK_DISABLED", "").lower() != "true":
            if not _http_url(endpoint):
                raise ValueError("Endpoint OTLP inválido. Use um endereço HTTP ou HTTPS sem credenciais.")
            try:
                from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
                from opentelemetry.sdk.resources import Resource
                from opentelemetry.sdk.trace import TracerProvider
                from opentelemetry.sdk.trace.export import BatchSpanProcessor
            except ImportError:
                raise RuntimeError("Instale requirements.txt para habilitar a exportação de traces.") from None
            self._provider = TracerProvider(resource=Resource.create({
                "service.name": os.environ.get("OTEL_SERVICE_NAME") or "filalab",
            }), shutdown_on_exit=False)
            self._provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
        self.tracer = self._provider.get_tracer("filalab") if self._provider else None

    def current_trace_id(self):
        if self.tracer is None:
            return None
        span = trace.get_current_span().get_span_context()
        return format(span.trace_id, "032x") if span.is_valid else None

    @contextmanager
    def database(self, operation):
        # Ignora polls ociosos do worker e sondagens sem solicitação associada.
        if not self.current_trace_id():
            yield
            return
        with self.tracer.start_as_current_span(
            "mongodb." + operation, kind=trace.SpanKind.CLIENT,
            attributes={"db.system.name": "mongodb", "db.operation.name": operation},
            record_exception=False, set_status_on_exception=False,
        ) as span:
            try:
                yield
            except Exception:
                span.set_status(trace.StatusCode.ERROR)
                raise

    def close(self):
        if self._provider is not None:
            self._provider.shutdown()


def register_http_tracing(app, tracing):
    if not isinstance(tracing, Tracing) or tracing.tracer is None:
        return

    @app.before_request
    def trace_request():
        if not request.url_rule or not request.path.startswith("/api/"):
            return
        parent = request.headers.get("traceparent")
        carrier = {"traceparent": parent} if _valid_parent(parent) else {}
        upstream = TraceContextTextMapPropagator().extract(carrier)
        route = request.url_rule.rule
        method = request.method if request.method in {"GET", "POST", "DELETE", "HEAD", "OPTIONS"} else "OTHER"
        span = tracing.tracer.start_span(f"{method} {route}", context=upstream, kind=trace.SpanKind.SERVER,
                                         attributes={"http.request.method": method, "http.route": route})
        g.http_trace_span = span
        g.http_trace_token = context.attach(trace.set_span_in_context(span))

    @app.after_request
    def trace_response(response):
        span = getattr(g, "http_trace_span", None)
        if span is not None:
            span.set_attribute("http.response.status_code", response.status_code)
            if response.status_code >= 500:
                span.set_status(trace.StatusCode.ERROR)
            response.headers["X-Trace-ID"] = tracing.current_trace_id()
        return response

    @app.teardown_request
    def finish_trace(exc):
        span = g.pop("http_trace_span", None)
        if span is not None:
            try:
                if exc is not None:
                    span.set_status(trace.StatusCode.ERROR)
                span.end()
            finally:
                context.detach(g.pop("http_trace_token"))


@contextmanager
def process_ticket(telemetry, job):
    tracing = getattr(telemetry, "tracing", None)
    parent = job.get("traceparent")
    if not isinstance(tracing, Tracing) or tracing.tracer is None or not _valid_parent(parent):
        yield
        return
    upstream = TraceContextTextMapPropagator().extract({"traceparent": parent})
    attributes = {"messaging.system": "mongodb", "messaging.destination.name": "tickets",
                  "messaging.message.id": str(job["_id"]), "filalab.attempt": job["attempt"]}
    # A reserva grava a entrada em processamento junto com o documento devolvido.
    # Reconstruir o tempo pelo histórico inclui espera agendada e funciona entre pods.
    history = job.get("history", [])
    if (not job.get("_lease_recovered") and len(history) >= 2
            and history[-2]["status"] == "na_fila" and history[-1]["status"] == "em_processamento"):
        start = _epoch_ns(history[-2]["at"])
        end = _epoch_ns(history[-1]["at"])
        wait = tracing.tracer.start_span("queue.wait", context=upstream, start_time=start, attributes=attributes)
        wait.end(end_time=max(start, end))
        upstream = trace.set_span_in_context(wait, upstream)
    with tracing.tracer.start_as_current_span(
        "worker.process", context=upstream, kind=trace.SpanKind.CONSUMER,
        attributes=attributes, record_exception=False, set_status_on_exception=False,
    ) as span:
        try:
            yield span
        except Exception:
            span.set_status(trace.StatusCode.ERROR)
            raise
