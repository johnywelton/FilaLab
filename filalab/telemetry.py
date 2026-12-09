"""Observability for a single application process (one process per pod)."""

import json
import math
import os
import queue
import re
import socket
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from prometheus_client import (
    CollectorRegistry, Counter, Gauge, Histogram, ProcessCollector, generate_latest,
)


CATEGORIES = ("acesso", "cadastro", "faturamento")
SCENARIOS = ("normal", "lento", "falha")
OUTCOMES = ("concluida", "falhou")
OPERATIONS = {
    "ensure_indexes", "ping", "create", "get", "retry", "list_recent",
    "summary", "queue_snapshot", "claim", "recover", "finish", "release",
}
METHODS = {"GET", "POST", "HEAD", "OPTIONS", "PUT", "PATCH", "DELETE"}
ROUTES = {
    "/", "/health/live", "/health/ready", "/metrics", "/api/resumo",
    "/api/solicitacoes", "/api/solicitacoes/<ticket_id>",
    "/api/solicitacoes/<ticket_id>/reprocessar", "/static/<path:filename>",
}
EVENTS = {
    "http.request", "app.started", "app.stopping", "app.error",
    "mongodb.unavailable", "mongodb.ready", "ticket.created", "ticket.retried",
    "ticket.claimed", "ticket.recovered", "ticket.completed", "ticket.failed",
    "worker.mongo_unavailable", "worker.mongo_recovered", "worker.lease_lost",
    "worker.internal_error",
}
LEVELS = {"debug": 7, "info": 6, "warning": 4, "error": 3, "critical": 2}
FIELD_ENUMS = {
    "category": CATEGORIES, "scenario": SCENARIOS,
    "status": ("na_fila", "em_processamento", *OUTCOMES),
    "outcome": (*OUTCOMES, "success", "error"),
    "method": METHODS, "route": ROUTES, "operation": OPERATIONS,
}
FIELD_CODES = {"request_id", "ticket_id", "worker_id", "reason", "code", "error_type"}
TOKEN = re.compile(r"[A-Za-z0-9_.-]{1,100}\Z")
LATENCY_BUCKETS = (.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30)


def _bounded(value, choices):
    return value if isinstance(value, str) and value in choices else "other"


def _log_fields(fields):
    """An unknown field is discarded. Neither exception text nor URLs are log fields."""
    clean = {}
    for name, value in fields.items():
        if name in FIELD_ENUMS:
            clean[name] = _bounded(value, FIELD_ENUMS[name])
        elif name in FIELD_CODES and isinstance(value, str) and TOKEN.fullmatch(value):
            clean[name] = value
        elif name in {"attempt", "status_code"} and type(value) is int:
            clean[name] = value
        elif name in {"duration_ms", "elapsed_ms"} and type(value) in (int, float):
            if math.isfinite(value) and value >= 0:
                clean[name] = round(value, 3)
        elif name == "recovered" and type(value) is bool:
            clean[name] = value
    return clean


class _GelfSender:
    """UDP best effort. Only this thread resolves names and performs network I/O."""

    def __init__(self, host, port, dropped):
        self.host = host
        self.port = port
        self.dropped = dropped
        self.pending = queue.Queue(maxsize=256)
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self._run, name="gelf-sender", daemon=True)
        self.thread.start()

    def offer(self, record, epoch):
        if self.stopping.is_set():
            self.dropped.labels("closed").inc()
            return
        try:
            self.pending.put_nowait((record, epoch))
        except queue.Full:
            self.dropped.labels("queue_full").inc()

    def _run(self):
        sock = None
        retry_at = 0
        try:
            while True:
                try:
                    record, epoch = self.pending.get(timeout=.1)
                except queue.Empty:
                    if self.stopping.is_set():
                        return
                    continue
                # Rate-limit reconnect/DNS attempts while Graylog is unavailable.
                if time.monotonic() < retry_at:
                    self.dropped.labels("send_error").inc()
                    continue
                try:
                    if sock is None:
                        family, kind, proto, _, address = socket.getaddrinfo(
                            self.host, self.port, type=socket.SOCK_DGRAM
                        )[0]
                        sock = socket.socket(family, kind, proto)
                        sock.settimeout(.25)
                        sock.connect(address)
                    sock.send(self._payload(record, epoch))
                except OSError:
                    self.dropped.labels("send_error").inc()
                    if sock is not None:
                        sock.close()
                        sock = None
                    retry_at = time.monotonic() + 2
        finally:
            if sock is not None:
                sock.close()

    @staticmethod
    def _payload(record, epoch):
        payload = {
            "version": "1.1", "host": record["host"],
            "short_message": record["event"], "timestamp": epoch,
            "level": LEVELS[record["level"]],
        }
        for name, value in record.items():
            if name not in {"host", "timestamp", "level"}:
                # GELF additional fields accept strings and numbers.
                payload["_" + name] = int(value) if type(value) is bool else value
        return json.dumps(payload, separators=(",", ":")).encode()

    def close(self):
        self.stopping.set()
        self.thread.join(timeout=1)


class Telemetry:
    def __init__(self):
        self.registry = CollectorRegistry()
        register = {"registry": self.registry}
        ProcessCollector(namespace="filalab", **register)
        self.http_requests = Counter(
            "filalab_http_requests_total", "Completed HTTP requests.",
            ["method", "route", "status_class"], **register,
        )
        self.http_latency = Histogram(
            "filalab_http_request_duration_seconds", "HTTP response latency.",
            ["method", "route"], buckets=LATENCY_BUCKETS, **register,
        )
        self.db_requests = Counter(
            "filalab_mongodb_operations_total", "Completed application database operations.",
            ["operation", "outcome"], **register,
        )
        self.db_latency = Histogram(
            "filalab_mongodb_operation_duration_seconds", "Application database operation latency.",
            ["operation"], buckets=LATENCY_BUCKETS, **register,
        )
        self.db_up = Gauge(
            "filalab_mongodb_up", "Result of the latest MongoDB availability check (1 = up).",
            **register,
        )
        self.waiting = Gauge(
            "filalab_queue_waiting", "Current number of queued tickets in the shared database.",
            **register,
        )
        self.oldest_wait = Gauge(
            "filalab_queue_oldest_wait_seconds", "Age of the oldest queued ticket, or zero when empty.",
            **register,
        )
        self.queue_snapshot(float("nan"), float("nan"))
        self.new_tickets = Counter(
            "filalab_tickets_created_total", "New tickets persisted by this process.",
            ["category", "scenario"], **register,
        )
        self.completed_tickets = Counter(
            "filalab_tickets_finished_total", "Processing attempts with a committed final state.",
            ["category", "outcome"], **register,
        )
        self.processing_time = Histogram(
            "filalab_ticket_processing_duration_seconds", "Execution time of a completed attempt.",
            ["category", "outcome"], buckets=LATENCY_BUCKETS, **register,
        )
        self.retries = Counter(
            "filalab_tickets_retried_total", "Failed tickets returned to the queue.",
            ["category"], **register,
        )
        self.dropped = Counter(
            "filalab_graylog_dropped_total", "GELF records dropped locally by the UDP sender.",
            ["reason"], **register,
        )

        # An idle category still appears in failure-rate and throughput queries.
        for category in CATEGORIES:
            self.retries.labels(category)
            for scenario in SCENARIOS:
                self.new_tickets.labels(category, scenario)
            for outcome in OUTCOMES:
                self.completed_tickets.labels(category, outcome)
                self.processing_time.labels(category, outcome)
        for reason in ("queue_full", "send_error", "closed"):
            self.dropped.labels(reason)

        self.host = socket.gethostname()[:255]
        self._output_lock = threading.Lock()
        self._gelf = None
        host = os.environ.get("GRAYLOG_HOST", "").strip()
        if host:
            try:
                port = int(os.environ.get("GRAYLOG_PORT", "12201"))
                if not 1 <= port <= 65535:
                    raise ValueError
            except ValueError:
                raise ValueError("GRAYLOG_PORT deve estar entre 1 e 65535.") from None
            self._gelf = _GelfSender(host, port, self.dropped)

    def http(self, method, route, status, seconds):
        method = _bounded(method, METHODS)
        route = _bounded(route, ROUTES)
        status_class = f"{status // 100}xx" if 100 <= status <= 599 else "other"
        self.http_requests.labels(method, route, status_class).inc()
        self.http_latency.labels(method, route).observe(seconds)

    @contextmanager
    def db_operation(self, operation):
        operation = _bounded(operation, OPERATIONS)
        start = time.perf_counter()
        try:
            yield
        except Exception:
            self.db_requests.labels(operation, "error").inc()
            raise
        else:
            self.db_requests.labels(operation, "success").inc()
        finally:
            self.db_latency.labels(operation).observe(time.perf_counter() - start)

    def mongodb_up(self, available):
        self.db_up.set(int(bool(available)))

    def queue_snapshot(self, waiting_count, oldest_wait_seconds):
        self.waiting.set(waiting_count)
        self.oldest_wait.set(oldest_wait_seconds)

    def created(self, category, scenario):
        self.new_tickets.labels(_bounded(category, CATEGORIES), _bounded(scenario, SCENARIOS)).inc()

    def finished(self, category, outcome, seconds):
        labels = (_bounded(category, CATEGORIES), _bounded(outcome, OUTCOMES))
        self.completed_tickets.labels(*labels).inc()
        self.processing_time.labels(*labels).observe(seconds)

    def retried(self, category):
        self.retries.labels(_bounded(category, CATEGORIES)).inc()

    def event(self, level, event, **fields):
        epoch = time.time()
        record = {
            "timestamp": datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="milliseconds"),
            "level": level if level in LEVELS else "info",
            "service": "filalab", "host": self.host,
            "event": event if event in EVENTS else "telemetry.unknown_event",
            **_log_fields(fields),
        }
        with self._output_lock:
            try:
                print(json.dumps(record, separators=(",", ":")), file=sys.stdout, flush=True)
            except (OSError, ValueError):
                # A disconnected log pipeline must not change a persisted ticket's result.
                pass
        if self._gelf is not None:
            self._gelf.offer(record, epoch)

    def render(self):
        return generate_latest(self.registry)

    def close(self):
        if self._gelf is not None:
            self._gelf.close()
