"""Observability for a single application process (one process per pod)."""

import errno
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
from pymongo.errors import (
    ConnectionFailure, NetworkTimeout, NotPrimaryError, OperationFailure,
    ServerSelectionTimeoutError, WaitQueueTimeoutError,
)

from .tracing import Tracing


CATEGORIES = ("acesso", "cadastro", "faturamento")
SCENARIOS = ("normal", "lento", "falha", "transitoria", "permanente")
OUTCOMES = ("concluida", "falhou")
OPERATIONS = {
    "ensure_indexes", "ping", "create", "get", "retry", "list_recent",
    "summary", "queue_snapshot", "claim", "recover", "finish", "release",
    "slo_snapshot", "worker_heartbeat", "worker_snapshot", "incident_status", "incident_start", "incident_cancel",
}
METHODS = {"GET", "POST", "HEAD", "OPTIONS", "PUT", "PATCH", "DELETE"}
ROUTES = {
    "/", "/health/live", "/health/ready", "/metrics", "/api/resumo",
    "/api/solicitacoes", "/api/solicitacoes/<ticket_id>",
    "/api/solicitacoes/<ticket_id>/reprocessar", "/static/<path:filename>",
    "/api/laboratorio/incidente", "/api/laboratorio/incidente/<incident_id>", "/api/laboratorio/slo",
}
EVENTS = {
    "http.request", "app.started", "app.stopping", "app.error",
    "mongodb.unavailable", "mongodb.ready", "ticket.created", "ticket.retried",
    "ticket.claimed", "ticket.recovered", "ticket.completed", "ticket.failed",
    "worker.mongo_unavailable", "worker.mongo_recovered", "worker.lease_lost",
    "worker.internal_error", "worker.snapshot_failed", "ticket.retry_scheduled", "ticket.dead_lettered",
    "lab.incident.started", "lab.incident.cancelled", "slo.sample_failed",
}
LEVELS = {"debug": 7, "info": 6, "warning": 4, "error": 3, "critical": 2}
FIELD_ENUMS = {
    "category": CATEGORIES, "scenario": SCENARIOS,
    "status": ("na_fila", "em_processamento", "dlq", *OUTCOMES),
    "outcome": (*OUTCOMES, "success", "error"),
    "method": METHODS, "route": ROUTES, "operation": OPERATIONS,
    "dependency": {"mongodb"}, "failure_source": {"monitor", "request"},
    "incident_kind": {"mongo_lento", "worker_pausado"},
}
FIELD_CODES = {"request_id", "ticket_id", "worker_id", "reason", "code", "error_type", "incident_id"}
FIELD_INTEGERS = {"attempt", "status_code", "duration_seconds", "retry_delay_seconds", "worker_count"}
TOKEN = re.compile(r"[A-Za-z0-9_.-]{1,100}\Z")
LATENCY_BUCKETS = (.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30)

CHECK_SERVICE = "Verifique o estado do MongoDB e se a porta do serviço aceita conexões a partir da aplicação."
CHECK_OPERATION = "Consulte a operação e o tipo do erro neste registro e compare com os logs do MongoDB no mesmo horário."
MONGO_DIAGNOSTICS = {
    "connection_refused": ("Uma tentativa de conexão foi recusada.", CHECK_SERVICE),
    "dns_failure": ("A resolução do nome do servidor falhou.",
                    "Confira o nome do serviço e a resolução DNS a partir da aplicação."),
    "network_timeout": ("O driver atingiu o limite de tempo de uma operação de rede.",
                        "Confira a conectividade entre a aplicação e o MongoDB e o tempo de resposta do banco."),
    "server_selection_timeout": ("O driver não encontrou um servidor apto para a operação dentro do prazo.", CHECK_SERVICE),
    "connection_lost": ("O driver não conseguiu estabelecer ou manter a conexão.", CHECK_SERVICE),
    "authentication_failed": ("O MongoDB recusou a autenticação.",
                              "Verifique a credencial configurada para a aplicação e o banco de autenticação."),
    "authorization_denied": ("O MongoDB recusou a operação por falta de permissão.",
                             "Confira as permissões do usuário da aplicação no banco e na coleção."),
    "pool_timeout": ("O driver atingiu o prazo de espera por uma conexão livre.",
                     "Confira o uso do pool e a duração das operações do banco."),
    "not_primary": ("O servidor sinalizou que não pode atender como primário ou está em recuperação.",
                    "Verifique o estado dos membros e a eleição do primário no replica set."),
    "operation_timeout": ("O prazo da operação no MongoDB foi excedido.", CHECK_OPERATION),
    "operation_failed": ("A operação com o MongoDB falhou.", CHECK_OPERATION),
    "ping_failed": ("O MongoDB não confirmou o ping.", CHECK_SERVICE),
    "mongodb_unavailable": ("A disponibilidade do banco ainda não foi confirmada.", CHECK_SERVICE),
}


def mongo_failure_reason(exc):
    """Classifica o sinal do driver. Texto de exceção nunca entra nos campos de log."""
    if isinstance(exc, OperationFailure):
        if exc.code == 13:
            return "authorization_denied"
        if exc.code == 18:
            return "authentication_failed"
        return "operation_timeout" if exc.timeout else "operation_failed"
    if isinstance(exc, WaitQueueTimeoutError):
        return "pool_timeout"
    if isinstance(exc, NotPrimaryError):
        return "not_primary"
    if not isinstance(exc, ConnectionFailure):
        return "operation_failed"
    cause = exc.__cause__
    # O erro de seleção pode conter apenas o resumo textual dos erros de socket.
    # Procure os marcadores do SO. Um prazo de seleção, sozinho, não prova recusa.
    detail = str(exc)[:2048].lower()
    if isinstance(cause, ConnectionRefusedError) or f"[errno {errno.ECONNREFUSED}]" in detail:
        return "connection_refused"
    if isinstance(cause, socket.gaierror) or any(
        f"[errno {code}]" in detail for code in (socket.EAI_AGAIN, socket.EAI_NONAME)
    ):
        return "dns_failure"
    if isinstance(exc, NetworkTimeout) or isinstance(cause, TimeoutError):
        return "network_timeout"
    if isinstance(exc, ServerSelectionTimeoutError):
        return "server_selection_timeout"
    return "connection_lost"


def _describe_event(record):
    event = record["event"]
    reason = record.get("reason")
    if event == "http.request" and record.get("status_code") == 503:
        if reason == "app_starting":
            record["message"] = "O FilaLab está iniciando e ainda não pode atender à requisição."
            return
        if reason == "app_draining":
            record["message"] = "O FilaLab está encerrando e não aceita novas requisições."
            return
        if record.get("dependency") != "mongodb":
            return
        if record.get("failure_source") == "monitor":
            summary = "A API devolveu HTTP 503 porque o monitor detectou uma falha de acesso ao MongoDB."
        else:
            summary = "A API devolveu HTTP 503 após uma falha de acesso ao MongoDB durante a requisição."
    elif event == "mongodb.unavailable":
        summary = "MongoDB indisponível para a fila do FilaLab."
    elif event == "worker.mongo_unavailable":
        summary = "O worker da fila aguarda para tentar acessar o MongoDB novamente."
    elif event == "mongodb.ready":
        record["message"] = ("A aplicação recuperou o acesso ao MongoDB. A fila está disponível."
                             if record.get("recovered") else "O acesso ao MongoDB está pronto para atender a fila.")
        return
    elif event == "worker.mongo_recovered":
        record["message"] = "O worker voltou a acessar a fila no MongoDB."
        return
    else:
        return
    detail, action = MONGO_DIAGNOSTICS.get(reason, MONGO_DIAGNOSTICS["operation_failed"])
    record.update(message=f"{summary} {detail}", action=action)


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
        elif name in FIELD_INTEGERS and type(value) is int:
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
            "short_message": record.get("message", record["event"]), "timestamp": epoch,
            "level": LEVELS[record["level"]],
        }
        for name, value in record.items():
            if name not in {"host", "timestamp", "level", "message"}:
                # GELF additional fields accept strings and numbers.
                payload["_" + name] = int(value) if type(value) is bool else value
        return json.dumps(payload, separators=(",", ":")).encode()

    def close(self):
        self.stopping.set()
        self.thread.join(timeout=1)


class Telemetry:
    def __init__(self):
        self.tracing = Tracing()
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
        self.slo_ratio = Gauge("filalab_slo_attainment_ratio", "Fraction of eligible normal tickets completed within 10 seconds.", **register)
        self.slo_eligible = Gauge("filalab_slo_eligible_tickets", "Normal tickets in the matured five-minute cohort.", **register)
        self.slo_good = Gauge("filalab_slo_good_tickets", "Eligible tickets completed on time.", **register)
        self.observe_slo(None)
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
        self.worker_active = Gauge(
            "filalab_worker_active", "Whether the queue consumer thread is running.",
            ["worker_id"], **register,
        )
        self.worker_busy = Gauge(
            "filalab_worker_busy", "Whether the consumer is handling a claimed ticket.",
            ["worker_id"], **register,
        )
        self.worker_attempts = Counter(
            "filalab_worker_attempts_total", "Processing attempts committed by this queue consumer.",
            ["worker_id", "outcome"], **register,
        )
        self.worker_duration = Histogram(
            "filalab_worker_processing_duration_seconds", "Execution time of committed attempts by consumer.",
            ["worker_id"], buckets=LATENCY_BUCKETS, **register,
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
            with self.tracing.database(operation):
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

    def observe_slo(self, sample):
        # Um único amostrador publica uma nova fotografia por vez. A API somente lê.
        self.latest_slo = sample
        missing = float("nan")
        self.slo_ratio.set(sample["ratio"] if sample and sample["ratio"] is not None else missing)
        self.slo_good.set(sample["good"] if sample else missing)
        self.slo_eligible.set(sample["eligible"] if sample else missing)

    def created(self, category, scenario):
        self.new_tickets.labels(_bounded(category, CATEGORIES), _bounded(scenario, SCENARIOS)).inc()

    def finished(self, category, outcome, seconds):
        labels = (_bounded(category, CATEGORIES), _bounded(outcome, OUTCOMES))
        self.completed_tickets.labels(*labels).inc()
        self.processing_time.labels(*labels).observe(seconds)

    def register_worker(self, worker_id, is_busy):
        # Slots fixos por processo, inclusive os que ainda não receberam trabalho.
        self.worker_active.labels(worker_id)
        self.worker_busy.labels(worker_id).set_function(is_busy)
        for outcome in OUTCOMES:
            self.worker_attempts.labels(worker_id, outcome)
        self.worker_duration.labels(worker_id)

    def track_worker(self, worker_id, is_alive):
        self.worker_active.labels(worker_id).set_function(is_alive)

    def worker_finished(self, worker_id, outcome, seconds):
        self.worker_attempts.labels(worker_id, _bounded(outcome, OUTCOMES)).inc()
        self.worker_duration.labels(worker_id).observe(seconds)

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
        _describe_event(record)
        trace_id = self.tracing.current_trace_id()
        if trace_id:
            record["trace_id"] = trace_id
        with self._output_lock:
            try:
                print(json.dumps(record, ensure_ascii=False, separators=(",", ":")), file=sys.stdout, flush=True)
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
        self.tracing.close()
