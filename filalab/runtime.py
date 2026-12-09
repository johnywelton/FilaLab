import atexit
import os
import re
import threading
from pathlib import Path
from time import monotonic

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from .storage import Store
from .telemetry import Telemetry, mongo_failure_reason
from .web import create_app
from .worker import Worker


def mongo_settings(env):
    secret_path = env.get("MONGODB_URI_FILE")
    if secret_path:
        try:
            uri = Path(secret_path).read_text(encoding="utf-8").strip()
        except (OSError, UnicodeError):
            raise RuntimeError("Não foi possível ler o arquivo indicado em MONGODB_URI_FILE.") from None
    else:
        uri = env.get("MONGODB_URI", "").strip()
    if not uri.startswith(("mongodb://", "mongodb+srv://")) or any(c.isspace() for c in uri):
        raise RuntimeError("Informe uma URI do MongoDB válida em MONGODB_URI_FILE ou MONGODB_URI.")
    name = env.get("MONGODB_DB", "filalab")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,60}", name):
        raise RuntimeError("MONGODB_DB deve conter de 1 a 60 letras, dígitos, hifens ou sublinhados.")
    return uri, name


class Runtime:
    """Um worker de fila e um amostrador por processo da aplicação."""
    def __init__(self, client, database, telemetry):
        self.client = client
        self.telemetry = telemetry
        self.store = Store(client[database], telemetry)
        self.worker = Worker(self.store, telemetry)
        self.initialized = threading.Event()
        self.available = threading.Event()
        self.draining = threading.Event()
        self._availability_lock = threading.Lock()
        self._mongo_failure = None
        self.monitor = threading.Thread(target=self._monitor, name="monitor-mongodb", daemon=True)
        self.closed = False

    def start(self):
        self.telemetry.event("info", "app.started")
        self.monitor.start()

    def unavailable_diagnostic(self):
        with self._availability_lock:
            if self.draining.is_set():
                return {"reason": "app_draining"}
            if self.available.is_set():
                return None
            if self._mongo_failure is None:
                return {"reason": "app_starting"}
            return self._mongo_failure.copy()

    def _check_mongodb(self):
        operation = "ping"
        try:
            if not self.store.ping():
                return {"dependency": "mongodb", "operation": operation, "reason": "ping_failed"}
            if not self.available.is_set():
                # Revalidar o índice único antes de aceitar reenvios.
                operation = "ensure_indexes"
                self.store.ensure_indexes()
            operation = "queue_snapshot"
            self.telemetry.queue_snapshot(*self.store.queue_snapshot())
        except PyMongoError as exc:
            return {"dependency": "mongodb", "operation": operation,
                    "reason": mongo_failure_reason(exc), "error_type": type(exc).__name__}
        return None

    def _monitor(self):
        last_up = None
        outage_start = None
        slo_failed = False
        while not self.draining.is_set():
            failure = self._check_mongodb()
            if self.draining.is_set():
                break
            up = failure is None
            if up and not self.initialized.is_set():
                self.worker.start()
                self.initialized.set()
            with self._availability_lock:
                self._mongo_failure = failure
                if up:
                    self.available.set()
                else:
                    self.available.clear()
            self.telemetry.mongodb_up(up)
            if not up:
                self.telemetry.queue_snapshot(float("nan"), float("nan"))
                if last_up is not False:
                    outage_start = monotonic()
                    self.telemetry.event("error", "mongodb.unavailable", **failure)
            elif last_up is not True:
                fields = {"dependency": "mongodb", "recovered": outage_start is not None}
                if outage_start is not None:
                    fields["elapsed_ms"] = (monotonic() - outage_start) * 1000
                    outage_start = None
                self.telemetry.event("info", "mongodb.ready", **fields)
            if up:
                # Uma falha de medição do SLO não deve bloquear a API da fila.
                try:
                    self.telemetry.observe_slo(self.store.slo_snapshot())
                    slo_failed = False
                except PyMongoError as exc:
                    self.telemetry.observe_slo(None)
                    if not slo_failed:
                        self.telemetry.event("warning", "slo.sample_failed", dependency="mongodb",
                                             operation="slo_snapshot", reason=mongo_failure_reason(exc),
                                             error_type=type(exc).__name__)
                    slo_failed = True
            else:
                self.telemetry.observe_slo(None)
            last_up = up
            self.draining.wait(3)

    def begin_shutdown(self):
        self.draining.set()
        self.worker.request_stop()

    def close(self):
        if self.closed:
            return
        self.closed = True
        self.begin_shutdown()
        self.telemetry.event("info", "app.stopping")
        self.monitor.join(timeout=6)
        self.worker.stop(timeout=5)
        self.client.close()
        self.telemetry.close()


def make_app():
    uri, database = mongo_settings(os.environ)
    try:
        client = MongoClient(uri, connect=False, appname="filalab", maxPoolSize=20,
                             serverSelectionTimeoutMS=1500, connectTimeoutMS=1500,
                             socketTimeoutMS=3000, waitQueueTimeoutMS=1500, timeoutMS=4000)
    except (PyMongoError, TypeError, ValueError):
        # Configurações podem conter usuário/senha. Não propagar a mensagem do driver.
        raise RuntimeError("O driver rejeitou a configuração de conexão com o MongoDB.") from None
    telemetry = Telemetry()
    runtime = Runtime(client, database, telemetry)
    app = create_app(runtime.store, telemetry, runtime.draining, runtime.available,
                     unavailable_diagnostic=runtime.unavailable_diagnostic)
    app.extensions["filalab"] = runtime
    runtime.start()
    atexit.register(runtime.close)
    return app
