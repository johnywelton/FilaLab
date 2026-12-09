import atexit
import os
import re
import threading
from pathlib import Path

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from .storage import Store
from .telemetry import Telemetry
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
        self.monitor = threading.Thread(target=self._monitor, name="monitor-mongodb", daemon=True)
        self.closed = False

    def start(self):
        self.telemetry.event("info", "app.started")
        self.monitor.start()

    def _monitor(self):
        last_up = None
        while not self.draining.is_set():
            try:
                if not self.store.ping():
                    raise PyMongoError("ping")
                if not self.available.is_set():
                    # Um MongoDB reiniciado pode ter voltado com um volume novo.
                    # O índice único precisa existir antes de aceitar reenvios.
                    self.store.ensure_indexes()
                self.telemetry.queue_snapshot(*self.store.queue_snapshot())
                if not self.initialized.is_set() and not self.draining.is_set():
                    self.worker.start()
                    self.initialized.set()
                up = True
                if self.initialized.is_set():
                    self.available.set()
            except PyMongoError as exc:
                up = False
                self.available.clear()
                self.telemetry.queue_snapshot(float("nan"), float("nan"))
                if last_up is not False:
                    self.telemetry.event("warning", "mongodb.unavailable", error_type=type(exc).__name__)
            self.telemetry.mongodb_up(up)
            if up and last_up is not True:
                self.telemetry.event("info", "mongodb.ready")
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
    app = create_app(runtime.store, telemetry, runtime.draining, runtime.available)
    app.extensions["filalab"] = runtime
    runtime.start()
    atexit.register(runtime.close)
    return app
