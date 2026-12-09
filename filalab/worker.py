from threading import Event, Lock, Thread
from time import monotonic

from pymongo.errors import PyMongoError


# Esperas simulam trabalho de um sistema externo sem consumir CPU.
PROFILES = {
    "normal": (0.35, "concluida"),
    "lento": (3.0, "concluida"),
    "falha": (0.65, "falhou"),
}


class Worker:
    def __init__(self, store, telemetry):
        self.store = store
        self.telemetry = telemetry
        self._stopping = Event()
        self._lock = Lock()
        self._thread = None

    def start(self):
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stopping.clear()
            self._thread = Thread(target=self._run, name="filalab-worker", daemon=True)
            self._thread.start()

    def request_stop(self):
        self._stopping.set()

    def stop(self, timeout=5):
        with self._lock:
            self.request_stop()
            thread = self._thread
        if thread:
            thread.join(timeout)
        return thread is None or not thread.is_alive()

    def run_once(self):
        if self._stopping.is_set():
            return False
        job = self.store.claim()
        if job is None:
            return False
        profile = job["scenario"] if job["attempt"] == 1 else "normal"
        seconds, outcome = PROFILES[profile]
        start = monotonic()
        if self._stopping.wait(seconds):
            self.store.release(job)
            return False
        self.store.finish(job, outcome, monotonic() - start)
        return True

    def _run(self):
        error_event = None
        delay = 0.5
        while not self._stopping.is_set():
            try:
                worked = self.run_once()
            except PyMongoError:
                event = "worker.mongo_unavailable"
            except Exception:
                # Não emitir texto da exceção: o driver pode incluir dados de conexão.
                event = "worker.internal_error"
            else:
                if error_event == "worker.mongo_unavailable":
                    self.telemetry.event("info", "worker.mongo_recovered")
                error_event = None
                delay = 0.5
                if not worked:
                    self._stopping.wait(0.5)
                continue
            if error_event != event:
                self.telemetry.event("error", event)
            error_event = event
            self._stopping.wait(delay)
            delay = min(delay * 2, 8)
