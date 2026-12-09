from threading import Event, Lock, Thread
from time import monotonic

from pymongo.errors import PyMongoError

from .telemetry import mongo_failure_reason
from .tracing import process_ticket

# Esperas simulam trabalho de um sistema externo sem consumir CPU.
PROFILES = {
    "normal": (0.35, "concluida"),
    "lento": (3.0, "concluida"),
    "falha": (0.65, "falhou"),
}


def _work_profile(job):
    scenario = job["scenario"]
    if scenario == "transitoria":
        return "falha" if job.get("cycle_attempt", 1) <= 2 else "normal"
    if scenario == "permanente":
        return "falha"
    return scenario if job["attempt"] == 1 else "normal"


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
        with process_ticket(self.telemetry, job) as span:
            seconds, outcome = PROFILES[_work_profile(job)]
            start = monotonic()
            if self._stopping.wait(seconds):
                self.store.release(job)
                return False
            committed = self.store.finish(job, outcome, monotonic() - start)
            if span is not None and committed:
                span.set_attribute("filalab.outcome", outcome)
        return True

    def _run(self):
        error_event = None
        delay = 0.5
        while not self._stopping.is_set():
            try:
                worked = self.run_once()
            except PyMongoError as exc:
                event = "worker.mongo_unavailable"
                fields = {"dependency": "mongodb", "reason": mongo_failure_reason(exc),
                          "error_type": type(exc).__name__}
            except Exception:
                # Não emitir texto da exceção: o driver pode incluir dados de conexão.
                event = "worker.internal_error"
                fields = {}
            else:
                if error_event == "worker.mongo_unavailable":
                    self.telemetry.event("info", "worker.mongo_recovered", dependency="mongodb")
                error_event = None
                delay = 0.5
                if not worked:
                    self._stopping.wait(0.5)
                continue
            if error_event != event:
                self.telemetry.event("error", event, **fields)
            error_event = event
            self._stopping.wait(delay)
            delay = min(delay * 2, 8)
