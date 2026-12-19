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
    """Um grupo de consumidores com sinal de encerramento compartilhado."""
    def __init__(self, store, telemetry, *, concurrency=1):
        self.store = store
        self.telemetry = telemetry
        self.concurrency = concurrency
        self._stopping = Event()
        self._lock = Lock()
        self._threads = []
        self._busy = {index: Event() for index in range(1, concurrency + 1)}
        for index, busy in self._busy.items():
            self.telemetry.register_worker(index, busy.is_set)

    def snapshot(self):
        with self._lock:
            active = sum(thread.is_alive() for thread in self._threads)
            busy = sum(flag.is_set() for flag in self._busy.values())
            return {"active": active, "busy": busy, "configured": self.concurrency}

    def start(self):
        with self._lock:
            if self._threads:
                return
            for index in range(1, self.concurrency + 1):
                # O sinal de desligamento pode chegar durante a inicialização.
                if self._stopping.is_set():
                    break
                thread = Thread(target=self._run, args=(index,), name=f"filalab-worker-{index}", daemon=True)
                self.telemetry.track_worker(index, thread.is_alive)
                try:
                    thread.start()
                except RuntimeError:
                    self.request_stop()
                    raise
                self._threads.append(thread)

    def request_stop(self):
        self._stopping.set()

    def stop(self, timeout=5):
        self.request_stop()
        deadline = monotonic() + timeout
        with self._lock:
            threads = tuple(self._threads)
        for thread in threads:
            thread.join(max(0, deadline - monotonic()))
        return all(not thread.is_alive() for thread in threads)

    def run_once(self, worker_id=1):
        if self._stopping.is_set():
            return False
        busy = self._busy[worker_id]
        job = self.store.claim()
        if job is None:
            return False
        with self._lock:
            busy.set()
        try:
            with process_ticket(self.telemetry, job) as span:
                seconds, outcome = PROFILES[_work_profile(job)]
                start = monotonic()
                if self._stopping.wait(seconds):
                    self.store.release(job)
                    return False
                elapsed = monotonic() - start
                if self.store.finish(job, outcome, elapsed):
                    self.telemetry.worker_finished(worker_id, outcome, elapsed)
                    if span is not None:
                        span.set_attribute("filalab.outcome", outcome)
            return True
        finally:
            with self._lock:
                busy.clear()

    def _run(self, worker_id=1):
        error_event = None
        delay = 0.5
        while not self._stopping.is_set():
            try:
                worked = self.run_once(worker_id)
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
