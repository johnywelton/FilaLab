"""Servidor HTTP Linux. Um processo por pod compartilha um único registro Prometheus."""
import os

from gunicorn.app.base import BaseApplication
from gunicorn.workers.gthread import ThreadWorker

from .runtime import HTTP_THREADS, make_app


class AppWorker(ThreadWorker):
    def handle_exit(self, sig, frame):
        runtime = getattr(getattr(self, "wsgi", None), "extensions", {}).get("filalab")
        if runtime is not None:
            runtime.begin_shutdown()
        super().handle_exit(sig, frame)


def _close_worker(server, worker):
    runtime = getattr(getattr(worker, "wsgi", None), "extensions", {}).get("filalab")
    if runtime is not None:
        runtime.close()


class Server(BaseApplication):
    def load_config(self):
        port = int(os.environ.get("PORT", "8080"))
        if not 1 <= port <= 65535:
            raise ValueError("PORT deve estar entre 1 e 65535.")
        self.cfg.set("bind", [f"0.0.0.0:{port}"])
        self.cfg.set("worker_class", "filalab.server.AppWorker")
        self.cfg.set("workers", 1)
        self.cfg.set("threads", HTTP_THREADS)
        self.cfg.set("graceful_timeout", 30)
        self.cfg.set("worker_exit", _close_worker)

    def load(self):
        return make_app()


def main():
    Server().run()
