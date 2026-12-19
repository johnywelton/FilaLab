"""Capacidade das réplicas e ritmo de saída da fila compartilhada."""
from math import ceil
from uuid import uuid4


WINDOW_SECONDS = 30
PRESENCE_SECONDS = 15


class WorkerPresence:
    """Uma amostra por processo. A expiração lógica independe da limpeza pelo TTL."""

    def __init__(self, database, telemetry):
        self.collection = database["worker_instances"]
        self.telemetry = telemetry
        self.instance_id = uuid4().hex
        self.index_ready = False

    def publish(self, snapshot):
        with self.telemetry.db_operation("worker_heartbeat"):
            if not self.index_ready:
                self.collection.create_index("reported_at", expireAfterSeconds=PRESENCE_SECONDS)
                self.index_ready = True
            self.collection.update_one(
                {"_id": self.instance_id},
                {"$set": snapshot, "$currentDate": {"reported_at": True}},
                upsert=True,
            )

    def remove(self):
        if self.index_ready:
            with self.telemetry.db_operation("worker_heartbeat"):
                self.collection.delete_one({"_id": self.instance_id})

    def totals(self):
        # Os dois lados da comparação usam o relógio do servidor MongoDB.
        cutoff = {"$subtract": ["$$NOW", PRESENCE_SECONDS * 1000]}
        with self.telemetry.db_operation("worker_snapshot"):
            instances = self.collection.find(
                {"$expr": {"$gt": ["$reported_at", cutoff]}},
                {"_id": 0, "configured": 1, "active": 1, "busy": 1},
            )
            totals = {"instances": 0, "configured": 0, "active": 0, "busy": 0}
            for instance in instances:
                totals["instances"] += 1
                for field in ("configured", "active", "busy"):
                    totals[field] += instance[field]
        return totals if totals["instances"] else None


def processing_summary(counts, finished, workers, paused):
    pending = counts["na_fila"] + counts["em_processamento"]
    eta = None
    if pending == 0:
        eta = 0
    elif finished and paused is False and workers and workers["active"] > 0:
        eta = ceil(pending * WINDOW_SECONDS / finished)
    return {
        "workers": workers,
        "paused": paused,
        "window_seconds": WINDOW_SECONDS,
        "per_second": finished / WINDOW_SECONDS,
        "eta_seconds": eta,
    }
