from datetime import datetime, timedelta, timezone
from hashlib import sha256
from uuid import uuid4

from bson import ObjectId
from bson.errors import InvalidId
from pymongo import ASCENDING, DESCENDING, IndexModel, ReturnDocument
from pymongo.errors import DuplicateKeyError, PyMongoError

from .incidents import Incidents
from .processing import WINDOW_SECONDS, WorkerPresence, processing_summary
from .slo import measure_slo
from .tracing import current_traceparent, public_trace

CATEGORIES = ("acesso", "cadastro", "faturamento")
SCENARIOS = ("normal", "lento", "falha", "transitoria", "permanente")
STATUSES = ("na_fila", "em_processamento", "concluida", "falhou", "dlq")
AUTO_FAILURE_REASONS = {"transitoria": "falha_transitoria", "permanente": "falha_persistente"}
RETRY_DELAYS = (2, 4)
LEASE_SECONDS = 12


class Conflict(Exception):
    """A operação conflita com o estado ou a chave de criação da solicitação."""


def _now():
    return datetime.now(timezone.utc)


def _iso(date):
    # Por padrão, o PyMongo devolve datas UTC sem tzinfo.
    utc = date.replace(tzinfo=timezone.utc) if date.tzinfo is None else date.astimezone(timezone.utc)
    return utc.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _object_id(ticket_id):
    if not isinstance(ticket_id, str):
        raise KeyError(ticket_id)
    try:
        return ObjectId(ticket_id)
    except InvalidId:
        raise KeyError(ticket_id) from None


def _public(doc):
    history = []
    request_id = None
    attempt = 0
    for entry in doc["history"]:
        # Entradas antigas também usam na_fila para marcar o início de cada tentativa.
        if entry["status"] == "na_fila":
            attempt += 1
        request_id = entry.get("request_id", request_id)
        item = {**entry, "at": _iso(entry["at"]), "request_id": request_id, "attempt": attempt}
        if entry.get("next_attempt_at"):
            item["next_attempt_at"] = _iso(entry["next_attempt_at"])
        history.append(item)
    return {
        "id": str(doc["_id"]),
        "category": doc["category"],
        "scenario": doc["scenario"],
        "status": doc["status"],
        "created_at": _iso(doc["created_at"]),
        "updated_at": _iso(doc["updated_at"]),
        "attempt": doc["attempt"],
        "cycle_attempt": doc.get("cycle_attempt", 1),
        "next_attempt_at": _iso(doc["next_attempt_at"]) if doc.get("next_attempt_at") else None,
        "request_id": doc["request_id"],
        "history": history,
        **public_trace(doc.get("traceparent")),
    }


class Store:
    def __init__(self, db, telemetry):
        self.db = db
        self.collection = db["tickets"]
        self.telemetry = telemetry
        self.incidents = Incidents(db, telemetry)
        self.presence = WorkerPresence(db, telemetry)

    def ensure_indexes(self):
        with self.telemetry.db_operation("ensure_indexes"):
            self.collection.create_indexes([
                IndexModel([("creation_key", ASCENDING)], unique=True, sparse=True),
                IndexModel([("status", ASCENDING), ("created_at", ASCENDING), ("_id", ASCENDING)]),
                IndexModel([("status", ASCENDING), ("updated_at", ASCENDING), ("_id", ASCENDING)]),
                IndexModel([("status", ASCENDING), ("lease_until", ASCENDING)]),
                IndexModel([("created_at", DESCENDING), ("_id", DESCENDING)]),
            ])

    def ping(self):
        with self.telemetry.db_operation("ping"):
            return self.db.command("ping")["ok"] == 1

    def create(self, category, scenario, request_id, *, key):
        if category not in CATEGORIES or scenario not in SCENARIOS:
            raise ValueError("Categoria ou cenário inválido.")
        now = _now()
        doc = {
            "_id": ObjectId(),
            "category": category,
            "scenario": scenario,
            "request_id": request_id,
            "status": "na_fila",
            "created_at": now,
            "updated_at": now,
            "attempt": 1,
            "cycle_attempt": 1,
            "history": [{"at": now, "status": "na_fila", "request_id": request_id}],
        }
        if key is not None:
            doc["creation_key"] = sha256(key.encode("utf-8")).hexdigest()
        parent = current_traceparent()
        if parent:
            doc["traceparent"] = parent
        original = None
        with self.telemetry.db_operation("create"):
            try:
                self.collection.insert_one(doc)
            except DuplicateKeyError:
                if "creation_key" not in doc:
                    raise
                original = self.collection.find_one({"creation_key": doc["creation_key"]})
                if original is None:
                    raise
        if original is not None:
            if (original["category"], original["scenario"]) != (category, scenario):
                raise Conflict("Esta chave de criação já foi usada com outros dados.")
            return _public(original), False
        self.telemetry.created(category, scenario)
        self._event("info", "ticket.created", doc)
        return _public(doc), True

    def get(self, ticket_id):
        object_id = _object_id(ticket_id)
        with self.telemetry.db_operation("get"):
            self.incidents.delay_read()
            doc = self.collection.find_one({"_id": object_id})
        if doc is None:
            raise KeyError(ticket_id)
        return _public(doc)

    def list_recent(self, status=None):
        if status is not None and status not in STATUSES:
            raise ValueError("Estado inválido.")
        query = {"status": status} if status is not None else {}
        with self.telemetry.db_operation("list_recent"):
            self.incidents.delay_read()
            cursor = self.collection.find(query).sort([("created_at", DESCENDING), ("_id", DESCENDING)])
            return [_public(doc) for doc in cursor.limit(50)]

    def summary(self):
        counts = dict.fromkeys(STATUSES, 0)
        finished = 0
        with self.telemetry.db_operation("summary"):
            self.incidents.delay_read()
            now = _now()
            recent = {"$and": [
                {"$gt": ["$updated_at", now - timedelta(seconds=WINDOW_SECONDS)]},
                {"$lte": ["$updated_at", now]},
            ]}
            # Reaproveita a leitura do resumo. Retentativas agendadas ainda estão na fila.
            rows = self.collection.aggregate([{"$group": {
                "_id": "$status", "n": {"$sum": 1},
                "recent": {"$sum": {"$cond": [recent, 1, 0]}},
            }}])
            for row in rows:
                counts[row["_id"]] = row["n"]
                if row["_id"] in ("concluida", "falhou", "dlq"):
                    finished += row["recent"]
        try:
            workers = self.presence.totals()
        except PyMongoError:
            workers = None
        try:
            paused = self.incidents.worker_paused()
        except PyMongoError:
            paused = None
        return {"counts": counts, "total": sum(counts.values()),
                "processing": processing_summary(counts, finished, workers, paused)}

    def slo_snapshot(self):
        return measure_slo(self)

    def queue_snapshot(self):
        with self.telemetry.db_operation("queue_snapshot"):
            rows = self.collection.aggregate([
                {"$match": {"status": "na_fila"}},
                {"$group": {"_id": None, "waiting": {"$sum": 1}, "oldest": {"$min": "$updated_at"}}},
            ])
            queue = next(iter(rows), None)
        if queue is None:
            return 0, 0.0
        oldest = queue["oldest"]
        if oldest.tzinfo is None:
            oldest = oldest.replace(tzinfo=timezone.utc)
        return queue["waiting"], max(0.0, (_now() - oldest).total_seconds())

    def retry(self, ticket_id, request_id):
        object_id = _object_id(ticket_id)
        now = _now()
        entry = {"at": now, "status": "na_fila", "request_id": request_id}
        with self.telemetry.db_operation("retry"):
            doc = self.collection.find_one_and_update(
                {"_id": object_id, "status": {"$in": ["falhou", "dlq"]}},
                {
                    "$set": {"status": "na_fila", "updated_at": now, "request_id": request_id,
                             "cycle_attempt": 1},
                    "$inc": {"attempt": 1},
                    "$push": {"history": entry},
                },
                return_document=ReturnDocument.AFTER,
            )
        if doc is None:
            self.get(ticket_id)  # diferencia solicitação inexistente de transição inválida
            raise Conflict("Somente solicitações com falha ou na DLQ aceitam reprocessamento.")
        self.telemetry.retried(doc["category"])
        self._event("info", "ticket.retried", doc)
        return _public(doc)

    def claim(self):
        """Reserva um job. O token substitui o do worker anterior após o vencimento."""
        if self.incidents.worker_paused():
            return None
        now = _now()
        lease = {"lease_token": uuid4().hex, "lease_until": now + timedelta(seconds=LEASE_SECONDS)}
        with self.telemetry.db_operation("recover"):
            doc = self.collection.find_one_and_update(
                {"status": "em_processamento", "lease_until": {"$lte": now}},
                {"$set": {**lease, "updated_at": now}},
                sort=[("lease_until", ASCENDING)],
                return_document=ReturnDocument.AFTER,
            )
        if doc is not None:
            self._event("warning", "ticket.recovered", doc)
            doc["_lease_recovered"] = True
            return doc
        with self.telemetry.db_operation("claim"):
            doc = self.collection.find_one_and_update(
                {"status": "na_fila", "$or": [
                    {"next_attempt_at": {"$exists": False}}, {"next_attempt_at": {"$lte": now}},
                ]},
                {
                    "$set": {**lease, "status": "em_processamento", "updated_at": now},
                    "$unset": {"next_attempt_at": ""},
                    "$push": {"history": {"at": now, "status": "em_processamento"}},
                },
                sort=[("updated_at", ASCENDING), ("_id", ASCENDING)],
                return_document=ReturnDocument.AFTER,
            )
        if doc is not None:
            self._event("info", "ticket.claimed", doc)
        return doc

    @staticmethod
    def _owner(job):
        return {"_id": job["_id"], "status": "em_processamento", "lease_token": job["lease_token"]}

    def release(self, job):
        with self.telemetry.db_operation("release"):
            return bool(self.collection.update_one(
                self._owner(job), {"$set": {"lease_until": _now()}}
            ).matched_count)

    def finish(self, job, outcome, seconds):
        if outcome not in ("concluida", "falhou"):
            raise ValueError("Resultado inválido.")
        now = _now()
        entry = {"at": now, "status": outcome, "request_id": job["request_id"]}
        history = [entry]
        changes = {"status": outcome, "updated_at": now}
        level, event = "info", "ticket.completed"
        fields = {"duration_ms": round(seconds * 1000)}
        if outcome == "falhou":
            scenario = job["scenario"]
            level, event = "error", "ticket.failed"
            entry["reason"] = fields["reason"] = AUTO_FAILURE_REASONS.get(scenario, "falha_simulada")
            if scenario in AUTO_FAILURE_REASONS:
                cycle_attempt = job.get("cycle_attempt", 1)
                if cycle_attempt <= len(RETRY_DELAYS):
                    fields["retry_delay_seconds"] = RETRY_DELAYS[cycle_attempt - 1]
                    due = now + timedelta(seconds=fields["retry_delay_seconds"])
                    changes.update(status="na_fila", attempt=job["attempt"] + 1,
                                   cycle_attempt=cycle_attempt + 1, next_attempt_at=due)
                    history.append({"at": now, "status": "na_fila", "reason": "retry_agendado",
                                    "next_attempt_at": due})
                    level, event = "warning", "ticket.retry_scheduled"
                else:
                    changes["status"] = "dlq"
                    history.append({"at": now, "status": "dlq", "reason": "limite_tentativas"})
                    event = "ticket.dead_lettered"
        with self.telemetry.db_operation("finish"):
            # Com o mesmo token, persistir também o agendamento ou a DLQ
            # impede uma queda entre a falha da tentativa e a próxima transição.
            doc = self.collection.find_one_and_update(
                self._owner(job),
                {
                    "$set": changes,
                    "$unset": {"lease_token": "", "lease_until": ""},
                    "$push": {"history": {"$each": history}},
                },
                return_document=ReturnDocument.AFTER,
            )
        if doc is None:
            self._event("warning", "worker.lease_lost", job)
            return False
        self.telemetry.finished(doc["category"], outcome, seconds)
        self._event(level, event, doc, **fields)
        return True

    def _event(self, level, event, doc, **fields):
        self.telemetry.event(
            level, event, ticket_id=str(doc["_id"]), request_id=doc["request_id"],
            category=doc["category"], scenario=doc["scenario"], attempt=doc["attempt"],
            status=doc["status"], **fields,
        )
