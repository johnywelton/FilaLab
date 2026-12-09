from datetime import datetime, timedelta, timezone
from hashlib import sha256
from uuid import uuid4

from bson import ObjectId
from bson.errors import InvalidId
from pymongo import ASCENDING, DESCENDING, IndexModel, ReturnDocument
from pymongo.errors import DuplicateKeyError


CATEGORIES = ("acesso", "cadastro", "faturamento")
SCENARIOS = ("normal", "lento", "falha")
STATUSES = ("na_fila", "em_processamento", "concluida", "falhou")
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
    for entry in doc["history"]:
        # Cada entrada na fila marca o início de uma tentativa HTTP. O worker
        # conserva essa correlação até a próxima tentativa, inclusive após um crash.
        request_id = entry.get("request_id", request_id)
        history.append({**entry, "at": _iso(entry["at"]), "request_id": request_id})
    return {
        "id": str(doc["_id"]),
        "category": doc["category"],
        "scenario": doc["scenario"],
        "status": doc["status"],
        "created_at": _iso(doc["created_at"]),
        "updated_at": _iso(doc["updated_at"]),
        "attempt": doc["attempt"],
        "request_id": doc["request_id"],
        "history": history,
    }


class Store:
    def __init__(self, db, telemetry):
        self.db = db
        self.collection = db["tickets"]
        self.telemetry = telemetry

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
            "history": [{"at": now, "status": "na_fila", "request_id": request_id}],
        }
        if key is not None:
            doc["creation_key"] = sha256(key.encode("utf-8")).hexdigest()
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
            doc = self.collection.find_one({"_id": object_id})
        if doc is None:
            raise KeyError(ticket_id)
        return _public(doc)

    def list_recent(self, status=None):
        if status is not None and status not in STATUSES:
            raise ValueError("Estado inválido.")
        query = {"status": status} if status is not None else {}
        with self.telemetry.db_operation("list_recent"):
            cursor = self.collection.find(query).sort([("created_at", DESCENDING), ("_id", DESCENDING)])
            return [_public(doc) for doc in cursor.limit(50)]

    def summary(self):
        counts = dict.fromkeys(STATUSES, 0)
        with self.telemetry.db_operation("summary"):
            rows = self.collection.aggregate([{"$group": {"_id": "$status", "n": {"$sum": 1}}}])
            for row in rows:
                counts[row["_id"]] = row["n"]
        return {"counts": counts, "total": sum(counts.values())}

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
                {"_id": object_id, "status": "falhou"},
                {
                    "$set": {"status": "na_fila", "updated_at": now, "request_id": request_id},
                    "$inc": {"attempt": 1},
                    "$push": {"history": entry},
                },
                return_document=ReturnDocument.AFTER,
            )
        if doc is None:
            self.get(ticket_id)  # diferencia solicitação inexistente de transição inválida
            raise Conflict("Somente solicitações com falha aceitam reprocessamento.")
        self.telemetry.retried(doc["category"])
        self._event("info", "ticket.retried", doc)
        return _public(doc)

    def claim(self):
        """Reserva um job. O token substitui o do worker anterior após o vencimento."""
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
            return doc
        with self.telemetry.db_operation("claim"):
            doc = self.collection.find_one_and_update(
                {"status": "na_fila"},
                {
                    "$set": {**lease, "status": "em_processamento", "updated_at": now},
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
        fields = {"duration_ms": round(seconds * 1000)}
        if outcome == "falhou":
            entry["reason"] = fields["reason"] = "falha_simulada"
        with self.telemetry.db_operation("finish"):
            doc = self.collection.find_one_and_update(
                self._owner(job),
                {
                    "$set": {"status": outcome, "updated_at": now},
                    "$unset": {"lease_token": "", "lease_until": ""},
                    "$push": {"history": entry},
                },
                return_document=ReturnDocument.AFTER,
            )
        if doc is None:
            self._event("warning", "worker.lease_lost", job)
            return False
        failed = outcome == "falhou"
        self.telemetry.finished(doc["category"], outcome, seconds)
        self._event("error" if failed else "info", "ticket.failed" if failed else "ticket.completed", doc, **fields)
        return True

    def _event(self, level, event, doc, **fields):
        self.telemetry.event(
            level, event, ticket_id=str(doc["_id"]), request_id=doc["request_id"],
            category=doc["category"], scenario=doc["scenario"], attempt=doc["attempt"],
            status=doc["status"], **fields,
        )
