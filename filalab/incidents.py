"""Incidentes de laboratório com um único estado compartilhado por todas as réplicas."""
from datetime import timezone
from time import sleep
from uuid import UUID, uuid4

from flask import g, jsonify, request
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError


KINDS = ("mongo_lento", "worker_pausado")
MIN_DURATION = 15
MAX_DURATION = 120
MONGO_DELAY_SECONDS = 2
SLOT = "active"


class IncidentConflict(Exception):
    pass


def _public(doc):
    if doc is None:
        return None

    def utc_text(value):
        if value.tzinfo is None:  # O PyMongo decodifica UTC sem tzinfo por padrão.
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    return {"id": doc["id"], "kind": doc["kind"], "duration_seconds": doc["duration_seconds"],
            "started_at": utc_text(doc["started_at"]), "expires_at": utc_text(doc["expires_at"])}


class Incidents:
    def __init__(self, db, telemetry):
        self.collection = db["lab_incidents"]
        self.telemetry = telemetry

    def _active(self, kind=None):
        # Todos os pods consultam a hora do banco, inclusive após um restart.
        query = {"_id": SLOT, "$expr": {"$gt": ["$expires_at", "$$NOW"]}}
        if kind is not None:
            query["kind"] = kind
        with self.telemetry.db_operation("incident_status"):
            return self.collection.find_one(query)

    def current(self):
        return _public(self._active())

    def worker_paused(self):
        return self._active("worker_pausado") is not None

    def delay_read(self):
        if self._active("mongo_lento") is not None:
            sleep(MONGO_DELAY_SECONDS)

    def start(self, kind, duration_seconds, request_id):
        if kind not in KINDS:
            raise ValueError("Selecione um incidente válido.")
        if type(duration_seconds) is not int or not MIN_DURATION <= duration_seconds <= MAX_DURATION:
            raise ValueError(f"A duração deve ser um inteiro entre {MIN_DURATION} e {MAX_DURATION} segundos.")
        token = str(uuid4())
        candidate = {
            "_id": SLOT, "id": token, "kind": kind, "duration_seconds": duration_seconds,
            "started_at": "$$NOW", "expires_at": {"$add": ["$$NOW", duration_seconds * 1000]},
        }
        # Uma escrita atômica conserva o incidente vigente ou ocupa o slot já vencido.
        update = [{"$replaceWith": {"$cond": [
            {"$gt": ["$expires_at", "$$NOW"]}, "$$ROOT", candidate,
        ]}}]
        with self.telemetry.db_operation("incident_start"):
            try:
                doc = self.collection.find_one_and_update({"_id": SLOT}, update, upsert=True,
                                                         return_document=ReturnDocument.AFTER)
            except DuplicateKeyError:  # Duas réplicas tentaram criar o primeiro slot.
                raise IncidentConflict("Já há um incidente ativo.") from None
        if doc["id"] != token:
            raise IncidentConflict("Já há um incidente ativo.")
        self.telemetry.event("info", "lab.incident.started", incident_id=token, incident_kind=kind,
                             duration_seconds=duration_seconds, request_id=request_id)
        return _public(doc)

    def cancel(self, token, request_id):
        # Uma aba antiga nunca pode cancelar o incidente que ocupou o slot depois.
        with self.telemetry.db_operation("incident_cancel"):
            doc = self.collection.find_one_and_delete({
                "_id": SLOT, "id": token, "$expr": {"$gt": ["$expires_at", "$$NOW"]},
            })
        if doc is None:
            raise IncidentConflict("Este incidente já terminou ou foi substituído.")
        self.telemetry.event("info", "lab.incident.cancelled", incident_id=token, incident_kind=doc["kind"],
                             duration_seconds=doc["duration_seconds"], request_id=request_id)


def register_incidents(app, store, telemetry):
    def error(text, status):
        return jsonify(error=text, request_id=g.request_id), status

    @app.get("/api/laboratorio/incidente")
    def incident_status():
        return jsonify(incident=store.incidents.current())

    @app.post("/api/laboratorio/incidente")
    def incident_start():
        if request.headers.get("Sec-Fetch-Site") == "cross-site":
            return error("Origem da solicitação inválida.", 403)
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or set(body) != {"kind", "duration_seconds"}:
            return error("Informe o tipo e a duração do incidente.", 400)
        try:
            incident = store.incidents.start(body["kind"], body["duration_seconds"], g.request_id)
        except ValueError as exc:
            return error(str(exc), 400)
        except IncidentConflict as exc:
            return error(str(exc), 409)
        return jsonify(incident=incident), 201

    @app.delete("/api/laboratorio/incidente/<incident_id>")
    def incident_cancel(incident_id):
        if request.headers.get("Sec-Fetch-Site") == "cross-site":
            return error("Origem da solicitação inválida.", 403)
        try:
            token = str(UUID(incident_id))
        except ValueError:
            return error("Informe o identificador do incidente.", 400)
        try:
            store.incidents.cancel(token, g.request_id)
        except IncidentConflict as exc:
            return error(str(exc), 409)
        return jsonify(incident=None)
