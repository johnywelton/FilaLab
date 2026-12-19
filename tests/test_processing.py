import io
import os
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, Mock, patch
from uuid import uuid4

from pymongo import MongoClient
from pymongo.errors import OperationFailure

from filalab.processing import PRESENCE_SECONDS, WINDOW_SECONDS, WorkerPresence, processing_summary
from filalab.storage import Store
from filalab.telemetry import Telemetry
from filalab.web import create_app


WORKERS = {"active": 5, "busy": 3, "configured": 5}
NOW = datetime(2026, 12, 18, 10, tzinfo=timezone.utc)


class ProcessingTests(unittest.TestCase):
    def setUp(self):
        self.db = {"tickets": Mock(), "lab_incidents": Mock(), "worker_instances": Mock()}
        self.telemetry = Telemetry()
        self.addCleanup(self.telemetry.close)
        self.store = Store(self.db, self.telemetry)
        self.store.incidents = Mock()
        self.store.incidents.worker_paused.return_value = False

    def test_shared_summary_includes_every_replica_and_only_terminal_tickets(self):
        self.db["worker_instances"].find.return_value = [
            WORKERS, {"active": 4, "busy": 2, "configured": 5},
        ]
        self.store.collection.aggregate.return_value = [
            {"_id": "na_fila", "n": 101, "recent": 75},
            {"_id": "em_processamento", "n": 5, "recent": 5},
            {"_id": "concluida", "n": 5000, "recent": 62},
            {"_id": "falhou", "n": 28, "recent": 10},
            {"_id": "dlq", "n": 7, "recent": 3},
        ]
        with patch("filalab.storage._now", return_value=NOW), redirect_stdout(io.StringIO()):
            client = create_app(self.store, self.telemetry).test_client()
            result = client.get("/api/resumo").get_json()
        self.assertEqual(result["total"], 5141)
        self.assertEqual(result["processing"], {
            "workers": {"active": 9, "busy": 5, "configured": 10, "instances": 2},
            "paused": False, "window_seconds": 30, "per_second": 2.5, "eta_seconds": 43,
        })
        self.store.collection.aggregate.assert_called_once()
        query = self.db["worker_instances"].find.call_args.args[0]
        self.assertEqual(query["$expr"]["$gt"], [
            "$reported_at", {"$subtract": ["$$NOW", PRESENCE_SECONDS * 1000]},
        ])

    def test_no_guess_for_paused_idle_or_unknown_workers(self):
        pending = {"na_fila": 0, "em_processamento": 1}
        for workers, paused, finished in [
            (WORKERS, True, 10), (WORKERS, None, 10), (WORKERS, False, 0),
            (None, False, 10), ({"active": 0}, False, 10),
        ]:
            with self.subTest(workers=workers, paused=paused, finished=finished):
                result = processing_summary(pending, finished, workers, paused)
                self.assertIsNone(result["eta_seconds"])
        self.assertEqual(processing_summary(pending, 1, WORKERS, False)["eta_seconds"], 30)
        empty = {"na_fila": 0, "em_processamento": 0}
        self.assertEqual(processing_summary(empty, 0, None, True)["eta_seconds"], 0)

    def test_heartbeat_uses_one_document_per_process_and_removes_only_its_own(self):
        presence = self.store.presence
        other = WorkerPresence(self.db, self.telemetry)
        presence.publish(WORKERS)
        presence.publish(dict(WORKERS, busy=0))
        collection = self.db["worker_instances"]
        collection.create_index.assert_called_once_with("reported_at", expireAfterSeconds=PRESENCE_SECONDS)
        self.assertEqual([c.args[0] for c in collection.update_one.call_args_list],
                         [{"_id": presence.instance_id}] * 2)
        self.assertNotEqual(presence.instance_id, other.instance_id)
        collection.update_one.assert_called_with(
            {"_id": presence.instance_id},
            {"$set": dict(WORKERS, busy=0), "$currentDate": {"reported_at": True}}, upsert=True,
        )
        presence.remove()
        collection.delete_one.assert_called_once_with({"_id": presence.instance_id})
        collection.find.return_value = []
        self.assertIsNone(presence.totals())

    def test_unavailable_observations_preserve_queue_summary_and_rate(self):
        self.db["worker_instances"].find.side_effect = OperationFailure("indisponível")
        self.store.incidents.worker_paused.side_effect = OperationFailure("indisponível")
        self.store.collection.aggregate.return_value = [
            {"_id": "na_fila", "n": 20, "recent": 20},
            {"_id": "concluida", "n": 100, "recent": 30},
        ]
        summary = self.store.summary()
        self.assertEqual(summary["total"], 120)
        self.assertEqual(summary["processing"]["per_second"], 1)
        for field in ("workers", "paused", "eta_seconds"):
            self.assertIsNone(summary["processing"][field])


@unittest.skipUnless(os.environ.get("MONGO_TEST_URI"), "defina MONGO_TEST_URI para testar as réplicas")
class ProcessingMongoTests(unittest.TestCase):
    def test_window_boundaries_and_expired_instances(self):
        client = MongoClient(os.environ["MONGO_TEST_URI"], serverSelectionTimeoutMS=3000)
        self.addCleanup(client.close)
        name = f"filalab_test_{uuid4().hex}"
        self.addCleanup(client.drop_database, name)
        db = client[name]
        telemetry = MagicMock()
        store = Store(db, telemetry)
        store.presence.publish(WORKERS)
        other = WorkerPresence(db, telemetry)
        other.publish(WORKERS)
        stale = datetime.now(timezone.utc) - timedelta(seconds=PRESENCE_SECONDS * 2)
        db.worker_instances.insert_one(dict(WORKERS, reported_at=stale))
        store.collection.insert_many([
            {"status": state, "updated_at": NOW - timedelta(seconds=age)}
            for state, age in [("concluida", WINDOW_SECONDS), ("concluida", WINDOW_SECONDS - 0.001),
                               ("dlq", 0), ("falhou", 10), ("concluida", -1),
                               ("na_fila", 4), ("em_processamento", 2)]
        ])
        with patch("filalab.storage._now", return_value=NOW):
            sample = store.summary()["processing"]
        self.assertEqual(sample["workers"]["active"], 10)
        self.assertEqual(sample["per_second"], 0.1)
        self.assertEqual(sample["eta_seconds"], 20)
        other.remove()
        self.assertEqual(store.presence.totals()["active"], 5)
