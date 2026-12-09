import os
import unittest
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock
from uuid import uuid4

from pymongo import MongoClient
from pymongo.errors import AutoReconnect

from filalab.slo import measure_slo
from filalab.storage import Store


NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class SloTests(unittest.TestCase):
    def setUp(self):
        self.store = Mock()
        self.store.telemetry.db_operation.side_effect = lambda _: nullcontext()

    def test_mature_creation_window_and_exact_target(self):
        self.store.collection.aggregate.return_value = [{"eligible": 20, "good": 19}]
        result = measure_slo(self.store, now=NOW)
        self.assertEqual((result["ratio"], result["missed"], result["target"]), (0.95, 1, 0.95))
        match = self.store.collection.aggregate.call_args.args[0][0]["$match"]
        self.assertEqual(match, {"scenario": "normal", "created_at": {
            "$gt": NOW - timedelta(seconds=310), "$lte": NOW - timedelta(seconds=10),
        }})
        self.assertEqual(result["evaluated_at"], "2026-01-01T00:00:00.000Z")

    def test_idle_window_and_unavailable_database_are_distinct(self):
        self.store.collection.aggregate.return_value = []
        empty = measure_slo(self.store, now=NOW)
        self.assertEqual((empty["eligible"], empty["good"], empty["missed"]), (0, 0, 0))
        self.assertIsNone(empty["ratio"])
        self.store.collection.aggregate.side_effect = AutoReconnect("offline")
        with self.assertRaises(AutoReconnect):
            measure_slo(self.store, now=NOW)


@unittest.skipUnless(os.environ.get("MONGO_TEST_URI"), "defina MONGO_TEST_URI para testar o SLO no MongoDB")
class SloMongoTests(unittest.TestCase):
    def test_only_timely_normal_completions_pass_and_queued_jobs_already_count(self):
        client = MongoClient(os.environ["MONGO_TEST_URI"], serverSelectionTimeoutMS=3000)
        self.addCleanup(client.close)
        name = f"filalab_test_{uuid4().hex}"
        self.addCleanup(client.drop_database, name)
        telemetry = Mock()
        telemetry.db_operation.side_effect = lambda _: nullcontext()
        store = Store(client[name], telemetry)

        def ticket(age, status, duration=0, scenario="normal"):
            created = NOW - timedelta(seconds=age)
            return {"created_at": created, "updated_at": created + timedelta(seconds=duration),
                    "scenario": scenario, "status": status}

        store.collection.insert_many([
            ticket(10, "concluida", 10),           # último instante elegível, limite inclusivo
            ticket(309.999, "concluida", 1),       # primeiro milissegundo da janela
            ticket(40, "concluida", 10.001),       # concluída, mas fora do prazo
            ticket(40, "na_fila"), ticket(40, "em_processamento"), ticket(40, "falhou"),
            ticket(310, "concluida", 1),           # limite inferior excluído
            ticket(9.999, "na_fila"),              # ainda pode concluir dentro do prazo
            ticket(40, "concluida", 1, "lento"),  # fora da população normal
        ])
        sample = measure_slo(store, now=NOW)
        self.assertEqual((sample["eligible"], sample["good"], sample["missed"]), (6, 2, 4))
        self.assertAlmostEqual(sample["ratio"], 2 / 6)
