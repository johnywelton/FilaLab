"""MONGO_TEST_URI habilita testes em um banco temporário exclusivo por caso."""

import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

from pymongo import MongoClient

from filalab.storage import Conflict, Store
from filalab.telemetry import Telemetry
from filalab.worker import Worker


@unittest.skipUnless(os.environ.get("MONGO_TEST_URI"), "defina MONGO_TEST_URI para usar um MongoDB de testes")
class MongoWorkflowTests(unittest.TestCase):
    def setUp(self):
        client = MongoClient(os.environ["MONGO_TEST_URI"], serverSelectionTimeoutMS=3000)
        self.addCleanup(client.close)
        name = f"filalab_test_{uuid4().hex}"
        self.addCleanup(client.drop_database, name)
        self.telemetry = Telemetry()
        self.addCleanup(self.telemetry.close)
        self.store = Store(client[name], self.telemetry)
        self.store.ensure_indexes()
        self.worker = Worker(self.store, self.telemetry)

    def create(self, category="acesso", scenario="normal"):
        return self.store.create(category, scenario, str(uuid4()), key=str(uuid4()))[0]

    def test_failed_request_retry_and_history(self):
        ticket = self.create(scenario="falha")
        self.worker.run_once()
        failed = self.store.get(ticket["id"])
        self.assertEqual(failed["status"], "falhou")
        retry_id = str(uuid4())
        queued = self.store.retry(ticket["id"], retry_id)
        self.assertEqual(queued["status"], "na_fila")
        with self.assertRaises(Conflict):
            self.store.retry(ticket["id"], str(uuid4()))
        self.worker.run_once()
        completed = self.store.get(ticket["id"])
        self.assertEqual(completed["status"], "concluida")
        self.assertEqual(completed["attempt"], 2)
        history = completed["history"]
        self.assertEqual([h["status"] for h in history],
                         ["na_fila", "em_processamento", "falhou", "na_fila", "em_processamento", "concluida"])
        self.assertEqual({h["request_id"] for h in history[:3]}, {ticket["request_id"]})
        self.assertEqual({h["request_id"] for h in history[3:]}, {retry_id})
        self.assertEqual(self.store.summary()["counts"]["concluida"], 1)
        self.assertEqual(self.store.list_recent("falhou"), [])

    def test_concurrent_create_with_same_key(self):
        key = str(uuid4())
        barrier = Barrier(4)

        def submit():
            barrier.wait(timeout=10)
            return self.store.create("cadastro", "lento", str(uuid4()), key=key)

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = [future.result() for future in [pool.submit(submit) for _ in range(4)]]
        self.assertEqual(len({ticket["id"] for ticket, _ in results}), 1)
        self.assertEqual(sum(created for _, created in results), 1)
        self.assertEqual(self.store.summary()["total"], 1)
        with self.assertRaises(Conflict):
            self.store.create("cadastro", "normal", str(uuid4()), key=key)

    def test_recovered_lease_fences_stale_worker(self):
        ticket = self.create()
        original = self.store.claim()
        self.assertIsNotNone(original)
        self.assertIsNone(self.store.claim())
        self.store.release(original)
        replacement = self.store.claim()
        self.assertIsNotNone(replacement)
        self.assertNotEqual(original["lease_token"], replacement["lease_token"])
        self.assertFalse(self.store.finish(original, "falhou", 0.25))
        self.assertTrue(self.store.finish(replacement, "concluida", 0.29))
        self.assertEqual(self.store.get(ticket["id"])["status"], "concluida")
