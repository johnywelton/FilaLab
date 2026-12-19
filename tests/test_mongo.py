"""MONGO_TEST_URI habilita testes em um banco temporário exclusivo por caso."""

import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier
from unittest.mock import patch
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

    def test_five_workers_reserve_distinct_tickets_and_finish_each_once(self):
        workers = [Worker(self.store, self.telemetry) for _ in range(5)]
        tickets = {self.create()["id"] for _ in workers}
        finish = self.store.finish

        def check_reservations():
            processing = self.store.list_recent("em_processamento")
            self.assertEqual({ticket["id"] for ticket in processing}, tickets)
            self.assertIsNone(self.store.claim())

        # A primeira finalização só pode ocorrer com todas as reservas ativas.
        reserved = Barrier(len(workers), action=check_reservations, timeout=10)

        def finish_together(*args):
            reserved.wait()
            return finish(*args)

        with patch.object(self.store, "finish", new=finish_together), \
             ThreadPoolExecutor(max_workers=len(workers)) as pool:
            tasks = [pool.submit(worker.run_once) for worker in workers]
            self.assertTrue(all(task.result() for task in tasks))
        for ticket_id in tickets:
            ticket = self.store.get(ticket_id)
            self.assertEqual([event["status"] for event in ticket["history"]],
                             ["na_fila", "em_processamento", "concluida"])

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

    def test_scheduled_retries_dlq_redrive_and_old_lease(self):
        # O relógio do Store progride sem sleeps. A seleção e as transições
        # abaixo são executadas pelo servidor MongoDB.
        now = datetime.now(timezone.utc)
        with patch("filalab.storage._now", side_effect=lambda: now), patch.dict(
                "filalab.worker.PROFILES", {"normal": (0, "concluida"), "falha": (0, "falhou")}):
            transient = self.create(scenario="transitoria")
            permanent = self.create(scenario="permanente")
            for delay in (2, 4):
                self.assertTrue(self.worker.run_once())
                self.assertTrue(self.worker.run_once())
                self.assertFalse(self.worker.run_once())
                for ticket in (transient, permanent):
                    state = self.store.get(ticket["id"])
                    self.assertEqual(state["status"], "na_fila")
                    self.assertEqual(state["history"][-1]["reason"], "retry_agendado")
                    self.assertEqual(state["next_attempt_at"], state["history"][-1]["next_attempt_at"])
                now += timedelta(seconds=delay - 1)
                self.assertFalse(self.worker.run_once())
                now += timedelta(seconds=1)

            self.assertTrue(self.worker.run_once())
            self.assertTrue(self.worker.run_once())
            self.assertFalse(self.worker.run_once())
            done, dead = (self.store.get(ticket["id"]) for ticket in (transient, permanent))
            self.assertEqual(done["status"], "concluida")
            self.assertEqual(dead["status"], "dlq")
            self.assertEqual(dead["cycle_attempt"], 3)
            self.assertEqual([k["attempt"] for k in dead["history"] if k["status"] == "falhou"], [1, 2, 3])
            self.assertEqual({entry["request_id"] for entry in dead["history"]}, {permanent["request_id"]})
            self.assertIsNone(dead["next_attempt_at"])
            self.assertEqual(self.store.list_recent("dlq")[0]["id"], dead["id"])

            manual_request = str(uuid4())
            outstanding = self.store.retry(dead["id"], manual_request)
            self.assertEqual((outstanding["attempt"], outstanding["cycle_attempt"]), (4, 1))
            self.assertEqual(self.store.list_recent("dlq"), [])
            stale = self.store.claim()
            self.store.release(stale)
            replacement = self.store.claim()
            self.assertFalse(self.store.finish(stale, "falhou", 0.01))
            self.assertTrue(self.store.finish(replacement, "falhou", 0.02))
            state = self.store.get(dead["id"])
            self.assertEqual((state["attempt"], state["cycle_attempt"], state["status"]), (5, 2, "na_fila"))
            self.assertEqual(state["history"][-1]["next_attempt_at"], state["next_attempt_at"])
            self.assertEqual({entry["request_id"] for entry in state["history"] if entry["attempt"] >= 4},
                             {manual_request})
