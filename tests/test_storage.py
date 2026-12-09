import io
import unittest
from datetime import timedelta
from contextlib import redirect_stdout
from unittest.mock import MagicMock
from uuid import uuid4

from bson import BSON
from pymongo.errors import AutoReconnect, DuplicateKeyError

from filalab.storage import Conflict, Store
from filalab.telemetry import Telemetry


class StoreEventTests(unittest.TestCase):
    def setUp(self):
        self.telemetry = Telemetry()
        self.addCleanup(self.telemetry.close)
        db = MagicMock()
        self.store = Store(db, self.telemetry)
        self.collection = self.store.collection
        self.logs = io.StringIO()
        logging = redirect_stdout(self.logs)
        logging.__enter__()
        self.addCleanup(logging.__exit__, None, None, None)

    def test_replay_keeps_original_correlation_without_second_created_event(self):
        key = str(uuid4())
        request_id = str(uuid4())
        first, created = self.store.create("acesso", "normal", request_id, key=key)
        self.assertTrue(created)
        stored = self.collection.insert_one.call_args.args[0]
        # Simula a conversão de datas entre o documento Python e o formato BSON.
        self.collection.find_one.return_value = BSON(BSON.encode(stored)).decode()
        self.collection.insert_one.side_effect = DuplicateKeyError("chave repetida")
        replay, created = self.store.create("acesso", "normal", str(uuid4()), key=key)
        self.assertFalse(created)
        self.assertEqual(replay, first)
        self.assertEqual(replay["request_id"], request_id)
        with self.assertRaises(Conflict):
            self.store.create("acesso", "falha", str(uuid4()), key=key)
        self.assertEqual(self.logs.getvalue().count('"ticket.created"'), 1)
        self.assertNotIn(key, self.logs.getvalue())

    def test_interrupted_write_has_no_success_event(self):
        self.collection.insert_one.side_effect = AutoReconnect("falha transitória")
        with self.assertRaises(AutoReconnect):
            self.store.create("acesso", "normal", str(uuid4()), key=str(uuid4()))
        self.assertNotIn("ticket.created", self.logs.getvalue())

    def test_stale_lease_does_not_emit_business_completion(self):
        self.store.create("cadastro", "normal", str(uuid4()), key=None)
        claimed = dict(self.collection.insert_one.call_args.args[0], status="em_processamento",
                       lease_token=uuid4().hex)
        self.collection.find_one_and_update.return_value = None
        self.assertFalse(self.store.finish(claimed, "concluida", 0.42))
        self.assertNotIn("ticket.completed", self.logs.getvalue())
        self.assertIn("worker.lease_lost", self.logs.getvalue())
        condition = self.collection.find_one_and_update.call_args.args[0]
        self.assertEqual(condition["lease_token"], claimed["lease_token"])

    def test_failure_transition_atomically_schedules_or_dead_letters(self):
        self.store.create("acesso", "permanente", str(uuid4()), key=None)
        job = dict(self.collection.insert_one.call_args.args[0], status="em_processamento",
                   lease_token=uuid4().hex)
        # Simula uma reserva bem-sucedida em cada tentativa. Os campos checados
        # são o filtro e a única atualização que o Store entrega ao driver.
        self.collection.find_one_and_update.return_value = job
        for cycle in (1, 2, 3):
            job.update(attempt=cycle, cycle_attempt=cycle)
            self.assertTrue(self.store.finish(job, "falhou", 0.3))
            owner, update = self.collection.find_one_and_update.call_args.args
            self.assertEqual(owner, {"_id": job["_id"], "status": "em_processamento",
                                     "lease_token": job["lease_token"]})
            self.assertCountEqual(update["$unset"], ["lease_token", "lease_until"])
            persisted = update["$set"]
            failed, following = update["$push"]["history"]["$each"]
            self.assertEqual(failed["status"], "falhou")
            self.assertEqual(failed["reason"], "falha_persistente")
            if cycle == 3:
                self.assertEqual(persisted["status"], "dlq")
                self.assertEqual(following["reason"], "limite_tentativas")
                self.assertNotIn("next_attempt_at", persisted)
            else:
                due = failed["at"] + timedelta(seconds=2 * cycle)
                self.assertEqual(persisted["next_attempt_at"], due)
                self.assertEqual(following["next_attempt_at"], due)
                self.assertEqual(persisted["attempt"], cycle + 1)
                self.assertEqual(persisted["cycle_attempt"], cycle + 1)
                self.assertEqual(persisted["status"], "na_fila")
