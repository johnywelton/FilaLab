import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier
from unittest.mock import MagicMock, patch
from uuid import uuid4

from flask import Flask, g
from pymongo import MongoClient

from filalab.incidents import IncidentConflict, Incidents, register_incidents


class IncidentControlsTests(unittest.TestCase):
    def setUp(self):
        self.telemetry = MagicMock()
        self.control = Incidents(MagicMock(), self.telemetry)
        store = MagicMock()
        store.incidents = self.control
        app = Flask(__name__)

        @app.before_request
        def identify_request():
            g.request_id = "req-test"

        register_incidents(app, store, self.telemetry)
        self.http = app.test_client()
        self.path = "/api/laboratorio/incidente"

    def test_input_validation_and_cross_site_controls(self):
        for value in (14, 121, 30.5, "60", True):
            with self.subTest(duration=value):
                self.assertEqual(self.http.post(self.path, json={"kind": "mongo_lento",
                                                                 "duration_seconds": value}).status_code, 400)
        self.assertEqual(self.http.post(self.path, json={"kind": [], "duration_seconds": 30}).status_code, 400)
        self.assertEqual(self.http.post(self.path, json={}).status_code, 400)
        self.assertEqual(self.http.post(self.path, headers={"Sec-Fetch-Site": "cross-site"}).status_code, 403)
        self.assertEqual(self.http.delete(self.path + "/" + str(uuid4()),
                                          headers={"Sec-Fetch-Site": "cross-site"}).status_code, 403)
        self.assertEqual(self.http.delete(self.path + "/indefinido").status_code, 400)
        self.control.collection.find_one_and_update.assert_not_called()
        self.control.collection.find_one_and_delete.assert_not_called()

    def test_empty_status_and_conflict_do_not_report_success(self):
        self.control.collection.find_one.return_value = None
        self.assertEqual(self.http.get(self.path).json, {"incident": None})
        self.control.collection.find_one_and_update.return_value = {"id": "outro-incidente"}
        self.assertEqual(self.http.post(self.path, json={"kind": "worker_pausado",
                                                         "duration_seconds": 30}).status_code, 409)
        self.control.collection.find_one_and_delete.return_value = None
        self.assertEqual(self.http.delete(self.path + "/" + str(uuid4())).status_code, 409)
        self.telemetry.event.assert_not_called()


@unittest.skipUnless(os.environ.get("MONGO_TEST_URI"), "defina MONGO_TEST_URI para usar o MongoDB de testes")
class MongoIncidentTests(unittest.TestCase):
    def setUp(self):
        self.client = MongoClient(os.environ["MONGO_TEST_URI"], serverSelectionTimeoutMS=3000)
        self.addCleanup(self.client.close)
        self.db = self.client["filalab_test_" + uuid4().hex]
        self.addCleanup(self.client.drop_database, self.db.name)
        self.telemetry = MagicMock()
        self.a = Incidents(self.db, self.telemetry)
        self.b = Incidents(self.db, self.telemetry)

    def test_shared_expiry_cancel_and_effects(self):
        first = self.a.start("worker_pausado", 15, str(uuid4()))
        self.assertEqual(self.b.current(), first)
        self.assertTrue(self.b.worker_paused())
        with patch("filalab.incidents.sleep") as delay:
            self.b.delay_read()
            delay.assert_not_called()
            # Antecipa a mesma condição de tempo verificada pelo MongoDB na expiração natural.
            self.db.lab_incidents.update_one({"id": first["id"]},
                                             {"$set": {"expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
            self.assertFalse(self.a.worker_paused())
            self.assertIsNone(self.b.current())
            current = self.b.start("mongo_lento", 60, str(uuid4()))
            with self.assertRaises(IncidentConflict):
                self.a.cancel(first["id"], str(uuid4()))
            self.assertEqual(self.a.current(), current)
            self.assertFalse(self.a.worker_paused())
            self.a.delay_read()
            delay.assert_called_once_with(2)
            self.b.cancel(current["id"], str(uuid4()))
            self.assertIsNone(self.a.current())
            self.a.delay_read()
            delay.assert_called_once_with(2)

    def test_only_one_concurrent_start_wins(self):
        barrier = Barrier(4)

        def submit():
            barrier.wait(timeout=10)
            try:
                return self.a.start("mongo_lento", 30, str(uuid4()))["id"]
            except IncidentConflict:
                return None

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = [f.result() for f in [pool.submit(submit) for _ in range(4)]]
        self.assertEqual([value for value in results if value], [self.b.current()["id"]])
