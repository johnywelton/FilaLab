import io
import threading
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock
from uuid import uuid4

from pymongo.errors import ServerSelectionTimeoutError

from filalab.storage import Conflict, Store
from filalab.telemetry import Telemetry
from filalab.web import create_app


class WebContractTests(unittest.TestCase):
    def setUp(self):
        self.store = Mock(spec=Store)
        self.store.ping.return_value = True
        self.telemetry = Telemetry()
        self.addCleanup(self.telemetry.close)
        self.draining = threading.Event()
        app = create_app(self.store, self.telemetry, self.draining)
        app.config["TESTING"] = True
        self.client = app.test_client()
        logs = redirect_stdout(io.StringIO())
        logs.__enter__()
        self.addCleanup(logs.__exit__, None, None, None)

    def test_ui_is_an_html_application(self):
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.mimetype, "text/html")
        self.assertIn("FilaLab", response.get_data(as_text=True))

    def test_create_and_replay_are_correlated(self):
        request_id = str(uuid4())
        key = str(uuid4())
        body = {"category": "acesso", "scenario": "normal"}
        headers = {"X-Request-ID": request_id, "Idempotency-Key": key}
        ticket = {"id": "abcdef123456789012345678", "request_id": request_id}
        self.store.create.side_effect = [(ticket, True), (ticket, False)]
        for expected in (201, 200):
            response = self.client.post("/api/solicitacoes", json=body, headers=headers)
            self.assertEqual(response.status_code, expected)
            self.assertEqual(response.json["id"], ticket["id"])
            self.assertEqual(response.headers["X-Request-ID"], request_id)
        self.store.create.assert_called_with("acesso", "normal", request_id, key=key)

    def test_validation_never_sends_malformed_payload_to_mongo(self):
        for payload in ([], {"category": "desconhecida", "scenario": "normal"},
                        {"category": "acesso", "scenario": {"$ne": "lento"}}):
            with self.subTest(payload=payload):
                response = self.client.post("/api/solicitacoes", json=payload)
                self.assertEqual(response.status_code, 400)
                self.assertTrue(response.json["error"])
                self.assertEqual(response.json["request_id"], response.headers["X-Request-ID"])
        self.store.create.assert_not_called()

    def test_failed_mongo_is_distinct_from_process_failure(self):
        self.store.ping.side_effect = ServerSelectionTimeoutError("teste de indisponibilidade")
        self.store.summary.side_effect = self.store.ping.side_effect
        self.assertEqual(self.client.get("/health/live").status_code, 200)
        self.assertEqual(self.client.get("/health/ready").status_code, 503)
        self.assertEqual(self.client.get("/api/resumo").status_code, 503)
        metrics = self.client.get("/metrics")
        self.assertEqual(metrics.status_code, 200)
        self.assertIn(b"filalab_mongodb_up 0.0", metrics.data)

    def test_readiness_during_drain(self):
        self.draining.set()
        self.assertEqual(self.client.get("/health/ready").status_code, 503)
        self.assertEqual(self.client.get("/health/live").status_code, 200)

    def test_retry_conflict_and_missing_ticket(self):
        ticket_id = "0123456789abcdef01234567"
        self.store.retry.side_effect = Conflict("Solicitação em processamento.")
        retry = self.client.post(f"/api/solicitacoes/{ticket_id}/reprocessar")
        self.assertEqual(retry.status_code, 409)
        self.store.get.side_effect = KeyError(ticket_id)
        self.assertEqual(self.client.get(f"/api/solicitacoes/{ticket_id}").status_code, 404)
