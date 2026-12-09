import io
import json
import threading
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock
from uuid import uuid4

from pymongo.errors import OperationFailure, ServerSelectionTimeoutError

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
        self.output = io.StringIO()
        logs = redirect_stdout(self.output)
        logs.__enter__()
        self.addCleanup(logs.__exit__, None, None, None)

    def test_ui_is_an_html_application(self):
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.mimetype, "text/html")
        self.assertIn("FilaLab", response.get_data(as_text=True))

    def test_slo_empty_window_and_missing_sample_are_distinct(self):
        endpoint = "/api/laboratorio/slo"
        self.assertEqual(self.client.get(endpoint).status_code, 503)
        empty = {"target": 0.95, "ratio": None, "eligible": 0, "good": 0}
        self.telemetry.observe_slo(empty)
        self.assertEqual(self.client.get(endpoint).get_json(), empty)
        metrics = self.client.get("/metrics").get_data(as_text=True)
        self.assertIn("filalab_slo_eligible_tickets 0.0", metrics)
        self.assertIn("filalab_slo_attainment_ratio NaN", metrics)
        self.telemetry.observe_slo(None)
        self.assertEqual(self.client.get(endpoint).status_code, 503)
        self.assertIn("filalab_slo_eligible_tickets NaN", self.telemetry.render().decode())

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

    def test_driver_error_is_diagnosed_in_the_same_http_record(self):
        driver_text = "mongodb://user:example-sensitive-password@mongo/"
        error = OperationFailure(driver_text, code=18)
        request_id = str(uuid4())
        body = {"category": "acesso", "scenario": "normal"}
        detail = "/api/solicitacoes/0123456789abcdef01234567"
        for method, path, operation in (
            ("GET", "/api/resumo", "summary"), ("GET", "/api/solicitacoes", "list_recent"),
            ("POST", "/api/solicitacoes", "create"), ("GET", detail, "get"),
            ("POST", detail + "/reprocessar", "retry"),
        ):
            with self.subTest(operation=operation):
                getattr(self.store, operation).side_effect = error
                response = self.client.open(path, method=method, json=body if method == "POST" else None,
                                            headers={"X-Request-ID": request_id})
                record = json.loads(self.output.getvalue().splitlines()[-1])
                self.assertEqual((response.status_code, record["status_code"]), (503, 503))
                self.assertEqual((record["event"], record["request_id"]), ("http.request", request_id))
                self.assertEqual(record["request_id"], response.json["request_id"])
                self.assertEqual((record["dependency"], record["failure_source"]), ("mongodb", "request"))
                self.assertEqual((record["operation"], record["reason"]), (operation, "authentication_failed"))
                self.assertEqual(record["error_type"], "OperationFailure")
                self.assertIn("MongoDB", record["message"])
                self.assertNotIn("example-sensitive-password", response.get_data(as_text=True) + self.output.getvalue())

    def test_gated_request_reports_monitor_failure_and_clears_it_after_recovery(self):
        cause = {"dependency": "mongodb", "operation": "ping", "error_type": "ServerSelectionTimeoutError",
                 "reason": "server_selection_timeout"}
        diagnostic = Mock(side_effect=[cause, None])
        client = create_app(self.store, self.telemetry, unavailable_diagnostic=diagnostic).test_client()
        self.store.summary.return_value = {}
        failed = client.get("/api/resumo")
        self.store.summary.assert_not_called()
        self.assertEqual(client.get("/api/resumo").status_code, 200)
        failure, success = [json.loads(line) for line in self.output.getvalue().splitlines()]
        for key, value in cause.items():
            self.assertEqual(failure[key], value)
            self.assertNotIn(key, success)
        self.assertEqual(failed.status_code, 503)
        self.assertEqual(failure["request_id"], failed.headers["X-Request-ID"])
        self.assertEqual(failure["failure_source"], "monitor")
        self.assertEqual(failure["route"], "/api/resumo")

    def test_startup_and_drain_are_logged_as_application_states(self):
        client = create_app(self.store, self.telemetry, self.draining, threading.Event()).test_client()
        self.assertEqual(client.get("/api/resumo").status_code, 503)
        self.draining.set()
        self.assertEqual(client.get("/api/resumo").status_code, 503)
        startup, drain = [json.loads(line) for line in self.output.getvalue().splitlines()]
        self.assertEqual([startup["reason"], drain["reason"]], ["app_starting", "app_draining"])
        for record in (startup, drain):
            self.assertNotIn("dependency", record)
            self.assertNotIn("error_type", record)

    def test_retry_conflict_and_missing_ticket(self):
        ticket_id = "0123456789abcdef01234567"
        self.store.retry.side_effect = Conflict("Solicitação em processamento.")
        retry = self.client.post(f"/api/solicitacoes/{ticket_id}/reprocessar")
        self.assertEqual(retry.status_code, 409)
        self.store.get.side_effect = KeyError(ticket_id)
        self.assertEqual(self.client.get(f"/api/solicitacoes/{ticket_id}").status_code, 404)
