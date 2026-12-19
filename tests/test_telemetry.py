import io
import json
import socket
import unittest
from contextlib import redirect_stdout
from threading import Barrier, Event, Lock
from unittest.mock import Mock, patch
from uuid import uuid4

from prometheus_client.parser import text_string_to_metric_families
from pymongo.errors import (
    AutoReconnect, ConnectionFailure, NetworkTimeout, OperationFailure,
    ServerSelectionTimeoutError, WaitQueueTimeoutError,
)

from filalab.telemetry import Telemetry, _GelfSender, mongo_failure_reason
from filalab.worker import PROFILES, Worker


class TelemetryTests(unittest.TestCase):
    def setUp(self):
        with patch.dict("os.environ", {"GRAYLOG_HOST": ""}):
            self.telemetry = Telemetry()
        self.addCleanup(self.telemetry.close)

    def samples(self, name):
        families = text_string_to_metric_families(self.telemetry.render().decode("utf-8"))
        return [s for family in families for s in family.samples if s.name == name]

    def test_business_outcomes_and_histogram(self):
        self.telemetry.created("cadastro", "falha")
        self.telemetry.finished("cadastro", "falhou", 0.75)
        self.telemetry.retried("cadastro")
        self.telemetry.finished("cadastro", "concluida", 0.35)
        created = self.samples("filalab_tickets_created_total")
        self.assertTrue(any(s.labels == {"category": "cadastro", "scenario": "falha"} and s.value == 1
                            for s in created))
        finished = self.samples("filalab_tickets_finished_total")
        self.assertEqual({s.labels["outcome"] for s in finished if s.value}, {"falhou", "concluida"})
        duration = self.samples("filalab_ticket_processing_duration_seconds_sum")
        self.assertAlmostEqual(sum(s.value for s in duration), 1.1)
        self.assertEqual(sum(s.value for s in self.samples("filalab_tickets_retried_total")), 1)

    def test_worker_gauges_match_snapshot_while_idle_busy_and_stopped(self):
        store = Mock()
        worker = Worker(store, self.telemetry, concurrency=2)
        ready = Barrier(3, timeout=3)
        resume = Event()
        jobs = iter([{"scenario": "normal", "attempt": 1}, None])
        lock = Lock()

        def claim():
            with lock:
                job = next(jobs, None)
            if job is None:
                ready.wait()
                resume.wait(3)
            return job

        def finish(*args):
            ready.wait()
            resume.wait(3)
            return True

        def check(active, busy):
            self.assertEqual(worker.snapshot(), {"configured": 2, "active": active, "busy": busy})
            for metric, count in [("filalab_worker_active", active), ("filalab_worker_busy", busy)]:
                samples = self.samples(metric)
                self.assertEqual({s.labels["worker_id"] for s in samples}, {"1", "2"})
                self.assertEqual(sum(s.value for s in samples), count)

        check(0, 0)
        store.claim.side_effect = claim
        store.finish.side_effect = finish
        with patch.dict(PROFILES, {"normal": (0, "concluida")}):
            worker.start()
            try:
                ready.wait()
                check(2, 1)
                busy_id = next(s.labels["worker_id"] for s in self.samples("filalab_worker_busy") if s.value)
            finally:
                worker.request_stop()
                resume.set()
                self.assertTrue(worker.stop(timeout=2))
        check(0, 0)
        finished = [s.labels for s in self.samples("filalab_worker_attempts_total") if s.value]
        self.assertEqual(finished, [{"worker_id": busy_id, "outcome": "concluida"}])

    def test_worker_histogram_only_observes_committed_attempts(self):
        store = Mock()
        worker = Worker(store, self.telemetry, concurrency=2)
        store.claim.return_value = {"scenario": "falha", "attempt": 1}
        store.finish.side_effect = [True, False, AutoReconnect("simulado")]
        with patch.dict(PROFILES, {"falha": (0, "falhou")}), \
             patch("filalab.worker.monotonic", side_effect=[1, 1.5, 2, 3, 4, 5]):
            worker.run_once(worker_id=2)
            worker.run_once(worker_id=1)  # Reserva perdida.
            with self.assertRaises(AutoReconnect):
                worker.run_once(worker_id=2)
        self.assertEqual(worker.snapshot()["busy"], 0)
        self.assertTrue(all(s.value == 0 for s in self.samples("filalab_worker_busy")))
        attempts = self.samples("filalab_worker_attempts_total")
        self.assertEqual(len(attempts), 4)
        self.assertEqual([(s.labels, s.value) for s in attempts if s.value],
                         [({"worker_id": "2", "outcome": "falhou"}, 1)])
        for suffix, expected in [("_count", 1), ("_sum", 0.5)]:
            duration = self.samples("filalab_worker_processing_duration_seconds" + suffix)
            self.assertEqual({s.labels["worker_id"]: s.value for s in duration}, {"1": 0, "2": expected})

    def test_database_failure_is_measured_and_propagated(self):
        with self.telemetry.db_operation("get"):
            pass
        with self.assertRaises(ConnectionFailure):
            with self.telemetry.db_operation("get"):
                raise ConnectionFailure("conexão interrompida")
        observed = self.samples("filalab_mongodb_operations_total")
        self.assertEqual({(s.labels["operation"], s.labels["outcome"]) for s in observed if s.value},
                         {("get", "success"), ("get", "error")})

    def test_http_cardinality_is_bounded_for_unknown_paths(self):
        identifiers = [str(uuid4()) for _ in range(8)]
        for identifier in identifiers:
            self.telemetry.http("GET", f"/desconhecida/{identifier}", 404, 0.1)
        samples = self.samples("filalab_http_requests_total")
        failures = [s for s in samples if s.value]
        self.assertEqual(len(failures), 1)
        self.assertEqual(failures[0].value, len(identifiers))
        self.assertEqual(failures[0].labels["status_class"], "4xx")
        self.assertTrue(all(i not in self.telemetry.render().decode() for i in identifiers))

    def test_log_retains_correlation_and_discards_unknown_fields(self):
        stream = io.StringIO()
        request_id = str(uuid4())
        with redirect_stdout(stream):
            self.telemetry.event("info", "http.request", request_id=request_id, status_code=200,
                                 uri="mongodb://nao-registrar", password="segredo-de-teste")
        entry = json.loads(stream.getvalue())
        self.assertEqual(entry["request_id"], request_id)
        self.assertEqual(entry["event"], "http.request")
        self.assertEqual(entry["status_code"], 200)
        self.assertIn("timestamp", entry)
        self.assertNotIn("segredo-de-teste", stream.getvalue())
        self.assertNotIn("mongodb://", stream.getvalue())

    def test_mongo_diagnosis_only_asserts_what_the_driver_observed(self):
        dns = AutoReconnect("não foi possível estabelecer a conexão")
        dns.__cause__ = socket.gaierror(socket.EAI_AGAIN, "falha no DNS")
        cases = [
            (dns, "dns_failure"),
            (ServerSelectionTimeoutError("mongo:27017: [Errno 111] Connection refused"), "connection_refused"),
            (ServerSelectionTimeoutError("No primary available for writes"), "server_selection_timeout"),
            (NetworkTimeout("timed out"), "network_timeout"),
            (WaitQueueTimeoutError("pool busy"), "pool_timeout"),
            (OperationFailure("auth", 18), "authentication_failed"),
            (OperationFailure("denied", 13), "authorization_denied"),
            (OperationFailure("other", 2), "operation_failed"),
            (ConnectionFailure("disconnected"), "connection_lost"),
        ]
        for exc, expected in cases:
            with self.subTest(reason=expected):
                self.assertEqual(mongo_failure_reason(exc), expected)

    def test_dependency_incident_has_the_same_readable_diagnosis_on_stdout_and_gelf(self):
        stream = io.StringIO()
        secret = "mongodb://admin:segredo-sintetico@mongo:27017/"
        exc = ServerSelectionTimeoutError(f"Falha {secret} [Errno 111] Connection refused")
        with redirect_stdout(stream):
            self.telemetry.event("error", "mongodb.unavailable", dependency="mongodb",
                                 operation="ping", reason=mongo_failure_reason(exc),
                                 error_type=type(exc).__name__, uri=secret, message=str(exc), action=str(exc))
            self.telemetry.event("info", "mongodb.ready", dependency="mongodb", recovered=True, elapsed_ms=3200)
        down, up = [json.loads(line) for line in stream.getvalue().splitlines()]
        self.assertIn("MongoDB indisponível", stream.getvalue())
        self.assertIn("conexão foi recusada", down["message"])
        self.assertIn("porta", down["action"])
        self.assertEqual(down["reason"], "connection_refused")
        self.assertEqual(down["operation"], "ping")
        self.assertEqual(down["error_type"], "ServerSelectionTimeoutError")
        self.assertNotIn("segredo-sintetico", stream.getvalue())
        packet = json.loads(_GelfSender._payload(down, 1))
        self.assertEqual(packet["short_message"], down["message"])
        self.assertEqual(packet["_action"], down["action"])
        self.assertEqual(packet["_dependency"], "mongodb")
        self.assertEqual(packet["_event"], "mongodb.unavailable")
        self.assertNotIn("segredo-sintetico", json.dumps(packet))
        self.assertIn("recuperou", up["message"])
        self.assertEqual(up["elapsed_ms"], 3200)
