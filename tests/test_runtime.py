import io
import math
import os
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, Mock, call, patch

from pymongo.errors import ConnectionFailure, InvalidURI, OperationFailure, ServerSelectionTimeoutError

from filalab.runtime import Runtime, make_app, mongo_settings
from filalab.telemetry import Telemetry
from filalab.web import create_app


class SecretTests(unittest.TestCase):
    def test_mounted_file_overrides_environment_uri(self):
        with TemporaryDirectory() as directory:
            secret = Path(directory) / "mongodb-uri"
            secret.write_text("mongodb://vault.test/\n", encoding="utf-8")
            uri, db = mongo_settings({"MONGODB_URI_FILE": str(secret), "MONGODB_URI": "mongodb://env.test/",
                                      "MONGODB_DB": "lab"})
        self.assertEqual((uri, db), ("mongodb://vault.test/", "lab"))

    def test_missing_mounted_secret_fails_without_fallback_or_credential_disclosure(self):
        password = "only_for_this_test"
        with TemporaryDirectory() as directory:
            filename = Path(directory) / "ausente"
            env = {"MONGODB_URI_FILE": str(filename), "MONGODB_URI": f"mongodb://lab:{password}@env.test/"}
            with self.assertRaises(RuntimeError) as raised:
                mongo_settings(env)
        message = str(raised.exception)
        self.assertIn("MONGODB_URI_FILE", message)
        self.assertNotIn(password, message)
        self.assertNotIn("env.test", message)

    def test_driver_error_does_not_disclose_its_uri(self):
        uri = "mongodb://lab:senha-sintetica@db.test/"
        with patch.dict(os.environ, {"MONGODB_URI": uri}, clear=True), \
             patch("filalab.runtime.MongoClient", side_effect=InvalidURI(uri)), \
             redirect_stdout(io.StringIO()) as output, self.assertRaises(RuntimeError) as raised:
            make_app()
        self.assertNotIn("senha-sintetica", str(raised.exception) + output.getvalue())
        self.assertTrue(raised.exception.__suppress_context__)


class LifecycleTests(unittest.TestCase):
    def new_runtime(self):
        runtime = Runtime(MagicMock(), "test", Mock())
        runtime.store = Mock()
        runtime.worker = Mock()
        return runtime

    def test_monitor_initializes_once_after_database_recovers(self):
        runtime = self.new_runtime()
        runtime.store.ensure_indexes.side_effect = [ConnectionFailure("simulado"), None]
        runtime.store.ping.return_value = True
        runtime.store.queue_snapshot.return_value = (2, 0.75)
        samples = []

        def next_cycle(_timeout):
            samples.append(runtime.initialized.is_set())
            if len(samples) == 3:
                runtime.draining.set()

        with patch.object(runtime.draining, "wait", side_effect=next_cycle):
            runtime._monitor()
        self.assertEqual(samples, [False, True, True])
        self.assertEqual(runtime.store.ensure_indexes.call_count, 2)
        runtime.worker.start.assert_called_once_with()
        self.assertEqual(runtime.telemetry.mongodb_up.call_args_list, [call(False), call(True), call(True)])
        queue = runtime.telemetry.queue_snapshot.call_args_list
        self.assertTrue(all(math.isnan(v) for v in queue[0].args))
        self.assertEqual(queue[1:], [call(2, 0.75), call(2, 0.75)])

    def test_slo_measurement_failure_keeps_queue_available(self):
        runtime = self.new_runtime()
        runtime.store.ping.return_value = True
        runtime.store.queue_snapshot.return_value = (1, 0)
        sample = {"eligible": 1, "good": 1, "ratio": 1.0}
        runtime.store.slo_snapshot.side_effect = [OperationFailure("slo"), OperationFailure("slo"), sample]
        gates = []

        def next_cycle(_timeout):
            gates.append(runtime.unavailable_diagnostic())
            if len(gates) == 3:
                runtime.draining.set()

        with patch.object(runtime.draining, "wait", side_effect=next_cycle):
            runtime._monitor()
        self.assertEqual(gates, [None, None, None])
        self.assertEqual(runtime.telemetry.observe_slo.call_args_list, [call(None), call(None), call(sample)])
        self.assertEqual(sum(c.args[1] == "slo.sample_failed"
                             for c in runtime.telemetry.event.call_args_list), 1)

    def test_failed_queue_read_disables_readiness_even_if_ping_works(self):
        runtime = self.new_runtime()
        runtime.store.ping.return_value = True
        runtime.store.queue_snapshot.side_effect = [(0, 0), ConnectionFailure("simulado"), (1, 2)]
        client = create_app(runtime.store, runtime.telemetry, runtime.draining, runtime.available).test_client()
        responses = []

        def probe(_timeout):
            responses.append(client.get("/health/ready").status_code)
            if len(responses) == 3:
                runtime.draining.set()

        with patch.object(runtime.draining, "wait", side_effect=probe):
            runtime._monitor()
        self.assertEqual(responses, [200, 503, 200])
        runtime.worker.start.assert_called_once_with()
        self.assertEqual(runtime.telemetry.mongodb_up.call_args_list,
                         [call(True), call(False), call(True)])
        failures = [entry for entry in runtime.telemetry.event.call_args_list
                    if entry.args[1] == "mongodb.unavailable"]
        self.assertEqual([entry.kwargs["operation"] for entry in failures], ["queue_snapshot"])

    def test_outage_logs_once_and_gate_reports_latest_failure_until_recovery(self):
        runtime = self.new_runtime()
        secret = "mongodb://user:private@db.example/"
        runtime.store.ping.side_effect = [True, ServerSelectionTimeoutError(secret), True, True]
        runtime.store.ensure_indexes.side_effect = [None, OperationFailure(secret, code=13), None]
        runtime.store.queue_snapshot.return_value = (0, 0)
        self.assertEqual(runtime.unavailable_diagnostic(), {"reason": "app_starting"})
        gates = []

        def record_gate(_timeout):
            gates.append(runtime.unavailable_diagnostic())
            if len(gates) == 4:
                runtime.draining.set()

        with patch.object(runtime.draining, "wait", side_effect=record_gate), \
             patch("filalab.runtime.monotonic", side_effect=[5, 11.5]):
            runtime._monitor()
        first_failure = {"dependency": "mongodb", "operation": "ping",
                         "reason": "server_selection_timeout", "error_type": "ServerSelectionTimeoutError"}
        self.assertEqual(gates, [None, first_failure,
                                 {"dependency": "mongodb", "operation": "ensure_indexes",
                                  "reason": "authorization_denied", "error_type": "OperationFailure"}, None])
        self.assertEqual(runtime.unavailable_diagnostic(), {"reason": "app_draining"})
        self.assertEqual(runtime.telemetry.event.call_args_list, [
            call("info", "mongodb.ready", dependency="mongodb", recovered=False),
            call("error", "mongodb.unavailable", **first_failure),
            call("info", "mongodb.ready", dependency="mongodb", recovered=True, elapsed_ms=6500),
        ])

    def test_same_app_reopens_reads_and_writes_after_each_outage(self):
        runtime = self.new_runtime()
        offline = ConnectionFailure("MongoDB indisponível")
        runtime.store.ping.side_effect = [True, offline, True, True, True, offline, True]
        # O primeiro ping da recuperação funciona, mas a criação do índice
        # único ainda falha. A API só pode aceitar reenvios no próximo ciclo.
        runtime.store.ensure_indexes.side_effect = [None, offline, None, None]
        runtime.store.queue_snapshot.return_value = (0, 0)
        runtime.store.summary.return_value = {"total": 0, "counts": {}}
        runtime.store.create.return_value = ({"id": "teste"}, True)
        client = create_app(runtime.store, runtime.telemetry, runtime.draining, runtime.available).test_client()
        responses = []

        def probe(_timeout):
            read = client.get("/api/resumo")
            write = client.post("/api/solicitacoes", json={"category": "acesso", "scenario": "normal"})
            responses.append((read.status_code, write.status_code))
            if len(responses) == 7:
                runtime.draining.set()

        with patch.object(runtime.draining, "wait", side_effect=probe):
            runtime._monitor()
        self.assertEqual(responses, [(200, 201), (503, 503), (503, 503), (200, 201),
                                     (200, 201), (503, 503), (200, 201)])
        self.assertEqual(runtime.store.ensure_indexes.call_count, 4)
        self.assertEqual(runtime.store.create.call_count, 4)
        runtime.worker.start.assert_called_once_with()

    def test_shutdown_during_startup_joins_monitor_and_closes_resources_once(self):
        runtime = self.new_runtime()
        checking = threading.Event()

        def wait_for_drain():
            checking.set()
            if not runtime.draining.wait(timeout=2):
                raise AssertionError("O encerramento não sinalizou o monitor.")
            return True

        runtime.store.ping.side_effect = wait_for_drain
        runtime.store.queue_snapshot.return_value = (0, 0)
        runtime.start()
        self.addCleanup(runtime.close)
        self.assertTrue(checking.wait(timeout=2))
        runtime.close()
        runtime.close()
        self.assertFalse(runtime.monitor.is_alive())
        self.assertFalse(runtime.initialized.is_set())
        runtime.worker.start.assert_not_called()
        runtime.worker.stop.assert_called_once()
        runtime.client.close.assert_called_once_with()
        runtime.telemetry.close.assert_called_once_with()

    def test_work_endpoints_wait_for_initialization_while_probes_remain_reachable(self):
        store = Mock()
        store.ping.return_value = True
        store.summary.return_value = {"total": 0, "counts": {}}
        telemetry = Telemetry()
        self.addCleanup(telemetry.close)
        initialized = threading.Event()
        client = create_app(store, telemetry, initialized=initialized).test_client()
        with redirect_stdout(io.StringIO()):
            self.assertEqual(client.get("/health/live").status_code, 200)
            self.assertEqual(client.get("/metrics").status_code, 200)
            self.assertEqual(client.get("/health/ready").status_code, 503)
            self.assertEqual(client.get("/api/resumo").status_code, 503)
            self.assertEqual(client.post("/api/solicitacoes", json={"category": "acesso",
                                                                   "scenario": "normal"}).status_code, 503)
            store.ping.assert_not_called()
            store.summary.assert_not_called()
            store.create.assert_not_called()
            initialized.set()
            self.assertEqual(client.get("/health/ready").status_code, 200)
            self.assertEqual(client.get("/api/resumo").status_code, 200)
