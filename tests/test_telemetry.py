import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch
from uuid import uuid4

from prometheus_client.parser import text_string_to_metric_families
from pymongo.errors import ConnectionFailure

from filalab.telemetry import Telemetry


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
