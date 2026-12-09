import os
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

from flask import Flask, jsonify
from filalab.tracing import Tracing, current_traceparent, process_ticket, public_trace, register_http_tracing

try:
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
except ImportError:
    TracerProvider = None


PARENT = "00-" + "1" * 32 + "-" + "2" * 16 + "-01"


class TracePresentationTests(unittest.TestCase):
    def test_trace_link_uses_only_a_configured_viewer_and_a_valid_id(self):
        with patch.dict(os.environ, {"FILALAB_TRACE_VIEWER_URL": "http://localhost:16686/"}):
            self.assertEqual(public_trace(PARENT)["trace_url"], "http://localhost:16686/trace/" + "1" * 32)
            self.assertEqual(public_trace(None), {"trace_id": None, "trace_url": None})
            self.assertIsNone(public_trace("00-" + "0" * 32 + "-" + "2" * 16 + "-01")["trace_id"])
            self.assertIsNone(public_trace(PARENT[:-2] + "00")["trace_url"])
        for unsafe in ["javascript:alert(1)", "https://user:pw@host", "//host"]:
            with patch.dict(os.environ, {"FILALAB_TRACE_VIEWER_URL": unsafe}):
                self.assertIsNone(public_trace(PARENT)["trace_url"])

    def test_unconfigured_app_does_not_need_an_exporter(self):
        with patch.dict(os.environ, {}, clear=True):
            tracing = Tracing()
        self.assertIsNone(tracing.current_trace_id())
        with tracing.database("summary"), process_ticket(SimpleNamespace(tracing=tracing), {}):
            pass
        tracing.close()


@unittest.skipIf(TracerProvider is None, "instale as dependências OpenTelemetry de requirements.txt")
class DistributedTraceTests(unittest.TestCase):
    def setUp(self):
        self.exporter = InMemorySpanExporter()
        provider = TracerProvider(shutdown_on_exit=False)
        provider.add_span_processor(SimpleSpanProcessor(self.exporter))
        self.tracing = Tracing(provider)
        self.addCleanup(self.tracing.close)
        self.app = Flask(__name__)
        register_http_tracing(self.app, self.tracing)
        self.parent = None

        @self.app.post("/api/jobs")
        def submit():
            self.parent = current_traceparent()
            with self.tracing.database("create"):
                pass
            return jsonify(ok=True), 201

        @self.app.get("/api/read/<ticket>")
        def read(ticket):
            try:
                with self.tracing.database("get"):
                    raise RuntimeError("mongodb://credencial-sintetica")
            except RuntimeError:
                return jsonify(ok=False), 503

    def test_propagates_w3c_through_http_queue_worker_and_database(self):
        response = self.app.test_client().post("/api/jobs", headers={
            "traceparent": PARENT, "Authorization": "segredo-sintetico",
        })
        self.assertEqual(response.headers["X-Trace-ID"], "1" * 32)
        self.assertIsNone(self.tracing.current_trace_id())
        start = datetime.now(timezone.utc) - timedelta(seconds=3)
        job = {"_id": "ticket", "attempt": 1, "traceparent": self.parent,
               "history": [{"status": "na_fila", "at": start},
                           {"status": "em_processamento", "at": start + timedelta(seconds=2)}]}
        with process_ticket(SimpleNamespace(tracing=self.tracing), job) as span:
            span.set_attribute("filalab.outcome", "concluida")
            with self.tracing.database("finish"):
                pass
        spans = {s.name: s for s in self.exporter.get_finished_spans()}
        expected = {"POST /api/jobs", "mongodb.create", "queue.wait", "worker.process", "mongodb.finish"}
        self.assertEqual(set(spans), expected)
        self.assertEqual({s.context.trace_id for s in spans.values()}, {int("1" * 32, 16)})
        http = spans["POST /api/jobs"]
        self.assertTrue(http.parent.is_remote)
        self.assertEqual(spans["mongodb.create"].parent.span_id, http.context.span_id)
        self.assertEqual(spans["queue.wait"].parent.span_id, http.context.span_id)
        self.assertEqual(spans["worker.process"].parent.span_id, spans["queue.wait"].context.span_id)
        self.assertEqual(spans["mongodb.finish"].parent.span_id, spans["worker.process"].context.span_id)
        self.assertAlmostEqual((spans["queue.wait"].end_time - spans["queue.wait"].start_time) / 1e9, 2.0)
        self.assertNotIn("segredo-sintetico", str([s.attributes for s in spans.values()]))

    def test_errors_are_marked_without_exporting_exception_text_or_query(self):
        response = self.app.test_client().get("/api/read/identificador-privado?token=segredo")
        self.assertEqual(response.status_code, 503)
        span = next(s for s in self.exporter.get_finished_spans() if s.name.startswith("GET "))
        self.assertEqual(span.name, "GET /api/read/<ticket>")
        self.assertEqual(span.status.status_code.name, "ERROR")
        with process_ticket(SimpleNamespace(tracing=self.tracing),
                            {"_id": "x", "attempt": 1, "traceparent": PARENT, "history": []}):
            with self.assertRaises(RuntimeError), self.tracing.database("finish"):
                raise RuntimeError("mongodb://credencial-sintetica")
        spans = self.exporter.get_finished_spans()
        failure = next(s for s in spans if s.name == "mongodb.finish")
        self.assertEqual(failure.status.status_code.name, "ERROR")
        self.assertFalse(failure.events)
        text = str([s.to_json() for s in spans])
        for token in ["identificador-privado", "credencial-sintetica", "token="]:
            self.assertNotIn(token, text)
