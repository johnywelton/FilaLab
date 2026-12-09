import unittest
from threading import Event
from unittest.mock import Mock, patch

from pymongo.errors import AutoReconnect

from filalab.worker import PROFILES, Worker


class WorkerTests(unittest.TestCase):
    def test_fault_reproduces_on_first_attempt_and_recovers_on_retry(self):
        store = Mock()
        first = {"scenario": "falha", "attempt": 1}
        retry = {"scenario": "falha", "attempt": 2}
        store.claim.side_effect = [first, retry, None]
        worker = Worker(store, Mock())
        with patch.dict(PROFILES, {"falha": (0, "falhou"), "normal": (0, "concluida")}):
            self.assertTrue(worker.run_once())
            self.assertTrue(worker.run_once())
            self.assertFalse(worker.run_once())
        self.assertEqual([(call.args[0], call.args[1]) for call in store.finish.call_args_list],
                         [(first, "falhou"), (retry, "concluida")])

    def test_shutdown_makes_inflight_job_recoverable(self):
        store = Mock()
        claimed = Event()
        job = {"scenario": "lento", "attempt": 1}

        def claim():
            claimed.set()
            return job

        store.claim.side_effect = claim
        worker = Worker(store, Mock())
        self.addCleanup(worker.stop)
        worker.start()
        self.assertTrue(claimed.wait(2))
        self.assertTrue(worker.stop(timeout=2))
        store.release.assert_called_once_with(job)
        store.finish.assert_not_called()

    def test_worker_continues_claiming_after_disconnect(self):
        store = Mock()
        job = {"scenario": "normal", "attempt": 1}
        offline = AutoReconnect("MongoDB indisponível")
        store.claim.side_effect = [offline, offline, job]
        worker = Worker(store, Mock())
        store.finish.side_effect = lambda *_args: worker.request_stop()
        with patch.object(worker._stopping, "wait", return_value=False):
            worker._run()
        self.assertEqual(store.claim.call_count, 3)
        self.assertEqual(store.finish.call_args.args[:2], (job, "concluida"))
        self.assertEqual([call.args for call in worker.telemetry.event.call_args_list],
                         [("error", "worker.mongo_unavailable"), ("info", "worker.mongo_recovered")])
        failure, recovery = worker.telemetry.event.call_args_list
        self.assertEqual(failure.kwargs, {"dependency": "mongodb", "reason": "connection_lost",
                                          "error_type": "AutoReconnect"})
        self.assertEqual(recovery.kwargs, {"dependency": "mongodb"})
