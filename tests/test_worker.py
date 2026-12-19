import unittest
from threading import Event, Lock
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
        worker.telemetry.worker_finished.assert_not_called()
        self.assertEqual(worker.snapshot(), {"active": 0, "busy": 0, "configured": 1})

    def test_stop_signals_every_consumer_and_releases_every_reservation(self):
        store = Mock()
        claimed = Event()
        reservations = []
        lock = Lock()

        def claim():
            with lock:
                job = {"id": len(reservations), "scenario": "lento", "attempt": 1}
                reservations.append(job)
                if len(reservations) == 5:
                    claimed.set()
                return job

        store.claim.side_effect = claim
        worker = Worker(store, Mock(), concurrency=5)
        self.addCleanup(worker.stop)
        worker.start()
        worker.start()
        self.assertTrue(claimed.wait(2))
        self.assertTrue(worker.stop(timeout=2))
        self.assertEqual(len(reservations), 5)
        self.assertCountEqual([c.args[0]["id"] for c in store.release.call_args_list], range(5))
        store.finish.assert_not_called()

    def test_shutdown_during_startup_prevents_starting_more_consumers(self):
        worker = Worker(Mock(), Mock(), concurrency=5)
        with patch("filalab.worker.Thread") as thread:
            thread.return_value.start.side_effect = worker.request_stop
            worker.start()
            worker.start()
            thread.return_value.start.assert_called_once_with()

    def test_partial_startup_failure_stops_only_started_threads(self):
        worker = Worker(Mock(), Mock(), concurrency=5)
        first, failed = Mock(), Mock()
        first.is_alive.return_value = False
        failed.start.side_effect = RuntimeError("sem recursos")
        with patch("filalab.worker.Thread", side_effect=[first, failed]):
            with self.assertRaises(RuntimeError):
                worker.start()
        self.assertTrue(worker._stopping.is_set())
        self.assertTrue(worker.stop())
        first.join.assert_called_once()
        failed.join.assert_not_called()

    def test_shutdown_uses_a_single_timeout_for_the_entire_group(self):
        worker = Worker(Mock(), Mock(), concurrency=3)
        threads = [Mock() for _ in range(3)]
        with patch("filalab.worker.Thread", side_effect=threads), \
             patch("filalab.worker.monotonic", side_effect=[0, 0, 4, 6]):
            worker.start()
            self.assertFalse(worker.stop(timeout=5))
        self.assertEqual([thread.join.call_args.args[0] for thread in threads], [5, 1, 0])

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

    def test_transient_and_permanent_retry_profiles_honor_manual_cycles(self):
        store = Mock()
        worker = Worker(store, Mock())
        with patch.dict(PROFILES, {"falha": (0, "falhou"), "normal": (0, "concluida")}):
            for scenario, cycle, expected in (("transitoria", 1, "falhou"),
                                              ("transitoria", 2, "falhou"),
                                              ("transitoria", 3, "concluida"),
                                              ("permanente", 3, "falhou"),
                                              ("permanente", 1, "falhou")):
                with self.subTest(scenario=scenario, cycle=cycle):
                    job = {"scenario": scenario, "cycle_attempt": cycle, "attempt": 3 + cycle}
                    store.claim.return_value = job
                    self.assertTrue(worker.run_once())
                    self.assertEqual(store.finish.call_args.args[:2], (job, expected))
