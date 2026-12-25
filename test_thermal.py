"""Run from the checkout with python -m unittest -v."""
import json
from pathlib import Path
import unittest

from thermal import Device, Lease, timing
from replay import replay
from simulate import run


class PolicyTests(unittest.TestCase):
    def setUp(self):
        self.d = Device()

    def start(self):
        self.d.report(0, 2, 1, 36, 0)
        self.d.enqueue("a")
        return self.d.dispatch(0)

    def test_handover_requires_stop_ack(self):
        d = self.d
        old = self.start()
        self.assertEqual(d.report(1, 2, 2, 52, 1), "HOT")
        d.report(1, 8, 1, 35, 0)
        self.assertIsNone(d.dispatch(1))
        self.assertFalse(d.finish(1, old))
        self.assertTrue(d.stopped(1.1, old))
        self.assertFalse(d.stopped(1.2, old))
        d.enqueue("b")
        retry = d.dispatch(1.3)
        self.assertEqual(retry, Lease("a", 2, 8, 1))
        self.assertFalse(d.finish(2, old))
        self.assertTrue(d.finish(2.1, retry))
        self.assertFalse(d.finish(2.2, retry))
        self.assertFalse(d.enqueue("a"))
        self.assertEqual(d.finished, {"a"})
        self.assertEqual(len(d.slots[2].starts), 1)

    def test_expiry_does_not_authorize_replay(self):
        old = self.start()
        self.assertEqual(self.d.expire(10), [])
        self.assertEqual(self.d.expire(10.01), [2])
        self.assertFalse(self.d.finish(11, old))
        self.assertFalse(self.d.retry)
        self.assertTrue(self.d.slots[2].draining)

    def test_late_heartbeat_cannot_clear_pending_stop(self):
        old = self.start()
        self.assertEqual(self.d.report(12, 2, 2, 36, 1), "STOP_PENDING")
        self.assertFalse(self.d.finish(12, old))

    def test_stale_messages_and_wrong_epoch(self):
        old = self.start()
        self.assertEqual(self.d.report(1, 2, 1, 53, 1), "STALE")
        self.assertEqual(self.d.report(2, 2, 2, 53, 1, epoch=9), "STALE")
        self.assertFalse(self.d.finish(2, Lease("a", 1, 2, 9)))
        self.assertTrue(self.d.finish(2, old))

    def test_fifth_completion_and_two_recovery_conditions(self):
        d = self.d
        for i in range(5):
            d.report(i, 0, i+1, 35, i)
            d.enqueue(str(i))
            self.assertTrue(d.finish(i, d.dispatch(i)))
        self.assertEqual(d.slots[0].mode, "COOLING")
        self.assertEqual(d.report(303, 0, 6, 38, 5), "COOLING")
        self.assertEqual(d.report(304, 0, 7, 43, 5), "COOLING")
        self.assertEqual(d.report(305, 0, 8, 42, 5), "READY")

    def test_rolling_window_and_ninth_start(self):
        d = self.d
        d.slots[1].starts.extend(range(8))
        d.enqueue("ninth")
        d.report(3599.9, 1, 1, 35, 8)
        self.assertIsNone(d.dispatch(3599.9))
        d.report(3600, 1, 2, 35, 7)
        self.assertEqual(d.dispatch(3600).slot, 1)
        self.assertEqual(len(d.slots[1].starts), 8)

    def test_cap_eight_per_device(self):
        for i in range(10):
            self.d.report(0, i, 1, 35, 0)
            self.d.enqueue(str(i))
        leases = [self.d.dispatch(0) for _ in range(10)]
        self.assertEqual([v.slot for v in leases if v], list(range(8)))
        self.assertEqual(list(self.d.queue), ["8", "9"])

    def test_predictive_guard(self):
        self.d.enqueue("risk")
        self.d.report(0, 0, 1, 46, 0)
        self.assertIsNone(self.d.dispatch(0))
        self.d.report(1, 0, 2, 45.9, 0)
        self.assertEqual(self.d.dispatch(1).slot, 0)

    def test_broken_device_requires_manual_repair(self):
        d = self.d
        d.report(0, 0, 1, 37, 0, "broken")
        self.assertEqual(d.report(600, 0, 2, 34, 0), "BROKEN")

    def test_invalid_sensor_and_accounting(self):
        for temp in (float("nan"), float("inf"), -99, None):
            self.assertEqual(Device().report(0, 1, 1, temp, 0), "SENSOR")
        self.assertEqual(self.d.report(0, 1, 1, 39, 4), "RECONCILE")

    def test_invalid_clock_or_slot(self):
        self.d.expire(2)
        with self.assertRaises(ValueError):
            self.d.expire(1)
        with self.assertRaises(ValueError):
            self.d.report(3, -1, 1, 35, 0)

    def test_retry_waits_if_no_spare(self):
        old = self.start()
        self.d.report(1, 2, 2, 53, 1)
        self.d.stopped(1.1, old)
        self.assertIsNone(self.d.dispatch(1.2))
        self.assertEqual(len(self.d.retry), 1)
        self.d.report(1.3, 8, 1, 35, 0)
        self.assertEqual(self.d.dispatch(1.4).slot, 8)

    def test_silent_timeout_misses_three_second_target(self):
        self.assertTrue(timing(250)["within_target"])
        self.assertFalse(timing(9900)["within_target"])
        self.assertEqual(timing(9900)["end_to_end_ms"], 11150)

    def test_event_replay(self):
        trace = replay()
        self.assertEqual(trace["completed"], ["Q002"])
        self.assertEqual(trace["waiting"], ["Q003"])
        self.assertEqual(trace["starts"], 2)
        events = {e["event"]: e for e in trace["events"]}
        self.assertFalse(events["LATE_RESULT"]["accepted"])
        self.assertEqual(events["STILL_WARM"]["state"], "COOLING")
        self.assertEqual(events["RECOVERED"]["state"], "READY")

    def test_day_and_published_results(self):
        samples = json.loads(Path(__file__).with_name("results.json").read_text("utf8"))
        report = run()
        self.assertEqual(samples["alert"], replay())
        self.assertEqual(samples["day"], report)
        self.assertEqual(report["baseline"]["finished"], 345600)
        self.assertEqual(report["hot"]["starts"], 1729)
        self.assertEqual(report["hot"]["finished"], 1728)
        for name, case in report.items():
            self.assertLessEqual(case["peak_hourly"], 8, name)
            self.assertLessEqual(case.get("peak_concurrency", 0), 8, name)
            self.assertEqual(case["normal_end_overtemp"], 0, name)


if __name__ == "__main__":
    unittest.main()
