import threading
import unittest
from datetime import datetime, timezone
from unittest.mock import patch
from flask import Flask
from app.views import _attach_gantt_apg_async, _GANTT_APG_CACHE

class GanttPresenceTests(unittest.TestCase):
    def test_board_does_not_wait_for_apg_and_uses_completed_result(self):
        _GANTT_APG_CACHE.clear()
        started = threading.Event()
        release = threading.Event()
        done = threading.Event()
        app = Flask(__name__)
        start = datetime(2026, 12, 1, tzinfo=timezone.utc)
        end = datetime(2026, 12, 2, tzinfo=timezone.utc)
        rows = [{"envision_flight_id": 123}]
        def slow_lookup(snapshot, **kwargs):
            started.set()
            release.wait(3)
            snapshot[0].update(apg_plan_id=456, apg_has_plan=True, apg_plan_status="active")
            done.set()
        with patch("app.views.attach_apg_presence_to_rows", side_effect=slow_lookup):
            self.assertTrue(_attach_gantt_apg_async(rows, start, end, app))
            self.assertTrue(started.wait(1))
            self.assertTrue(rows[0]["apg_presence_pending"])
            release.set()
            self.assertTrue(done.wait(2))
            # Wait for the background thread to publish its result.
            for thread in threading.enumerate():
                if thread is not threading.current_thread() and thread.daemon:
                    thread.join(timeout=2)
            self.assertFalse(_attach_gantt_apg_async(rows, start, end, app))
            self.assertEqual(rows[0]["apg_plan_id"], 456)

if __name__ == "__main__":
    unittest.main()
