"""Historical evidence is an update-only exception for explicit cancellations."""
import json
import unittest
from unittest.mock import Mock, patch

from flask import Flask

from app import db, otp_cache_job
from app.envision_otp_client import EnvisionOtpClient
from app.models import EnvisionOtpFlightCache
from app.otp_cache import otp_assignment_history, upsert_otp_cache_rows
from scripts.backfill_otp_cache import main


class HistoricalCancellationTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.config["SQLALCHEMY_DATABASE_URI"] = "sqlite:///:memory:"
        db.init_app(self.app)
        ctx = self.app.app_context()
        ctx.push()
        self.addCleanup(ctx.pop)
        db.create_all()
        self.source = dict(
            id=123, flightNumberDescription="3C987", flightTypeDescription="Scheduled",
            departurePlaceDescription="WLG", arrivalPlaceDescription="CHT",
            departureScheduled="2026-11-10T23:15:00", arrivalScheduled="2026-11-11T01:00:00",
            flightRegistrationDescription=None, flightRegistrationId=None,
            flightStatusId=8, flightStatusDescription="Cancelled",
            abortCancelCodeId=0, abortCancelCodeDescription=None,
        )
        self.old = dict(self.source, flightStatusId=12, flightStatusDescription="Planning",
                        flightRegistrationDescription="ZK-ABC", flightRegistrationId=90,
                        aircraftOperator="Air Chathams LTD", aircraftStatus="ACTIVE",
                        Captain="Existing", custom={"untouched": True}, Cancelled=False,
                        **{"Delay Codes": "41 | 64", "Delay Minutes Total": 20,
                           "Delay Details": "Existing delays", "Passenger Adult": 19})
        self.reg = dict(id=90, registration="ZK-ABC", operator="Air Chathams", status="INACTIVE")
        self.client = EnvisionOtpClient("https://example.invalid/v1", "u", "p", session=Mock())
        self.client.authenticate = Mock(return_value="fixture")
        self.client.fetch_flights = Mock(return_value=[self.source])
        self.client.fetch_registrations = Mock(return_value=[self.reg])
        self.client.fetch_crew_positions = Mock(return_value=[])
        self.client.enrich_flight = Mock(side_effect=AssertionError("must not re-enrich old flight"))
        upsert_otp_cache_rows([self.old])

    def stored(self):
        return json.loads(EnvisionOtpFlightCache.query.one().row_json)

    def assert_corrected(self):
        result = self.stored()
        self.assertIs(result["Cancelled"], True)
        self.assertEqual(result["reportingStatus"], "Cancelled")
        self.assertEqual(result["cancellationSource"], "flightStatusDescription")
        self.assertEqual(result["originalRegistration"], "ZK-ABC")
        self.assertEqual(result["originalRegistrationId"], 90)
        self.assertNotIn("CancelCode", result)
        for k, v in self.source.items():
            self.assertEqual(result[k], v, k)
        for k in ("Delay Codes", "Delay Details", "Delay Minutes Total", "Captain", "Passenger Adult", "custom"):
            self.assertEqual(result[k], self.old[k], k)
        self.client.enrich_flight.assert_not_called()

    def test_scheduled_job_and_live_isolation(self):
        self.assertEqual(self.client.fetch_otp_flights("2026-11-10", "2026-11-10"), [])
        with patch("app.otp_cache_job.build_envision_otp_client", return_value=self.client), patch.dict(
            otp_cache_job._JOB_STATUS, running=True
        ):
            otp_cache_job._run_job(self.app, date_from="2026-11-10", date_to="2026-11-10",
                                   page_size=100, chunk_days=1, window_days=3, include_details=True)
            status = otp_cache_job.get_otp_cache_job_status()
            self.assertTrue(status["ok"], status["error"])
            self.assertEqual(status["updated"], 1)
        self.assert_corrected()

    def test_backfill_preview_apply_and_repeat(self):
        before = self.stored()
        args = ["backfill", "--date-from", "2026-11-10", "--date-to", "2026-11-10"]
        with patch("scripts.backfill_otp_cache._cache_app", return_value=self.app), patch(
            "scripts.backfill_otp_cache.build_envision_otp_client", return_value=self.client
        ), patch("sys.argv", args):
            self.assertEqual(main(), 0)
            self.assertEqual(before, self.stored())
            args.extend(["--apply", "--include-details"])
            self.assertEqual(main(), 0)
            self.assert_corrected()
            with patch("scripts.backfill_otp_cache.upsert_otp_cache_rows") as write:
                self.assertEqual(main(), 0)
                write.assert_not_called()
        self.assert_corrected()

    def test_reject_insufficient_evidence(self):
        def select(source, prior, regs):
            return self.client.enrich_otp_registrations([source], regs, history={"123": prior})

        for change in [
            dict(flightStatusDescription="Planning"), dict(flightStatusDescription="Not Flown"),
            dict(flightStatusId=12), dict(isCancelled=False), dict(aircraftOperator="Other"),
            dict(departureActual="2026-11-10T23:15:00"), dict(flightTypeDescription="Charter"),
            dict(departurePlaceDescription="CHT"), dict(arrivalPlaceDescription="WLG"),
            dict(flightNumberDescription="3C1"), dict(departureScheduled="2026-11-10T23:16:00"),
            dict(arrivalScheduled="2026-11-11T02:00:00"), dict(flightRegistrationId=999),
        ]:
            with self.subTest(source=change):
                self.assertEqual(select(dict(self.source, **change), self.old, [self.reg]), [])
        for change in [
            dict(id=999), dict(flightStatusId=7), dict(aircraftOperator="Other"), dict(aircraftOperator=None),
            dict(flightStatusDescription="Post Flight Complete"), dict(arrivalLanded="2026-11-11T01:00:00"),
            dict(flightRegistrationId=None), dict(flightRegistrationDescription="ZK-XYZ"),
            dict(_otpWithheld=True), dict(originalRegistration="ZK-XYZ"),
        ]:
            with self.subTest(cache=change):
                self.assertEqual(select(self.source, dict(self.old, **change), [self.reg]), [])
        for directory in ([], [dict(self.reg, operator="Other")], [self.reg, dict(self.reg, id=91)]):
            self.assertEqual(select(self.source, self.old, directory), [])
        self.assertEqual(select(self.source, None, [self.reg]), [])
        self.client.tenant = "Another operator"
        self.assertEqual(select(self.source, self.old, [self.reg]), [])

    def test_recheck_snapshot_before_commit(self):
        rows = self.client.fetch_otp_source("t", "2026-11-10", "2026-11-10", 100, 1,
                                            history_lookup=otp_assignment_history)
        self.assertEqual(len(rows), 1)
        upsert_otp_cache_rows([dict(self.old, flightStatusDescription="Post Flight Complete")])
        with self.assertRaises(ValueError):
            upsert_otp_cache_rows(rows)
        self.assertEqual(self.stored()["flightStatusDescription"], "Post Flight Complete")
