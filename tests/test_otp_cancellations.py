import json
import unittest
from datetime import date
from unittest.mock import Mock, patch

import requests
from flask import Flask

from app import db
from app.envision_otp_client import (
    EnvisionFlightsFetchError, EnvisionOtpClient, flatten_otp_flight,
)
from app.models import EnvisionOtpFlightCache, PowerBiApiKey
from app.routes import api_bp
from app.otp_confirmations import MANUAL, confirmation
from app.otp_cache import get_cached_otp_rows, upsert_otp_cache_rows
from app.otp_cache_job import rolling_otp_cache_dates
from scripts.backfill_otp_cache import main, reconcile


def flight(key, number, route, departure, arrival, reg, status="Planning"):
    origin, destination = route.split("-")
    return dict(id=key, flightNumberDescription=number,
                departurePlaceDescription=origin, arrivalPlaceDescription=destination,
                departureScheduled="2026-12-" + departure, arrivalScheduled="2026-12-" + arrival,
                flightStatusDescription=status, flightRegistrationDescription=reg)


# Negative IDs are synthetic, not assertions about the missing Envision IDs.
CASES = [
    flight(-1, "3C1", "CHT-PIT", "22T02:30Z", "22T14:50Z", "  (KMH (C206))"),
    flight(83133, "3C1", "CHT-PIT", "22T02:30Z", "22T02:50Z", "KMH"),
    flight(-2, "3C3", "PIT-CHT", "22T11:45+13:45", "22T12:05+13:45", "(KMH (C206))"),
    flight(83411, "3C3", "CHT-PIT", "22T02:30Z", "22T02:50Z", "KMH"),
    flight(-3, "3C340", "AKL-AKL", "13T02:40Z", "13T03:40Z", "  CANX (CIR (SF34B))", "Cancelled"),
    flight(83366, "3C340", "AKL-AKL", "14T02:40Z", "14T03:40Z", "CIR", "Completed"),
]


def response(payload):
    result = Mock()
    result.json.return_value = payload
    return result


class CancellationTests(unittest.TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.config["SQLALCHEMY_DATABASE_URI"] = "sqlite:///:memory:"
        db.init_app(app)
        app.register_blueprint(api_bp, url_prefix="/api")
        self.http = app.test_client()
        ctx = app.app_context()
        ctx.push()
        self.addCleanup(ctx.pop)
        db.create_all()
        self.client = EnvisionOtpClient("https://example.invalid/v1", "u", "p", session=Mock())
        self.start, self.end = date(2026, 12, 12), date(2026, 12, 23)

    def test_flights_to_cache(self):
        with patch.object(self.client, "authenticate"), patch.object(
            self.client, "fetch_flights", return_value=CASES
        ), patch.object(self.client, "fetch_registrations", return_value=[
            dict(id=1, registration="KMH", status="ACTIVE", operator="Air Chathams"),
            dict(id=2, registration="ZK-CIR", status="INACTIVE", operator="Air Chathams Ltd"),
        ]), patch.object(self.client, "fetch_crew_positions", return_value=[]), patch.object(
            self.client, "fetch_flight_crew", return_value=[]
        ):
            rows = self.client.fetch_cached_otp_flights("2026-12-12", "2026-12-23", include_details=False)
        self.assertEqual(upsert_otp_cache_rows(rows)["created"], 6)
        self.assertEqual(upsert_otp_cache_rows(rows)["updated"], 6)
        output = {r["id"]: r for r in get_cached_otp_rows(self.start, self.end)}
        for case in CASES:
            key = case["id"]
            row = output[key]
            self.assertIs(row["Cancelled"], key < 0)
            self.assertEqual(row["reportingStatus"], "Cancelled" if key < 0 else case["flightStatusDescription"])
            for field in ("flightStatusDescription", "departureScheduled", "arrivalScheduled"):
                self.assertEqual(row[field], case[field])
            self.assertEqual(row["registrationDisplay"], case["flightRegistrationDescription"])
            self.assertEqual(row["originalRegistration"], case["flightRegistrationDescription"])
            self.assertEqual(row["flightRegistrationDescription"], "CIR" if abs(key) in (3, 83366) else "KMH")
        self.assertEqual(output[-1]["aircraftOperator"], "Air Chathams")
        self.assertEqual(output[-2]["Route"], "PIT-CHT")
        self.assertEqual(output[83411]["Route"], "CHT-PIT")
        day = date(2026, 12, 21)
        self.assertEqual([r["id"] for r in get_cached_otp_rows(day, day)], [-2])

    def december_source(self):
        # Flight-list facts, not the UI displays used by CASES above.
        source = [
            flight(83132, "3C1", "CHT-PIT", "22T02:30:00", "22T14:50:00", None),
            flight(83133, "3C1", "CHT-PIT", "22T02:30:00", "22T02:50:00", "ZK-KMH"),
            flight(83409, "3C3", "PIT-CHT", "21T22:00:00", "21T22:20:00", None),
            flight(83411, "3C3", "CHT-PIT", "21T22:00:00", "21T22:20:00", "ZK-KMH"),
            flight(83355, "3C340", "AKL-AKL", "13T02:40:00", "13T03:40:00", None, "Cancelled"),
            flight(83366, "3C340", "AKL-AKL", "14T04:30:00", "14T05:45:00", "ZK-CIR", "Post Flight Complete"),
        ]
        for row, reg_id in zip(source, [None, 1013, None, 1013, None, 1022]):
            row.update(flightRegistrationId=reg_id, abortCancelCodeId=0, abortCancelCodeDescription=None)
            row["flightStatusId"] = {"Planning": 12, "Cancelled": 8, "Post Flight Complete": 7}[row["flightStatusDescription"]]
        return source

    def test_december_cached_and_live_endpoints(self):
        source = self.december_source()
        directory = [dict(id=1013, registration="ZK-KMH", status="ACTIVE", operator="Air Chathams"),
                     dict(id=1022, registration="ZK-CIR", status="ACTIVE", operator="Air Chathams")]
        db.session.add(PowerBiApiKey(name="Fixture", key_prefix="fixture",
                                     key_hash=PowerBiApiKey.hash_secret("fixture")))
        db.session.commit()
        query = "?dateFrom=2026-12-12&dateTo=2026-12-23"
        path = "/api/envision/otp-flights"
        with patch("app.routes.build_envision_otp_client", return_value=self.client), patch(
            "app.views._current_apg_user"
        ) as user, patch.object(self.client, "authenticate"), patch.object(
            self.client, "fetch_flights", return_value=source
        ), patch.object(self.client, "fetch_registrations", return_value=directory), patch.object(
            self.client, "fetch_crew_positions", return_value=[]
        ), patch.object(self.client, "fetch_flight_crew", return_value=[]):
            user.return_value.is_admin = True
            live = self.http.get(path + "-live" + query).get_json()
            self.assertEqual([r["id"] for r in live], [83133, 83411, 83366])
            for count in (6, 0):
                refresh = self.http.post(path + "-cache/refresh" + query)
                self.assertEqual(refresh.get_json()["created"], count)
        result = self.http.get(path + "-cached" + query, headers={"X-API-Key": "fixture"})
        self.assertEqual(result.status_code, 200)
        self.assertEqual(len(result.get_json()), 6)
        rows = {r["id"]: r for r in result.get_json()}
        for raw in source:
            row = rows[raw["id"]]
            for k, v in raw.items():
                self.assertEqual(row[k], v, k)
            cancelled = raw["id"] in (83132, 83409, 83355)
            self.assertIs(row["Cancelled"], cancelled)
            self.assertEqual(row["reportingStatus"], "Cancelled" if cancelled else raw["flightStatusDescription"])
            if cancelled:
                self.assertEqual(row["cancellationSource"], MANUAL)
                self.assertIsNone(row["cancellationReason"])
                cir = raw["id"] == 83355
                self.assertEqual(row["originalRegistration"], "CIR" if cir else "KMH")
                self.assertEqual(row["registrationDisplay"], "CANX (CIR (SF34B))" if cir else "(KMH (C206))")
        self.assertEqual(self.client.unresolved_ids, [])
        with patch.dict("os.environ", {"ENVISION_TENANT": "Other tenant"}):
            self.assertEqual({r["id"] for r in get_cached_otp_rows(self.start, self.end)},
                             {83133, 83411, 83366})

    def test_manual_reconciliation_and_later_operation(self):
        source = self.december_source()[::2]
        rows = self.client.enrich_otp_registrations(source, [])
        self.assertEqual(len(rows), 3)
        self.assertEqual(reconcile(rows, self.start, self.end), 3)
        self.assertEqual(EnvisionOtpFlightCache.query.count(), 0)
        reconcile(rows, self.start, self.end, apply=True,
                  enrich_new=lambda new: [flatten_otp_flight(r, {}) for r in new])
        self.assertEqual(reconcile(rows, self.start, self.end), 0)
        self.assertEqual(len(get_cached_otp_rows(self.start, self.end)), 3)
        rejected = self.client.enrich_otp_registrations([dict(source[0], departureActual="2026-12-22T02:32:00")], [])
        self.assertEqual(rejected, [])
        ids = self.client.unresolved_ids
        self.assertEqual(reconcile([], self.start, self.end, withheld_ids=ids), 1)
        self.assertEqual(len(get_cached_otp_rows(self.start, self.end)), 3)
        reconcile([], self.start, self.end, apply=True, withheld_ids=ids)
        self.assertEqual(len(get_cached_otp_rows(self.start, self.end)), 2)
        self.assertEqual(EnvisionOtpFlightCache.query.count(), 3)
        self.assertEqual(reconcile(rows, self.start, self.end, apply=True), 1)
        self.assertEqual(len(get_cached_otp_rows(self.start, self.end)), 3)
        upsert_otp_cache_rows([], withheld_ids=ids)
        self.assertEqual(len(get_cached_otp_rows(self.start, self.end)), 2)

    def test_confirmation_identity_and_operation_guards(self):
        raw = self.december_source()[0]
        self.assertTrue(confirmation(dict(raw, departureScheduled="2026-12-22T16:15:00+13:45")))
        self.assertIsNone(confirmation(raw, "Other tenant"))
        self.assertEqual(self.client.enrich_otp_registrations([raw], [
            dict(registration="ZK-KMH", operator="Other")]), [])
        for field, value in {
            "id": 99999, "flightNumberDescription": "3C2", "departurePlaceDescription": "PIT",
            "arrivalPlaceDescription": "CHT", "departureScheduled": "2026-12-22T02:31:00",
            "arrivalScheduled": "2026-12-22T02:50:00", "flightStatusId": 7,
            "flightStatusDescription": "Post Flight Complete", "operator": "Other",
            "aircraftOperator": "Other", "flightRegistrationId": 1013,
            "flightRegistrationDescription": "ZK-EXT", "originalRegistration": "EXT",
            "registrationDisplay": "(EXT (C206))", "isCancelled": False, "Cancelled": False,
            **{k: "2026-12-22T03:00:00" for k in
               ("departureActual", "departureTakeOff", "arrivalLanded", "arrivalActual")},
        }.items():
            with self.subTest(field=field):
                changed = dict(raw, **{field: value})
                self.assertIsNone(confirmation(changed))
                self.assertEqual(self.client.enrich_otp_registrations([changed], []), [])

    def test_manual_existing_cache_preserves_payload_and_rejects_conflict(self):
        raw = self.december_source()[0]
        item = EnvisionOtpFlightCache(envision_flight_id=str(raw["id"]), flight_date=self.end,
            row_json=json.dumps(dict(raw, Cancelled=False, Captain="Existing", custom={"keep": True})))
        db.session.add(item)
        db.session.commit()
        rows = self.client.enrich_otp_registrations([raw], [])
        reconcile(rows, self.start, self.end, apply=True)
        row, = get_cached_otp_rows(self.start, self.end)
        self.assertTrue(row["Cancelled"])
        self.assertEqual(row["Captain"], "Existing")
        self.assertEqual(row["custom"], {"keep": True})
        self.assertIsNone(row["flightRegistrationDescription"])
        item.row_json = json.dumps(dict(row, departureTakeOff="2026-12-22T02:35:00"))
        db.session.commit()
        self.assertEqual(get_cached_otp_rows(self.start, self.end), [])
        with self.assertRaises(ValueError):
            reconcile(rows, self.start, self.end)
        with self.assertRaises(ValueError):
            upsert_otp_cache_rows(rows)

    def test_no_inference_or_cross_fleet_fallback(self):
        rows = self.client.enrich_otp_registrations([
            dict(id=1, flightStatusDescription="Planning", flightRegistrationDescription=None),
            dict(id=2, flightRegistrationId=99, flightRegistrationDescription="UNKNOWN"),
            dict(id=3, flightRegistrationId=4),
        ], [dict(id=4, status="INACTIVE", operator="Other")])
        self.assertEqual(rows, [])
        self.assertEqual(self.client.unresolved_ids, [1, 2, 3])
        self.assertFalse(any(r["Cancelled"] for r in rows))
        for value in ("(KMH)", "KMH (C206)", "CANX", "CANXTRA", "(KMH (C206)) extra"):
            self.assertFalse(flatten_otp_flight(dict(flightRegistrationDescription=value), {})["Cancelled"])

    def test_evidence_and_legacy(self):
        row = flatten_otp_flight({**CASES[4], "flightStatusDescription": "Planning"}, {})
        self.assertEqual(row["cancellationSource"], "registrationDisplay:CANX")
        for evidence in (dict(isCancelled=True),
                         dict(flightStatusDescription="Not Flown"), dict(Cancelled=True)):
            self.assertTrue(flatten_otp_flight(evidence, {})["Cancelled"])
        old = dict(CASES[0], aircraftStatus="ACTIVE", Cancelled=False, Captain="Existing")
        item = EnvisionOtpFlightCache(envision_flight_id="-1", row_json=json.dumps(old), flight_date=self.end)
        db.session.add(item)
        db.session.commit()
        self.assertTrue(get_cached_otp_rows(self.start, self.end)[0]["Cancelled"])
        rows = [flatten_otp_flight(r, {}) for r in CASES]
        self.assertEqual(reconcile(rows, self.start, self.end), 6)
        self.assertEqual(json.loads(item.row_json), old)
        self.assertEqual(EnvisionOtpFlightCache.query.count(), 1)
        reconcile(rows, self.start, self.end, apply=True)
        self.assertEqual(json.loads(item.row_json)["Captain"], "Existing")
        self.assertEqual(reconcile(rows, self.start, self.end), 0)
        with self.assertRaises(ValueError):
            reconcile([dict(rows[0], departureScheduled="2026-12-22T01:00Z")], self.start, self.end, apply=True)
        self.assertEqual(EnvisionOtpFlightCache.query.count(), 6)

    def test_legacy_live_and_cache_scope_are_separate(self):
        flights = [
            dict(CASES[1], abortCancelCodeDescription="Aborted"),
            CASES[0], CASES[4],
            dict(id=4, originalRegistration="CIR", flightStatusDescription="Planning"),
            dict(id=5, flightRegistrationDescription="CANX (EXT (C206))"),
            dict(id=6, flightRegistrationId=9, flightRegistrationDescription="KMH"),
            dict(id=7, flightRegistrationDescription="CANX (UNK (C206))"),
            dict(id=8, flightRegistrationDescription="CANX (KMH (C206))", operator="Other"),
            dict(id=12, flightRegistrationDescription="EXT", registrationDisplay="(KMH (C206))"),
        ]
        regs = [dict(id=1, registration="KMH", operator="Air Chathams", status="ACTIVE"),
                dict(id=2, registration="ZK-CIR", operator="Air Chathams Limited", status="INACTIVE"),
                dict(id=9, registration="EXT", operator="Other", status="INACTIVE"),
                dict(id=10, registration="UNK", status="INACTIVE")]
        with patch.object(self.client, "authenticate"), patch.object(
            self.client, "fetch_flights", return_value=flights
        ), patch.object(self.client, "fetch_registrations", return_value=regs), patch.object(
            self.client, "fetch_crew_positions", return_value=[]
        ), patch.object(self.client, "fetch_flight_crew", return_value=[]):
            live = self.client.fetch_otp_flights("2026-12-12", "2026-12-23", include_details=False)
            cached = self.client.fetch_cached_otp_flights("2026-12-12", "2026-12-23", include_details=False)
        self.assertEqual([r["id"] for r in live], [83133, 6])
        self.assertNotIn("reportingStatus", live[0])
        self.assertTrue(live[0]["Cancelled"])
        self.assertEqual([r["id"] for r in cached], [83133, -1, -3, 4])
        self.assertFalse(cached[0]["Cancelled"])
        self.assertIsNone(cached[0]["cancellationReason"])
        self.assertEqual(cached[0]["abortCancelCodeDescription"], "Aborted")
        self.assertFalse(cached[3]["Cancelled"])
        self.assertEqual(self.client.unresolved_ids, [5, 6, 7, 8, 12])
        self.assertEqual(self.client.enrich_otp_registrations([CASES[0]], regs + [
            dict(id=11, registration="ZK-KMH", operator="Other")]), [])

    def test_cache_partial_and_explicit_clears(self):
        old = dict(CASES[1], aircraftStatus="ACTIVE", departureActual="2026-12-22T02:34Z", custom={"keep": 1},
                   aircraftModel="C206", Captain="Existing", **{"Departure OTP": True,
                   "Freight Actual": 5, "Freight Expected": 12, "Baggage Actual Weight": 18,
                   "Fuel Uplift Actual": 15, "Delay Codes": "WX", "Delay Details": "WX details",
                   "Additional Oil/Fuel Details": "oil", "Passenger Adult": 4,
                   "Passenger Child": 2, "Passenger Infant": 1, "Passenger Actual Total": 7})
        upsert_otp_cache_rows([old])
        partial = flatten_otp_flight({"id": 83133}, {"crew": None, "freight": None})
        upsert_otp_cache_rows([partial])
        stored, = get_cached_otp_rows(self.start, self.end)
        for key, value in old.items():
            self.assertEqual(stored[key], value, key)
        patch_row = flatten_otp_flight({"id": 83133, "departureActual": None}, {
            "passengers": {"adult": 0}, "freight": {"actual": None},
            "baggage": {"success": False, "actualWeight": 0},
            "oil_fuel": {"fuelUpliftActual": 0}, "delays": [{"minutes": 0}],
            "additional_oil_fuel": [], "crew": [],
        })
        upsert_otp_cache_rows([patch_row])
        stored, = get_cached_otp_rows(self.start, self.end)
        for key, value in {"Passenger Actual Total": 3, "Passenger Adult": 0,
                           "Freight Actual": None, "Freight Expected": 12, "Baggage Actual Weight": 18,
                           "Fuel Uplift Actual": 0, "Delay Codes": "WX", "Delay Details": "WX details",
                           "Delay Minutes Total": 0, "Additional Oil/Fuel Details": None,
                           "Captain": None, "Departure OTP": False, "custom": {"keep": 1}}.items():
            self.assertEqual(stored[key], value, key)

    def test_backfill_reporting_only_and_abort_history(self):
        old = dict(CASES[1], aircraftStatus="ACTIVE", Captain="Keep", custom=42, flightStatusId=7,
                   abortCancelCodeDescription="Abort", Cancelled=True)
        upsert_otp_cache_rows([old])
        stored, = get_cached_otp_rows(self.start, self.end)
        self.assertEqual(stored["cancellationSource"], "legacy:Cancelled")
        fresh = flatten_otp_flight(dict(CASES[1], Captain=None, custom=0), {"crew": []})
        reconcile([fresh], self.start, self.end, apply=True)
        stored, = get_cached_otp_rows(self.start, self.end)
        self.assertFalse(stored["Cancelled"])
        self.assertEqual(stored["flightStatusId"], 7)
        self.assertEqual(stored["abortCancelCodeDescription"], "Abort")
        self.assertEqual(stored["Captain"], "Keep")
        self.assertEqual(stored["custom"], 42)
        self.assertEqual(reconcile([fresh], self.start, self.end), 0)

    def test_unknown_and_foreign_legacy_rows_not_published(self):
        upsert_otp_cache_rows([CASES[0], dict(CASES[1], aircraftOperator="Other", aircraftStatus="ACTIVE"),
                               dict(CASES[4], aircraftStatus="INACTIVE")])
        self.assertEqual(get_cached_otp_rows(self.start, self.end), [])
        self.assertEqual(EnvisionOtpFlightCache.query.count(), 3)

    def test_partial_registration_and_failed_crew(self):
        old = dict(CASES[1], aircraftStatus="ACTIVE", aircraftSerialNo="123", Captain="Existing")
        upsert_otp_cache_rows([old])
        source, = self.client.enrich_otp_registrations([CASES[1]], [
            dict(registration="KMH", status="ACTIVE", operator="Air Chathams")])
        with patch.object(self.client, "fetch_flight_crew", side_effect=EnvisionFlightsFetchError()):
            partial = self.client.enrich_flight("t", source, [], include_details=False)
        upsert_otp_cache_rows([partial])
        row, = get_cached_otp_rows(self.start, self.end)
        self.assertEqual(row["aircraftSerialNo"], "123")
        self.assertEqual(row["Captain"], "Existing")
        self.assertNotIn("supplied", row)

    def test_pagination(self):
        get = self.client.session.get
        get.side_effect = [response([CASES[0]]), response({"items": CASES[:2]}), response([])]
        self.assertEqual(self.client.fetch_flights("t", "2026-12-22", "2026-12-22", 100), CASES[:2])
        self.assertEqual([c.kwargs["params"]["offset"] for c in get.call_args_list], [0, 1, 3])
        for bad in (None, {}, [None], [{}], [CASES[0]], requests.Timeout()):
            get.side_effect = [response([CASES[0]]), bad if isinstance(bad, Exception) else response(bad)]
            with self.assertRaises(EnvisionFlightsFetchError):
                self.client.fetch_flights("t", "2026-12-22", "2026-12-22", 100)

    def test_conflict_and_incomplete_pages(self):
        with self.assertRaises(ValueError):
            upsert_otp_cache_rows([CASES[0], dict(CASES[1], id=-1)])
        self.assertEqual(EnvisionOtpFlightCache.query.count(), 0)
        for pages in (
            [{"items": [CASES[0]], "totalCount": 2}, []],
            [{"items": [], "success": False}],
            [[CASES[0], dict(CASES[1], id=-1)], []],
        ):
            self.client.session.get.side_effect = [response(p) for p in pages]
            with self.assertRaises(EnvisionFlightsFetchError):
                self.client.fetch_flights("t", "2026-12-22", "2026-12-22", 100)

    def test_cli_defaults_to_read_only(self):
        from flask import current_app
        with patch("scripts.backfill_otp_cache._cache_app", return_value=current_app._get_current_object()), patch(
            "scripts.backfill_otp_cache.build_envision_otp_client"
        ) as factory, patch("sys.argv", ["backfill", "--date-from", "2022-01-01", "--date-to", "2022-01-08"]):
            client = factory.return_value
            client.unresolved_ids = []
            client.fetch_otp_source.return_value = [flatten_otp_flight(CASES[0], {})]
            self.assertEqual(main(), 0)
            self.assertEqual(client.fetch_otp_source.call_count, 2)
            client.enrich_otp_rows.assert_not_called()
            self.assertEqual(EnvisionOtpFlightCache.query.count(), 0)

    @patch.dict("os.environ", {"OTP_CACHE_LOOKBACK_DAYS": ""})
    def test_rolling(self):
        self.assertEqual(rolling_otp_cache_dates(today=self.end), ("2026-11-23", "2026-12-23"))
        with patch.dict("os.environ", {"OTP_CACHE_LOOKBACK_DAYS": "45"}):
            self.assertEqual(rolling_otp_cache_dates(today=self.end), ("2026-11-08", "2026-12-23"))
        self.assertEqual(rolling_otp_cache_dates(today=self.end, lookback_days=0), ("2026-12-23", "2026-12-23"))
