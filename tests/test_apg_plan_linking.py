import unittest
from unittest.mock import patch, MagicMock
from datetime import datetime, timezone

from app.sync.envision_apg_sync import (
    _find_apg_plan_id_by_local_clock,
    _sync_plan_id_for_key,
    _cached_plan_owner_is_unambiguous,
    _saved_closed_plan_matches_row,
    attach_apg_presence_to_rows,
    build_sync_presence_index,
    build_existing_plan_index,
    update_envision_eta_after_apg_filing,
    apg_get_plan_list,
    apply_creation_reserve_fuel,
    _cancelled_plan_can_be_replaced,
    _saved_delayed_plan_matches,
)


class ApgPlanLinkingTests(unittest.TestCase):
    def test_saved_plan_can_follow_large_delay_only_when_identity_unambiguous(self):
        old = '2026-12-15T21:30:00Z'
        key = ('CVA709', 'NZWU', 'NZAA', '2026-12-16T03:00Z')
        plan = {'id': '4992495', 'stage': 'draft', 'status': 'draft', 'flight_no': 'CVA709', 'adep': 'NZWU', 'ades': 'NZAA', 'eobt': old}
        core = {'flight_no': 'CVA709', 'adep': 'NZWU', 'ades': 'NZAA', 'eobt': old}
        cache = {'81147': {'apg_id': 4992495, 'core': core}}
        self.assertTrue(_saved_delayed_plan_matches(plan, 4992495, '81147', key, cache, {}))
        self.assertFalse(_saved_delayed_plan_matches({**plan, 'stage': 'cancelled'}, 4992495, '81147', key, cache, {}))
        self.assertFalse(_saved_delayed_plan_matches({**plan, 'ades': 'NZWN'}, 4992495, '81147', key, cache, {}))
        self.assertFalse(_saved_delayed_plan_matches(plan, 4992495, '81147', key, {**cache, 'other': {'apg_id': 4992495}}, {}))
        self.assertFalse(_saved_delayed_plan_matches(plan, 4992495, '81147', key, cache, {key: 5000000}))
        other_day = (*key[:3], '2026-12-17T03:00Z')
        self.assertFalse(_saved_delayed_plan_matches(plan, 4992495, '81147', other_day, cache, {}))
        self.assertFalse(_saved_delayed_plan_matches(plan, 4992495, '81147', key, {'81147': {'apg_id': 4992495, 'core': {**core, 'eobt': '2026-12-15T18:00:00Z'}}}, {}))

    def test_renumbered_draft_keeps_verified_saved_link(self):
        key = ("CVA391", "NZCI", "NZAA", "2026-12-18T21:30Z")
        plan = {"id": 4995515, "flight_no": "CVA392", "adep": "NZCI", "ades": "NZAA", "eobt": "2026-12-18T21:30:00Z", "status": "draft", "stage": "draft"}
        cache = {"83331": {"apg_id": 4995515, "core": {"flight_no": "CVA392", "adep": "NZCI", "ades": "NZAA", "eobt": "2026-12-18T21:30:00Z"}}}
        self.assertTrue(_saved_delayed_plan_matches(plan, 4995515, "83331", key, cache, {}))
        self.assertFalse(_saved_delayed_plan_matches({**plan, "status": "active", "stage": "filed"}, 4995515, "83331", key, cache, {}))
        self.assertFalse(_saved_delayed_plan_matches({**plan, "flight_no": "CVA999"}, 4995515, "83331", key, cache, {}))
        self.assertFalse(_saved_delayed_plan_matches(plan, 4995515, "83331", key, {**cache, "other": {"apg_id": 4995515}}, {}))
        self.assertFalse(_saved_delayed_plan_matches(plan, 4995515, "83331", key, cache, {key: 6000000}))
        self.assertFalse(_saved_delayed_plan_matches(plan, 4995515, "83331", ("CVA391", "NZCI", "NZWN", key[3]), cache, {}))

    def test_recreate_only_after_confirmed_cancelled_plan_with_no_duplicate(self):
        key = ('CVA704', 'NZAA', 'NZWU', '2026-12-15T19:30Z')
        plan = {'id': '4992406', 'stage': 'cancelled', 'flight_no': 'CVA704', 'adep': 'NZAA', 'ades': 'NZWU', 'eobt': '2026-12-15T19:30:00Z'}
        cache = {'81035': {'apg_id': 4992406}}
        self.assertTrue(_cancelled_plan_can_be_replaced(plan, 4992406, '81035', key, cache, {}))
        self.assertFalse(_cancelled_plan_can_be_replaced({**plan, 'stage': 'filed_nonecnl'}, 4992406, '81035', key, cache, {}))
        self.assertFalse(_cancelled_plan_can_be_replaced({**plan, 'ades': 'NZWN'}, 4992406, '81035', key, cache, {}))
        self.assertFalse(_cancelled_plan_can_be_replaced(plan, 4992406, '81035', key, {**cache, 'other': {'apg_id': 4992406}}, {}))
        self.assertFalse(_cancelled_plan_can_be_replaced(plan, 4992406, '81035', key, cache, {key: 5000000}))
        other_time = ('CVA704', 'NZAA', 'NZWU', '2026-12-15T23:30Z')
        self.assertFalse(_cancelled_plan_can_be_replaced(plan, 4992406, '81035', key, cache, {other_time: 5000001}))

    def test_saab_creation_fuel_only_changes_requested_fields(self):
        aircraft = {"definition": {"aircraftType": {"icao": "SF34"}}, "massAndBalance": {"units": {"mass": "kg"}}}
        payload = {"reserveFuel": {"taxiFuel": 60}}
        apply_creation_reserve_fuel(payload, aircraft)
        self.assertEqual(payload["reserveFuel"], {"taxiFuel": 60, "approachFuel": 45, "missedApproachFuel": 45})
        existing = {"id": 123}
        apply_creation_reserve_fuel(existing, aircraft)
        self.assertEqual(existing, {"id": 123})
        other = {}
        apply_creation_reserve_fuel(other, {"definition": {"aircraftType": {"icao": "AT72"}}})
        self.assertEqual(other, {})

    def test_creation_rejects_unverified_aircraft_type_or_saab_units(self):
        with self.assertRaises(ValueError):
            apply_creation_reserve_fuel({}, {})
        with self.assertRaises(ValueError):
            apply_creation_reserve_fuel({}, {"definition": {"aircraftType": {"icao": "SF34"}}, "massAndBalance": {"units": {"mass": "lb"}}})

    def test_presence_fallback_only_when_status_lookup_fails(self):
        start = datetime(2026, 12, 1, tzinfo=timezone.utc)
        end = datetime(2026, 12, 4, tzinfo=timezone.utc)
        key = ("CVA123", "NZAA", "NZCI", "2026-12-02T01:00Z")
        plan = {"id": 55, "flight_no": "CVA123", "adep": "NZAA", "ades": "NZCI", "eobt": "2026-12-02T01:00:00Z"}
        with patch("app.sync.envision_apg_sync.build_existing_plan_index", return_value={key: 55}), patch("app.sync.envision_apg_sync.apg_get_plan_list") as wider:
            self.assertEqual(build_sync_presence_index("token", start, end), {key: 55})
            wider.assert_not_called()
        with patch("app.sync.envision_apg_sync.build_existing_plan_index", side_effect=RuntimeError("status failed")), patch("app.sync.envision_apg_sync.apg_get_plan_list", return_value=[plan]):
            self.assertEqual(build_sync_presence_index("token", start, end), {key: 55})
        with patch("app.sync.envision_apg_sync.build_existing_plan_index", side_effect=RuntimeError("status failed")), patch("app.sync.envision_apg_sync.apg_get_plan_list", side_effect=RuntimeError("all failed")):
            with self.assertRaisesRegex(RuntimeError, "refusing"):
                build_sync_presence_index("token", start, end)

    def test_presence_uses_only_supported_statuses(self):
        start = datetime(2026, 12, 1, tzinfo=timezone.utc)
        end = datetime(2026, 12, 4, tzinfo=timezone.utc)
        with patch.dict("os.environ", {"APG_EXIST_STATUSES": "draft,planned,active,filed"}), \
             patch("app.sync.envision_apg_sync._cached_apg_presence_plans", return_value=[]) as cached:
            self.assertEqual(build_existing_plan_index("token", start, end), {})
            self.assertEqual(cached.call_args.args[1], ["draft", "active"])
        with patch.dict("os.environ", {"APG_EXIST_STATUSES": "planned,filed"}):
            with self.assertRaises(ValueError):
                build_existing_plan_index("token", start, end)

    def test_apg_plan_list_rejects_api_failure_response(self):
        response = MagicMock()
        response.json.return_value = {"status": {"success": False, "message": "unauthorized"}}
        with patch("app.sync.envision_apg_sync.requests.post", return_value=response):
            with self.assertRaisesRegex(RuntimeError, "unauthorized"):
                apg_get_plan_list("token", status="draft")

    def test_eta_reuses_supplied_plan(self):
        with patch("app.sync.envision_apg_sync.apg_plan_get_details") as getter:
            result = update_envision_eta_after_apg_filing("env", "apg", {"id": 1}, 2, plan={"stage": "draft"})
        self.assertFalse(result)
        getter.assert_not_called()

    def test_closed_plan_is_verified_against_flight_route_and_time(self):
        row = {"flight": "3C532", "dep": "CHT", "ades": "WLG", "std_utc": "2026-11-26T19:45:00+00:00"}
        plan = {"id": "4973208", "flight_no": "CVA532", "adep": "NZCI", "ades": "NZWN", "eobt": "2026-11-26T19:45:00+00:00", "status": "favourite", "stage": "closed"}
        self.assertTrue(_saved_closed_plan_matches_row(row, 4973208, plan))
        self.assertFalse(_saved_closed_plan_matches_row(row, 4973209, plan))
        self.assertFalse(_saved_closed_plan_matches_row({**row, "ades": "AKL"}, 4973208, plan))
        self.assertFalse(_saved_closed_plan_matches_row({**row, "std_utc": "2026-11-27T19:45:00+00:00"}, 4973208, plan))
        self.assertFalse(_saved_closed_plan_matches_row(row, 4973208, {**plan, "stage": "draft"}))

    def test_board_uses_saved_closed_plan_before_other_active_plan(self):
        row = {"envision_flight_id": 80182, "flight": "3C532", "dep": "CHT", "ades": "WLG", "std_utc": "2026-11-26T19:45:00+00:00"}
        plan = {"id": "4973208", "flight_no": "CVA532", "adep": "NZCI", "ades": "NZWN", "eobt": "2026-11-26T19:45:00+00:00", "status": "favourite", "stage": "closed"}
        state = MagicMock(envision_flight_id="80182", apg_id=4973208)
        sync_model = MagicMock()
        sync_model.query.filter.return_value.all.return_value = [state]
        manual_model = MagicMock()
        manual_model.query.all.return_value = []
        active = {("CVA532", "NZCI", "NZWN", "2026-11-26T20:45Z"): 5000000}
        with patch("app.models.SyncFlightState", sync_model), patch("app.models.ManualApgFlightLink", manual_model), \
             patch("app.sync.envision_apg_sync.apg_login", return_value={"authorization": "token"}), \
             patch("app.sync.envision_apg_sync.build_existing_plan_index", return_value=active), \
             patch("app.sync.envision_apg_sync.apg_plan_get_details", return_value=plan):
            attach_apg_presence_to_rows([row], datetime(2026, 11, 26, tzinfo=timezone.utc), datetime(2026, 11, 28, tzinfo=timezone.utc))
        self.assertEqual(row["apg_plan_id"], 4973208)
        self.assertEqual(row["apg_plan_status"], "favourite")

    def test_board_verifies_saved_new_draft_missing_from_plan_list(self):
        row = {"envision_flight_id": 81035, "flight": "3C704", "dep": "AKL", "ades": "WAG", "std_utc": "2026-12-15T19:30:00+00:00"}
        plan = {"id": "4994633", "flight_no": "CVA704", "adep": "NZAA", "ades": "NZWU", "eobt": "2026-12-15T19:30:00+00:00", "status": "draft", "stage": "draft"}
        sync_model = MagicMock()
        sync_model.query.filter.return_value.all.return_value = [MagicMock(envision_flight_id="81035", apg_id=4994633)]
        manual_model = MagicMock()
        manual_model.query.all.return_value = []
        with patch("app.models.SyncFlightState", sync_model), patch("app.models.ManualApgFlightLink", manual_model), \
             patch("app.sync.envision_apg_sync.apg_login", return_value={"authorization": "token"}), \
             patch("app.sync.envision_apg_sync.build_existing_plan_index", return_value={}), \
             patch("app.sync.envision_apg_sync.apg_plan_get_details", return_value=plan):
            attach_apg_presence_to_rows([row], datetime(2026, 12, 15, tzinfo=timezone.utc), datetime(2026, 12, 17, tzinfo=timezone.utc))
        self.assertEqual(row["apg_plan_id"], 4994633)
        self.assertEqual(row["apg_plan_status"], "draft")

    def test_board_does_not_restore_duplicate_saved_plan(self):
        row = {"envision_flight_id": 80182, "flight": "3C532", "dep": "CHT", "ades": "WLG", "std_utc": "2026-11-26T19:45:00+00:00"}
        sync_model = MagicMock()
        sync_model.query.filter.return_value.all.return_value = [
            MagicMock(envision_flight_id="80182", apg_id=4973208),
            MagicMock(envision_flight_id="80183", apg_id=4973208),
        ]
        manual_model = MagicMock()
        manual_model.query.all.return_value = []
        with patch("app.models.SyncFlightState", sync_model), patch("app.models.ManualApgFlightLink", manual_model), \
             patch("app.sync.envision_apg_sync.apg_login", return_value={"authorization": "token"}), \
             patch("app.sync.envision_apg_sync.build_existing_plan_index", return_value={}), \
             patch("app.sync.envision_apg_sync.apg_plan_get_details") as get_plan:
            attach_apg_presence_to_rows([row], datetime(2026, 11, 26, tzinfo=timezone.utc), datetime(2026, 11, 28, tzinfo=timezone.utc))
        get_plan.assert_not_called()
        self.assertFalse(row["apg_has_plan"])

    def test_matches_plan_on_same_nz_operating_date(self):
        row = {"std_utc": "2026-08-26T19:00:00+00:00"}
        candidates = [
            (datetime(2026, 8, 26, 19, 0, tzinfo=timezone.utc), 1001),
            (datetime(2026, 8, 27, 19, 0, tzinfo=timezone.utc), 1002),
        ]

        self.assertEqual(_find_apg_plan_id_by_local_clock(row, candidates), 1001)

    def test_rejects_identical_flight_time_on_adjacent_nz_date(self):
        row = {"std_utc": "2026-08-26T19:00:00+00:00"}
        next_day_plan = [
            (datetime(2026, 8, 27, 19, 0, tzinfo=timezone.utc), 1002),
        ]

        self.assertIsNone(_find_apg_plan_id_by_local_clock(row, next_day_plan))

    def test_importer_creates_when_only_adjacent_date_plan_exists(self):
        target = ("L816", "NFTF", "NFTV", "2026-08-26T23:20Z")
        adjacent_date = {
            ("L816", "NFTF", "NFTV", "2026-08-27T23:20Z"): 2002,
        }

        self.assertIsNone(_sync_plan_id_for_key(target, adjacent_date, cached_plan_id=2002))

    def test_importer_updates_same_date_plan_after_time_change(self):
        target = ("L816", "NFTF", "NFTV", "2026-08-26T23:20Z")
        same_operating_date = {
            ("L816", "NFTF", "NFTV", "2026-08-26T22:50Z"): 2001,
        }

        self.assertEqual(_sync_plan_id_for_key(target, same_operating_date), 2001)

    def test_importer_rejects_stale_cached_id_not_visible_in_apg(self):
        target = ("3C718", "NZWU", "NZAA", "2026-08-27T03:00Z")

        self.assertIsNone(_sync_plan_id_for_key(target, {}, cached_plan_id=9999))

    def test_cached_id_cannot_override_departure_tolerance(self):
        morning = ("CVA332", "NZCI", "NZWN", "2026-11-24T21:45Z")
        afternoon = ("CVA332", "NZCI", "NZWN", "2026-11-25T04:15Z")
        self.assertIsNone(_sync_plan_id_for_key(morning, {afternoon: 4971425}, 4971425))
        self.assertEqual(_sync_plan_id_for_key(afternoon, {afternoon: 4971425}, 4971425), 4971425)

    def test_duplicate_cache_id_is_owned_by_closest_sector_only(self):
        afternoon = ("CVA332", "NZCI", "NZWN", "2026-11-25T04:15Z")
        cache = {
            "83014": {"apg_id": 4971425, "core": {"flight_no": "CVA332", "adep": "NZCI", "ades": "NZWN", "eobt": "2026-11-24T21:45:00+00:00"}},
            "83016": {"apg_id": 4971425, "core": {"flight_no": "CVA332", "adep": "NZCI", "ades": "NZWN", "eobt": "2026-11-25T04:15:00+00:00"}},
        }
        self.assertFalse(_cached_plan_owner_is_unambiguous(cache, "83014", 4971425, {afternoon: 4971425}))
        self.assertTrue(_cached_plan_owner_is_unambiguous(cache, "83016", 4971425, {afternoon: 4971425}))

    def test_equal_claims_require_review(self):
        key = ("CVA332", "NZCI", "NZWN", "2026-11-25T04:15Z")
        core = {"flight_no": "CVA332", "adep": "NZCI", "ades": "NZWN", "eobt": "2026-11-25T04:15:00+00:00"}
        cache = {"1": {"apg_id": 42, "core": core}, "2": {"apg_id": 42, "core": core}}
        self.assertFalse(_cached_plan_owner_is_unambiguous(cache, "1", 42, {key: 42}))
        self.assertFalse(_cached_plan_owner_is_unambiguous(cache, "2", 42, {key: 42}))


if __name__ == "__main__":
    unittest.main()
