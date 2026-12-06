import unittest
from unittest.mock import patch, MagicMock
from datetime import datetime, timezone
from app.equipment import equipment_loads, validate_config
from app.sync.envision_apg_sync import update_apg_plan_from_dcs_row, build_creation_field19, creation_field19_for_flight, reconcile_field19, _apg_plan_is_filed, LOCAL_TZ

class EquipmentTests(unittest.TestCase):
    def test_creation_pob_falls_back_to_crew_when_passenger_source_unavailable(self):
        etd = datetime(2026, 12, 6, 22, tzinfo=timezone.utc)
        day = etd.astimezone(LOCAL_TZ).date()
        flight = {"id": 82255, "departurePlaceDescription": "CHC", "arrivalPlaceDescription": "AKL"}
        db = MagicMock()
        db.session.get.return_value = None
        with patch("app.sync.envision_apg_sync.db", db), patch("app.equipment.read_config", return_value={}):
            for row in (None, {"error": "DCS unavailable"}, {"dcs_linked": False, "pax_list": []}):
                cache = {day: {} if row is None else {"82255": row}}
                self.assertEqual(creation_field19_for_flight(flight, etd, 2, [], cache), {"P": "002"})
            with self.assertRaisesRegex(ValueError, "POB"):
                creation_field19_for_flight(flight, etd, 0, [], {day: {}})

    def test_creation_pob_includes_passengers_when_available(self):
        etd = datetime(2026, 12, 6, 22, tzinfo=timezone.utc)
        day = etd.astimezone(LOCAL_TZ).date()
        flight = {"id": 82255, "departurePlaceDescription": "CHC", "arrivalPlaceDescription": "AKL"}
        db = MagicMock()
        db.session.get.return_value = None
        allocation = MagicMock()
        allocation.query.filter_by.return_value.first.return_value = None
        cache = {day: {"82255": {"dcs_linked": True, "pax_list": [{}, {}, {}]}}}
        with patch("app.sync.envision_apg_sync.db", db), patch("app.equipment.read_config", return_value={}), patch("app.models.FlightCargoAllocation", allocation):
            self.assertEqual(creation_field19_for_flight(flight, etd, 2, [], cache), {"P": "005"})

    def test_creation_pob_falls_back_when_passenger_lookup_fails(self):
        etd = datetime(2026, 12, 6, 22, tzinfo=timezone.utc)
        flight = {"id": 82255, "departurePlaceDescription": "CHC", "arrivalPlaceDescription": "AKL"}
        db = MagicMock()
        db.session.get.return_value = None
        with patch("app.sync.envision_apg_sync.db", db), patch("app.equipment.read_config", return_value={}), \
             patch("app.views._enrich_rows_with_dcs", side_effect=RuntimeError("DCS unavailable")):
            self.assertEqual(creation_field19_for_flight(flight, etd, 2, [], {}), {"P": "002"})

    def setUp(self):
        self.config = validate_config({"rafts": {"ZK-MCO": {"quantity": 2, "weight_kg": 20}, "ZK-CIW": {"quantity": 1, "weight_kg": 15}, "ZK-CIZ": {"quantity": 3, "weight_kg": 15}}, "emk_weight_kg": 8, "emk_threshold_minutes": 120})
        self.flight = {"flightRegistrationDescription": "ZK-MCO", "departurePlaceDescription": "NZCI", "arrivalPlaceDescription": "NZWN", "departureEstimate": "2026-12-01T12:00:00Z", "arrivalEstimate": "2026-12-01T14:00:00Z"}

    def test_aircraft_and_duration_rules(self):
        self.assertEqual(equipment_loads(self.config, self.flight), {"Life Rafts": 40, "EMK": 0})
        self.flight.update(flightRegistrationDescription="ZK-CIZ", arrivalEstimate="2026-12-01T14:01:00Z")
        self.assertEqual(equipment_loads(self.config, self.flight), {"Life Rafts": 45, "EMK": 8})
        self.flight.update(departurePlaceDescription="NZAA", arrivalPlaceDescription="CHT", flightRegistrationDescription="ZK-CIW")
        self.assertEqual(equipment_loads(self.config, self.flight)["Life Rafts"], 15)
        self.flight["arrivalPlaceDescription"] = "NZWN"
        self.assertNotIn("Life Rafts", equipment_loads(self.config, self.flight))

    def test_invalid_time_and_settings(self):
        self.flight["arrivalEstimate"] = None
        with self.assertRaises(ValueError): equipment_loads(self.config, self.flight)
        with self.assertRaises(ValueError): validate_config({"rafts": {"ZK-CIW": {"quantity": 1, "weight_kg": float("nan")}}})

    def test_field19_cannot_be_enabled_until_capacities_are_set(self):
        with self.assertRaisesRegex(ValueError, "capacity"):
            validate_config({"rafts": {"ZK-CIW": {"quantity": 1, "weight_kg": 15}}, "field19_enabled": True})
        result = validate_config({"rafts": {"ZK-CIW": {"quantity": 1, "weight_kg": 15, "capacity": 12}}, "field19_enabled": True})
        self.assertTrue(result["field19_enabled"])
        self.assertEqual(result["rafts"]["ZKCIW"]["capacity"], 12)

    def test_non_cht_updates_only_pob_and_preserves_rescue_fields(self):
        desired = build_creation_field19(None, 21, 3, is_cht=False)
        self.assertEqual(desired, {"P": "024"})
        existing = {"field19": {"P": "020", "DINGHIESNUMBER": "1", "DINGHIESCAPACITY": "25", "R": "U", "S": "P", "J": "V"}}
        merged, changes = reconcile_field19(existing, desired)
        self.assertEqual(changes, ["P: 020 -> 024"])
        self.assertEqual(merged["DINGHIESNUMBER"], "1")
        self.assertEqual(merged["R"], "U")
        self.assertEqual(merged["S"], "P")
        self.assertEqual(merged["J"], "V")

    def test_existing_field19_merge_and_changes(self):
        existing = {"field19": {"A": "WHITE", "E": "0306", "C": "PILOT", "P": "010", "R": "U"}}
        desired = build_creation_field19({"quantity": 2, "capacity": 56}, 21, 3)
        merged, changes = reconcile_field19(existing, desired)
        self.assertEqual(merged["A"], "WHITE")
        self.assertEqual(merged["E"], "0306")
        self.assertEqual(merged["C"], "PILOT")
        self.assertIn("P: 010 -> 024", changes)
        self.assertIn("R: U -> VE", changes)
        self.assertEqual(existing["field19"]["P"], "010")
        self.assertEqual(reconcile_field19({"field19": merged}, desired)[1], [])
        self.assertTrue(_apg_plan_is_filed({"stage": "active"}))
        self.assertTrue(_apg_plan_is_filed({"status": "filed"}))
        self.assertFalse(_apg_plan_is_filed({"stage": "draft"}))

    def test_creation_field19_uses_total_capacity_and_booked_pob(self):
        result = build_creation_field19({"quantity": 2, "capacity": 56}, 21, 3)
        self.assertEqual(result, {"DINGHIESNUMBER": "2", "DINGHIESCAPACITY": "56", "DINGHIESCOLOR": "YELLOW", "P": "024", "R": "VE", "S": "M", "J": "LF"})
        with self.assertRaisesRegex(ValueError, "capacity"):
            build_creation_field19({"quantity": 2}, 21, 3)
        with self.assertRaisesRegex(ValueError, "POB"):
            build_creation_field19({"quantity": 0}, 21, 0)

    @patch("app.sync.envision_apg_sync.apg_plan_get")
    def test_apg_loads_and_missing_station(self, get_plan):
        get_plan.return_value = {"massAndBalance": {"loading": [{"label": "Life Rafts", "customLoad": {"mass": 1}}, {"label": "EMK", "customLoad": {"mass": 1}}]}}
        result = update_apg_plan_from_dcs_row("token", 1, {"reg": "ZK-MCO", "Passengers": []}, equipment_loads={"Life Rafts": 40, "EMK": 0}, preview_only=True)
        rows = result["payload"]["massAndBalance"]["loading"]
        self.assertEqual([x["customLoad"]["mass"] for x in rows], [40, 0])
        with self.assertRaises(ValueError):
            update_apg_plan_from_dcs_row("token", 1, {"reg": "ZK-MCO", "Passengers": []}, equipment_loads={"Other": 10}, preview_only=True)

if __name__ == "__main__": unittest.main()
