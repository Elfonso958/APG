import unittest
from unittest.mock import patch
from app.equipment import equipment_loads, validate_config
from app.sync.envision_apg_sync import update_apg_plan_from_dcs_row

class EquipmentTests(unittest.TestCase):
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
        self.assertEqual(equipment_loads(self.config, self.flight)["Life Rafts"], 0)

    def test_invalid_time_and_settings(self):
        self.flight["arrivalEstimate"] = None
        with self.assertRaises(ValueError): equipment_loads(self.config, self.flight)
        with self.assertRaises(ValueError): validate_config({"rafts": {"ZK-CIW": {"quantity": 1, "weight_kg": float("nan")}}})

    @patch("app.sync.envision_apg_sync.apg_plan_get")
    def test_apg_loads_and_missing_station(self, get_plan):
        get_plan.return_value = {"massAndBalance": {"loading": [{"label": "Life Rafts", "customLoad": {"mass": 1}}, {"label": "EMK", "customLoad": {"mass": 1}}]}}
        result = update_apg_plan_from_dcs_row("token", 1, {"reg": "ZK-MCO", "Passengers": []}, equipment_loads={"Life Rafts": 40, "EMK": 0}, preview_only=True)
        rows = result["payload"]["massAndBalance"]["loading"]
        self.assertEqual([x["customLoad"]["mass"] for x in rows], [40, 0])
        with self.assertRaises(ValueError):
            update_apg_plan_from_dcs_row("token", 1, {"reg": "ZK-MCO", "Passengers": []}, equipment_loads={"Other": 10}, preview_only=True)

if __name__ == "__main__": unittest.main()
