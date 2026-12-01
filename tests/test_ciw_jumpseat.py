import unittest
from unittest.mock import patch
from app import create_app, db
from app.config import Config
from app.models import AppUser
from app.sync.envision_apg_sync import update_apg_plan_from_dcs_row

class JumpseatTests(unittest.TestCase):
    def setUp(self):
        Config.SQLALCHEMY_DATABASE_URI = 'sqlite:///:memory:'
        self.app = create_app()
        self.app.config.update(TESTING=True)
        self.ctx = self.app.app_context(); self.ctx.push()
        db.drop_all(); db.create_all()
        user = AppUser(display_name='Admin', email='admin@example.test', is_admin=True, is_active=True, auth_provider='local', password_hash='test')
        db.session.add(user); db.session.commit()
        self.client = self.app.test_client()
        with self.client.session_transaction() as session: session['apg_user_id'] = user.id
    def tearDown(self):
        db.session.remove(); db.drop_all(); self.ctx.pop()
    def test_setting_and_occupancy_persist(self):
        result = self.client.put('/api/dcs/freight-settings', json={'seat_bag_tare_kg': 7, 'jumpseat_weight_kg': 92})
        self.assertEqual(result.status_code, 200)
        result = self.client.put('/api/dcs/cargo-allocation/123', json={'expected_revision': 0, 'jumpseat_occupied': True, 'allocations': [], 'atr_rows': []})
        self.assertEqual(result.status_code, 200)
        saved = self.client.get('/api/dcs/cargo-allocation/123').get_json()
        self.assertTrue(saved['jumpseat_occupied']); self.assertEqual(saved['jumpseat_weight_kg'], 92)
    def test_named_jumpseat_is_persisted_and_removed_with_revision_checks(self):
        url = '/api/dcs/cargo-allocation/123/jumpseat'
        saved = self.client.put(url, json={'name': '  Jane  Smith ', 'expected_revision': 0})
        self.assertEqual(saved.status_code, 200)
        self.assertEqual(saved.get_json()['jumpseat_name'], 'Jane Smith')
        self.assertTrue(saved.get_json()['jumpseat_occupied'])
        stale = self.client.put(url, json={'name': '', 'expected_revision': 0})
        self.assertEqual(stale.status_code, 409)
        loaded = self.client.get('/api/dcs/cargo-allocation/123').get_json()
        self.assertEqual(loaded['jumpseat_name'], 'Jane Smith')
        removed = self.client.put(url, json={'name': '', 'expected_revision': 1})
        self.assertEqual(removed.status_code, 200)
        self.assertFalse(removed.get_json()['jumpseat_occupied'])
        self.assertEqual(removed.get_json()['jumpseat_name'], '')

    @patch('app.sync.envision_apg_sync.apg_plan_get')
    def test_apg_payload_and_clearing(self, get_plan):
        get_plan.side_effect = lambda *args: {'massAndBalance': {'loading': [{'label': 'PIC', 'customLoad': {'mass': 86, 'pob_count': 1}}, {'label': 'Jumpseat', 'items': [{'count': 1}], 'customLoad': {'mass': 0, 'pob_count': 0}}]}}
        for weight, count in [(86, 1), (0, 0), (92, 1)]:
            result = update_apg_plan_from_dcs_row('token', 99, {'reg':'ZK-CIW', 'Passengers':[]}, jumpseat_load=weight, preview_only=True)
            pic, jump = result['payload']['massAndBalance']['loading']
            self.assertEqual(pic['customLoad']['mass'], 86)
            self.assertEqual(jump['customLoad']['mass'], weight)
            self.assertEqual(jump['customLoad']['pob_count'], count)
            self.assertEqual(jump['items'], [])
    @patch('app.sync.envision_apg_sync.apg_plan_get')
    def test_draft_payload_includes_aircraft_id(self, get_plan):
        get_plan.return_value = {'stage': 'draft', 'aircraft_id': '558171', 'massAndBalance': {'loading': []}}
        result = update_apg_plan_from_dcs_row('token', 99, {'reg': 'ZK-CIW', 'Passengers': []}, preview_only=True)
        self.assertEqual(result['payload']['aircraft_id'], '558171')

    @patch('app.sync.envision_apg_sync.apg_plan_get')
    def test_draft_missing_aircraft_is_rejected(self, get_plan):
        get_plan.return_value = {'stage': 'draft', 'massAndBalance': {'loading': []}}
        with self.assertRaisesRegex(ValueError, 'no aircraft ID'):
            update_apg_plan_from_dcs_row('token', 99, {'Passengers': []}, preview_only=True)

    @patch('app.sync.envision_apg_sync.apg_plan_get', return_value={'massAndBalance': {'loading': []}})
    def test_missing_station_rejected(self, get_plan):
        with self.assertRaisesRegex(ValueError, 'Jumpseat station'):
            update_apg_plan_from_dcs_row('token', 99, {'reg':'ZK-CIW', 'Passengers':[]}, jumpseat_load=86, preview_only=True)

if __name__ == '__main__': unittest.main()

