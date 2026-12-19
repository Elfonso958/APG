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

    @patch('app.routes.apg_upload_manifest_pdf', return_value={'data': {'doc_id': 'doc'}})
    @patch('app.routes.generate_pdf_modern', return_value=b'pdf')
    @patch('app.routes._build_manifest_html_and_ctx', return_value=('<html></html>', {}))
    @patch('app.routes.update_apg_plan_from_dcs_row', return_value={})
    @patch('app.routes.apg_login', return_value={'authorization': 'token'})
    def test_submit_passes_manifest_status_to_uploaded_document(self, login, update, build, pdf, upload):
        payload = {'apg_plan_id': 1, 'dep': 'WLG', 'date': '2026-12-01', 'designator': '3C', 'flight_number': '1', 'pax_list': []}
        for mode in ('checked_in', 'boarded_flown'):
            response = self.client.post('/api/dcs/push_to_apg', json={**payload, 'status_mode': mode})
            self.assertEqual(response.status_code, 200)
            self.assertTrue(response.get_json()['manifest_uploaded'])
            self.assertEqual(build.call_args.kwargs['status_mode'], mode)
        self.assertEqual(upload.call_count, 2)
        response = self.client.post('/api/dcs/push_to_apg', json={**payload, 'status_mode': 'invalid'})
        self.assertEqual(response.status_code, 400)
        self.assertEqual(update.call_count, 2)
    def test_sync_state_save_uses_one_read_and_leaves_unchanged_rows(self):
        import os, tempfile
        from sqlalchemy import event
        from app.models import SyncFlightState
        from app.sync.envision_apg_sync import _save_cache
        row = SyncFlightState(envision_flight_id="1", core_json='{"x": 1}', fp="same", apg_id=10)
        db.session.add(row); db.session.commit()
        original_updated_at = row.updated_at
        statements = []
        def capture(conn, cursor, statement, parameters, context, executemany):
            if statement.lstrip().upper().startswith("SELECT") and "sync_flight_state" in statement:
                statements.append(statement)
        event.listen(db.engine, "before_cursor_execute", capture)
        try:
            with tempfile.TemporaryDirectory() as folder, patch("app.sync.envision_apg_sync.CACHE_FILE", os.path.join(folder, "cache.json")):
                _save_cache({"1": {"core": {"x": 1}, "fp": "same", "apg_id": 10}, "2": {"core": {"x": 2}, "fp": "new", "apg_id": 11}})
            self.assertEqual(len(statements), 1)
        finally:
            event.remove(db.engine, "before_cursor_execute", capture)
        self.assertEqual(db.session.get(SyncFlightState, row.id).updated_at, original_updated_at)
        self.assertEqual(SyncFlightState.query.filter_by(envision_flight_id="2").one().apg_id, 11)

    def test_setting_and_occupancy_persist(self):
        result = self.client.put('/api/dcs/freight-settings', json={'seat_bag_tare_kg': 7, 'jumpseat_weight_kg': 92})
        self.assertEqual(result.status_code, 200)
        result = self.client.put('/api/dcs/cargo-allocation/123', json={'expected_revision': 0, 'jumpseat_occupied': True, 'allocations': [], 'atr_rows': []})
        self.assertEqual(result.status_code, 200)
        saved = self.client.get('/api/dcs/cargo-allocation/123').get_json()
        self.assertTrue(saved['jumpseat_occupied']); self.assertEqual(saved['jumpseat_weight_kg'], 92)
    @patch('app.routes.envision_get_flight_times')
    @patch('app.routes.envision_authenticate', return_value={'token': 'zenith'})
    @patch('app.routes.update_apg_plan_from_dcs_row', return_value={})
    @patch('app.routes.apg_login', return_value={'authorization': 'apg'})
    def test_equipment_settings_flow_to_apg_from_zenith_flight(self, login, update, auth, flight):
        settings = {'rafts': {'ZK-MCO': {'quantity': 2, 'weight_kg': 20}}, 'emk_weight_kg': 8, 'emk_threshold_minutes': 120}
        saved = self.client.put('/api/dcs/freight-settings', json={'seat_bag_tare_kg': 7, 'jumpseat_weight_kg': 86, 'equipment': settings})
        self.assertEqual(saved.status_code, 200)
        flight.return_value = {'flightRegistrationDescription': 'ZK-MCO', 'departurePlaceDescription': 'CHT', 'arrivalPlaceDescription': 'WLG', 'departureEstimate': '2026-12-01T00:00:00Z', 'arrivalEstimate': '2026-12-01T02:01:00Z'}
        response = self.client.post('/api/dcs/push_to_apg', json={'apg_plan_id': 1, 'dep': 'CHT', 'date': '2026-12-01', 'designator': '3C', 'flight_number': '1', 'envision_flight_id': 123, 'pax_list': [], 'preview_only': True})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(update.call_args.kwargs['equipment_loads'], {'Life Rafts': 40, 'EMK': 8})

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

    @patch('app.routes.fetch_envision_crew_for_apg')
    @patch('app.routes.fetch_dcs_for_flight', return_value={'Flights': []})
    def test_manifest_excludes_blank_crew_from_list_and_count(self, fetch, crew):
        crew.return_value = [
            {'position': 'PIC', 'name': ''}, {'position': 'PIC', 'name': 'WILLIS Kevin'},
            {'position': 'FO', 'name': 'SMITH Taihuka'}, {'position': 'FO', 'name': '   '},
            {'position': 'FA', 'name': None}, {'position': 'FA', 'name': 'ADSETT Ella'},
        ]
        payload = {'dep': 'WAG', 'ades': 'AKL', 'date': '2026-12-19', 'designator': '3C', 'number': '705', 'envision_flight_id': 123}
        response = self.client.post('/api/dcs/manifest_preview', json=payload)
        self.assertEqual(response.status_code, 200)
        html = response.get_json()['html']
        self.assertEqual(html.count('<strong>PIC</strong>'), 1)
        self.assertEqual(html.count('<strong>FO</strong>'), 1)
        self.assertEqual(html.count('<strong>FA</strong>'), 1)
        self.assertRegex(html, r'Operating crew</td>\s*<td[^>]*>3</td>')
        crew.return_value = [{'position': 'PIC', 'name': ' '}, {'position': 'FO', 'name': None}]
        html = self.client.post('/api/dcs/manifest_preview', json=payload).get_json()['html']
        self.assertIn('No crew added', html)
        self.assertRegex(html, r'Operating crew</td>\s*<td[^>]*>0</td>')

    @patch('app.routes.fetch_envision_crew_for_apg', return_value=[])
    @patch('app.routes.fetch_dcs_for_flight', return_value={'Flights': []})
    def test_manual_passenger_appears_on_empty_manifest(self, fetch, crew):
        self.client.put('/api/dcs/cargo-allocation/123/jumpseat', json={'name': 'Jane Smith', 'expected_revision': 0})
        response = self.client.post('/api/dcs/manifest_preview', json={'dep': 'WLG', 'ades': 'CHT', 'date': '2026-12-01', 'designator': '3C', 'number': '1', 'envision_flight_id': 123})
        self.assertEqual(response.status_code, 200)
        html = response.get_json()['html']
        self.assertIn('Jane Smith', html)
        self.assertIn('Manual', html)
        self.assertIn('JS', html)
        self.assertNotIn('Jump seats</td>', html)

    @patch('app.routes.fetch_envision_crew_for_apg', return_value=[])
    @patch('app.routes.fetch_dcs_for_flight')
    def test_selected_passenger_is_marked_without_duplicate(self, fetch, crew):
        pax = {'GivenName': 'Jane', 'Surname': 'Smith', 'BookingReferenceID': 'ABC123', 'Seat': '2A', 'Status': 'BOARDED', 'PassengerType': 'AD'}
        fetch.return_value = {'Flights': [{'Origin': 'WLG', 'Destination': 'CHT', 'Passengers': [pax]}]}
        self.client.put('/api/dcs/cargo-allocation/123/jumpseat', json={'name': 'Jane Smith', 'passenger': {**pax, 'Seat': ''}, 'expected_revision': 0})
        response = self.client.post('/api/dcs/manifest_preview', json={'dep': 'WLG', 'ades': 'CHT', 'date': '2026-12-01', 'designator': '3C', 'number': '1', 'envision_flight_id': 123, 'pax_list': [pax]})
        self.assertEqual(response.status_code, 200)
        html = response.get_json()['html']
        self.assertEqual(html.count('Jane Smith'), 1)
        self.assertIn('2A (JS)', html)

    def test_identity_matching_requires_unique_passenger(self):
        from app.jumpseat import passenger_identity, matching_indexes
        p = {'GivenName': 'Jane', 'Surname': 'Smith', 'BookingReferenceID': 'ABC123'}
        identity = passenger_identity(p)
        self.assertEqual(matching_indexes([p], identity), [0])
        self.assertEqual(matching_indexes([p, dict(p)], identity), [0, 1])
        self.assertEqual(matching_indexes([{'GivenName': 'Jane', 'Surname': 'Jones'}], identity), [])

    @patch('app.routes.fetch_envision_crew_for_apg', return_value=[])
    @patch('app.routes.fetch_dcs_for_flight')
    def test_selected_checked_in_jumpseat_in_boarded_manifest(self, fetch, crew):
        pax = {'GivenName': 'Jane', 'Surname': 'Smith', 'BookingReferenceID': 'ABC123', 'Seat': '2A', 'Status': 'CHECKED_IN', 'PassengerType': 'AD'}
        fetch.return_value = {'Flights': [{'Origin': 'WLG', 'Destination': 'CHT', 'Passengers': [pax]}]}
        self.client.put('/api/dcs/cargo-allocation/123/jumpseat', json={'name': 'Jane Smith', 'passenger': {**pax, 'Seat': ''}, 'expected_revision': 0})
        response = self.client.post('/api/dcs/manifest_preview', json={'dep': 'WLG', 'ades': 'CHT', 'date': '2026-12-01', 'designator': '3C', 'number': '1', 'envision_flight_id': 123, 'pax_list': [pax]})
        self.assertEqual(response.status_code, 200)
        html = response.get_json()['html']
        self.assertEqual(html.count('Jane Smith'), 1)
        self.assertIn('2A (JS)', html)
        self.assertIn('CHECKED_IN', html)
        self.assertIn('plus selected jumpseat passenger', html)

    def test_seated_passenger_cannot_be_newly_assigned(self):
        response = self.client.put('/api/dcs/cargo-allocation/123/jumpseat', json={'name': 'Jane Smith', 'passenger': {'GivenName': 'Jane', 'Surname': 'Smith', 'Seat': '2A'}, 'expected_revision': 0})
        self.assertEqual(response.status_code, 400)

    @patch('app.routes.update_apg_plan_from_dcs_row')
    def test_later_cabin_seat_requires_confirmation(self, update):
        pax = {'GivenName': 'Jane', 'Surname': 'Smith', 'BookingReferenceID': 'ABC123', 'Status': 'BOARDED'}
        self.client.put('/api/dcs/cargo-allocation/123/jumpseat', json={'name': 'Jane Smith', 'passenger': pax, 'expected_revision': 0})
        pax['Seat'] = '2A'
        response = self.client.post('/api/dcs/push_to_apg', json={'apg_plan_id': 1, 'dep': 'WLG', 'date': '2026-12-01', 'designator': '3C', 'flight_number': '1', 'envision_flight_id': 123, 'pax_list': [pax], 'preview_only': True})
        self.assertEqual(response.status_code, 409)
        self.assertEqual(response.get_json()['code'], 'jumpseat_cabin_seat')
        self.assertEqual(response.get_json()['seat'], '2A')
        update.assert_not_called()

    @patch('app.routes.update_apg_plan_from_dcs_row', return_value={})
    @patch('app.routes.apg_login', return_value={'authorization': 'token'})
    def test_selected_passenger_excluded_from_apg_seat_load(self, login, update):
        pax = {'GivenName': 'Jane', 'Surname': 'Smith', 'BookingReferenceID': 'ABC123', 'Seat': '2A', 'Status': 'BOARDED'}
        self.client.put('/api/dcs/cargo-allocation/123/jumpseat', json={'name': 'Jane Smith', 'passenger': {**pax, 'Seat': ''}, 'expected_revision': 0})
        response = self.client.post('/api/dcs/push_to_apg', json={'apg_plan_id': 1, 'dep': 'WLG', 'date': '2026-12-01', 'designator': '3C', 'flight_number': '1', 'envision_flight_id': 123, 'pax_list': [pax], 'preview_only': True, 'confirmed_jumpseat_cabin_seat': '2A', 'confirmed_jumpseat_revision': 1})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(update.call_args.kwargs['dcs_flight']['Passengers'], [])
        self.assertEqual(update.call_args.kwargs['jumpseat_load'], 86)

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
    def test_observer_station_and_ambiguous_stations(self, get_plan):
        get_plan.return_value = {'massAndBalance': {'loading': [{'label': 'Observer', 'customLoad': {'mass': 0, 'pob_count': 0}}]}}
        result = update_apg_plan_from_dcs_row('token', 99, {'reg': 'ZK-MCO', 'Passengers': []}, jumpseat_load=86, preview_only=True)
        station = result['payload']['massAndBalance']['loading'][0]
        self.assertEqual(station['customLoad']['mass'], 86)
        self.assertEqual(station['customLoad']['pob_count'], 1)
        get_plan.return_value['massAndBalance']['loading'].append({'label': 'Jumpseat', 'customLoad': {}})
        with self.assertRaises(ValueError):
            update_apg_plan_from_dcs_row('token', 99, {'reg': 'ZK-MCO', 'Passengers': []}, jumpseat_load=86, preview_only=True)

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

