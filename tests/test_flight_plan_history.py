import unittest
from unittest.mock import patch

from app import create_app, db
from app.config import Config
from app.models import AppUser, SyncFlightLog, SyncRun


class FlightPlanHistoryTests(unittest.TestCase):
    def setUp(self):
        Config.SQLALCHEMY_DATABASE_URI = 'sqlite:///:memory:'
        self.app = create_app()
        self.app.config.update(TESTING=True)
        self.ctx = self.app.app_context()
        self.ctx.push()
        db.drop_all()
        db.create_all()
        user = AppUser(display_name='Admin', email='admin@example.test', is_admin=True, is_active=True, auth_provider='local', password_hash='test')
        run = SyncRun()
        db.session.add_all([user, run])
        db.session.flush()
        db.session.add_all([SyncFlightLog(sync_run_id=run.id, envision_flight_id='42', result='failed', reason='APG rejected update'), SyncFlightLog(sync_run_id=run.id, envision_flight_id='99', result='updated', reason='other flight')])
        db.session.commit()
        self.client = self.app.test_client()
        with self.client.session_transaction() as session:
            session['apg_user_id'] = user.id

    def tearDown(self):
        db.session.remove()
        db.drop_all()
        self.ctx.pop()

    @patch('app.views.apg_plan_get_details', return_value={'id': '123', 'status': 'active', 'stage': 'filed_nonecnl', 'eobt': '2026-12-15T19:30:00Z', 'delay': None, 'owner': 'private'})
    @patch('app.views.apg_api_login', autospec=True, return_value={'authorization': 'token'})
    def test_returns_plan_and_only_selected_flight_events(self, login, get_plan):
        response = self.client.get('/api/dcs/flight-plan-history/123/42')
        self.assertEqual(response.status_code, 200)
        data = response.get_json()
        self.assertEqual(data['plan']['status'], 'active')
        login.assert_called_once()
        get_plan.assert_called_once_with('token', 123)
        self.assertNotIn('owner', data['plan'])
        self.assertEqual([event['reason'] for event in data['events']], ['APG rejected update'])

    def test_requires_sign_in(self):
        with self.client.session_transaction() as session:
            session.clear()
        self.assertEqual(self.client.get('/api/dcs/flight-plan-history/123/42').status_code, 302)
