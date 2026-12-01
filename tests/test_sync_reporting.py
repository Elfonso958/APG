import unittest
from unittest.mock import patch
from app import create_app, db
from app.config import Config
from app.models import SyncRun, SyncFlightLog, AppUser
from app.sync_reporting import record_flight, record_window
from app.sync.envision_apg_sync import run_sync_once_return_summary, _emit_flight_event

class SyncReportingTests(unittest.TestCase):
    def setUp(self):
        Config.SQLALCHEMY_DATABASE_URI = 'sqlite:///:memory:'
        self.app = create_app(); self.app.config.update(TESTING=True)
        self.ctx = self.app.app_context(); self.ctx.push(); db.drop_all(); db.create_all()
        run = SyncRun(run_type='auto', initiated_by='scheduler'); db.session.add(run); db.session.commit(); self.run_id = run.id
    def tearDown(self):
        db.session.remove(); db.drop_all(); self.ctx.pop()
    def test_records_each_flight_before_run_completion(self):
        def fake_main(**kwargs):
            _emit_flight_event(envision_flight_id='123', flight_no='3C123', result='created', reason='New plan')
            db.session.expire_all()
            self.assertEqual(SyncFlightLog.query.filter_by(sync_run_id=self.run_id).count(), 1)
            run = db.session.get(SyncRun, self.run_id)
            self.assertIsNone(run.finished_at)
            self.assertIn('3C123', run.log_tail)
            return {'created': 1, 'skipped': 0, 'warnings': 0}
        with patch('app.sync.envision_apg_sync.main', side_effect=fake_main):
            result = run_sync_once_return_summary(event_callback=lambda e: record_flight(self.run_id,e), window_callback=lambda *w: record_window(self.run_id,*w))
        self.assertTrue(result['ok']); self.assertEqual(len(result['flights']),1)
    def test_exception_includes_trace_and_keeps_partial_flights(self):
        def fake_main(**kwargs):
            _emit_flight_event(envision_flight_id='1', flight_no='3C1', result='skipped', reason='unchanged')
            raise RuntimeError('Envision unavailable')
        with patch('app.sync.envision_apg_sync.main', side_effect=fake_main):
            result = run_sync_once_return_summary(event_callback=lambda e: record_flight(self.run_id,e))
        self.assertFalse(result['ok']); self.assertIn('Envision unavailable', result['log_tail'])
        self.assertEqual(SyncFlightLog.query.filter_by(sync_run_id=self.run_id).count(), 1)
    def test_unfinished_detail_does_not_claim_failure(self):
        admin=AppUser(email='a@example.test', display_name='Admin', password_hash='test', is_admin=True, is_active=True, auth_provider='local')
        db.session.add(admin); db.session.commit()
        client=self.app.test_client()
        with client.session_transaction() as session: session['apg_user_id']=admin.id
        response=client.get(f'/sync/runs/{self.run_id}')
        self.assertEqual(response.status_code,200)
        self.assertIn(b'UNFINISHED', response.data)
        self.assertIn(b'may still be running', response.data)
        self.assertNotIn(b'>None</pre>',response.data)

if __name__ == '__main__': unittest.main()
