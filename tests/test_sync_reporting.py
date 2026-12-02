import unittest
from unittest.mock import patch
from app import create_app, db
from app.config import Config
from app.models import SyncRun, SyncFlightLog, AppUser
from app.sync_reporting import record_flight, record_window, record_progress
from app.sync.envision_apg_sync import run_sync_once_return_summary, _emit_flight_event, _sync_progress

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
    def test_progress_milestones_are_saved_during_run(self):
        def fake_main(**kwargs):
            _sync_progress("Checking APG plans")
            db.session.expire_all()
            self.assertIn("Checking APG plans", db.session.get(SyncRun, self.run_id).log_tail)
            return {"created": 0, "skipped": 0, "warnings": 0}
        with patch('app.sync.envision_apg_sync.main', side_effect=fake_main):
            result = run_sync_once_return_summary(progress_callback=lambda message: record_progress(self.run_id, message))
        self.assertTrue(result['ok'])

    def test_live_api_returns_updated_progress(self):
        admin=AppUser(email='c@example.test', display_name='Admin', password_hash='test', is_admin=True, is_active=True, auth_provider='local')
        db.session.add(admin); db.session.commit()
        client=self.app.test_client()
        with client.session_transaction() as session: session['apg_user_id']=admin.id
        record_progress(self.run_id, "Fetching APG plans")
        response = client.get(f'/api/sync/runs/{self.run_id}')
        self.assertEqual(response.status_code, 200)
        self.assertIn("Fetching APG plans", response.get_json()['log_tail'])
        self.assertIsNone(response.get_json()['finished_at'])

    def test_manual_sync_starts_in_background_and_reports_conflict(self):
        from app import _run_lock
        admin=AppUser(email='b@example.test', display_name='Admin', password_hash='test', is_admin=True, is_active=True, auth_provider='local')
        db.session.add(admin); db.session.commit()
        client=self.app.test_client()
        with client.session_transaction() as session: session['apg_user_id']=admin.id
        captured = {}
        class DeferredThread:
            def __init__(self, target, **kwargs): captured['target'] = target
            def start(self): pass
        try:
            with patch('threading.Thread', DeferredThread), patch('app.routes.run_sync_once_return_summary', return_value={'ok': True, 'created': 0, 'skipped': 0, 'warnings': 0, 'log_tail': 'finished'}):
                response = client.post('/api/sync/run', json={})
                self.assertEqual(response.status_code, 202)
                run_id = response.get_json()['id']
                self.assertTrue(response.get_json()['detail_url'].endswith(f'/sync/runs/{run_id}'))
                self.assertEqual(client.post('/api/sync/run', json={}).status_code, 409)
                captured['target']()
                db.session.expire_all()
                self.assertIsNotNone(db.session.get(SyncRun, run_id).finished_at)
        finally:
            if _run_lock.locked(): _run_lock.release()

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
        self.assertIn(b'live-sync-log', response.data)
        self.assertIn(b'Checking for updates every 3 seconds', response.data)
        self.assertNotIn(b'>None</pre>',response.data)

if __name__ == '__main__': unittest.main()
