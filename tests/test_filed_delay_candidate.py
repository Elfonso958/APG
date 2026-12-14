import unittest
from unittest.mock import patch, Mock
import requests

from app import create_app, db
from app.config import Config
from app.models import ApgDelayMessage
from app.sync.envision_apg_sync import build_filed_delay_message, send_filed_delay_once


class FiledDelayCandidateTests(unittest.TestCase):
    def setUp(self):
        self.plan = {'id': 4992406, 'stage': 'filed_nonecnl', 'eobt': '2026-12-15T19:30:00+00:00'}

    def test_later_nz_estimate_uses_utc_date_and_time(self):
        message = build_filed_delay_message(self.plan, {'departureEstimate': '2026-12-16T09:00:00+13:00'})
        self.assertEqual(message, {'id': '4992406', 'cmd': 'DLA', 'dof': '261215', 'eobt': '2000'})

    def test_unchanged_earlier_draft_and_departed_do_not_create_candidate(self):
        for flight in ({'departureEstimate': '2026-12-15T19:30:00Z'},
                       {'departureEstimate': '2026-12-15T19:00:00Z'},
                       {'departureEstimate': '2026-12-15T20:00:00Z', 'departureActual': '2026-12-15T19:31:00Z'}):
            self.assertIsNone(build_filed_delay_message(self.plan, flight))
        self.assertIsNone(build_filed_delay_message({**self.plan, 'stage': 'draft'}, {'departureEstimate': '2026-12-15T20:00:00Z'}))

    def test_invalid_eobt_is_rejected(self):
        with self.assertRaises(ValueError):
            build_filed_delay_message({**self.plan, 'eobt': 'invalid'}, {'departureEstimate': '2026-12-15T20:00:00Z'})


class DelaySubmissionTests(unittest.TestCase):
    def setUp(self):
        Config.SQLALCHEMY_DATABASE_URI = 'sqlite:///:memory:'
        self.app = create_app()
        self.app.config.update(TESTING=True)
        self.ctx = self.app.app_context(); self.ctx.push()
        db.drop_all(); db.create_all()
        self.plan = {'id': 4992406, 'stage': 'filed_nonecnl', 'eobt': '2026-12-15T19:30:00Z'}
        self.flight = {'id': 81035, 'departureEstimate': '2026-12-15T20:00:00Z'}

    def tearDown(self):
        db.session.remove(); db.drop_all(); self.ctx.pop()

    @patch('app.sync.envision_apg_sync.apg_plan_get_details', return_value={'eobt': '2026-12-15T20:00:00Z'})
    @patch('app.sync.envision_apg_sync.requests.post')
    def test_ack_and_updated_plan_recorded_once(self, post, get_plan):
        post.return_value = Mock(json=Mock(return_value={'status': {'success': True}, 'data': {'response': 'ACK'}}))
        self.assertEqual(send_filed_delay_once('token', self.plan, self.flight)[0], 'verified')
        self.assertEqual(send_filed_delay_once('token', self.plan, self.flight)[0], 'verified')
        self.assertEqual(post.call_count, 1)
        self.assertEqual(post.call_args.kwargs['json'], {'id': '4992406', 'cmd': 'DLA', 'dof': '261215', 'eobt': '2000'})
        self.assertEqual(ApgDelayMessage.query.one().state, 'verified')

    @patch('app.sync.envision_apg_sync.requests.post', side_effect=requests.Timeout())
    def test_timeout_never_retries_even_if_estimate_changes(self, post):
        self.assertEqual(send_filed_delay_once('token', self.plan, self.flight)[0], 'review')
        self.assertEqual(send_filed_delay_once('token', self.plan, {**self.flight, 'departureEstimate': '2026-12-15T20:30:00Z'})[0], 'review')
        self.assertEqual(post.call_count, 1)

    @patch('app.sync.envision_apg_sync.requests.post')
    def test_rejected_or_unknown_ack_held_for_review(self, post):
        post.return_value = Mock(json=Mock(return_value={'status': {'success': True}, 'data': {'response': 'REJ'}}))
        self.assertEqual(send_filed_delay_once('token', self.plan, self.flight)[0], 'review')
        self.assertEqual(send_filed_delay_once('token', self.plan, self.flight)[0], 'review')
        self.assertEqual(post.call_count, 1)

    @patch('app.sync.envision_apg_sync.apg_plan_get_details')
    @patch('app.sync.envision_apg_sync.requests.post')
    def test_later_delay_allowed_only_after_previous_delay_verified(self, post, get_plan):
        post.return_value = Mock(json=Mock(return_value={'status': {'success': True}, 'data': {'response': 'ACK'}}))
        get_plan.side_effect = [{'eobt': '2026-12-15T20:00:00Z'}, {'eobt': '2026-12-15T20:30:00Z'}]
        self.assertEqual(send_filed_delay_once('token', self.plan, self.flight)[0], 'verified')
        later = {**self.flight, 'departureEstimate': '2026-12-15T20:30:00Z'}
        self.assertEqual(send_filed_delay_once('token', self.plan, later)[0], 'review')
        updated_plan = {**self.plan, 'eobt': '2026-12-15T20:00:00Z'}
        self.assertEqual(send_filed_delay_once('token', updated_plan, later)[0], 'verified')
        self.assertEqual(post.call_count, 2)

    @patch('app.sync.envision_apg_sync.apg_plan_get_details', return_value={'eobt': '2026-12-15T19:30:00Z'})
    @patch('app.sync.envision_apg_sync.requests.post')
    def test_ack_without_updated_eobt_requires_review(self, post, get_plan):
        post.return_value = Mock(json=Mock(return_value={'status': {'success': True}, 'data': {'response': 'ACK'}}))
        self.assertEqual(send_filed_delay_once('token', self.plan, self.flight)[0], 'review')
        self.assertEqual(send_filed_delay_once('token', self.plan, self.flight)[0], 'review')
        self.assertEqual(post.call_count, 1)
