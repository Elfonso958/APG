import unittest
from unittest.mock import patch

import requests
from flask import Flask

from app.views import _fetch_gantt_flights
from app.sync.envision_apg_sync import _ENVISION_AUTH_CACHE, _ENVISION_AUTH_LOCK, invalidate_envision_token


class GanttAuthRetryTests(unittest.TestCase):
    def test_rejected_token_is_refreshed_once(self):
        response = requests.Response()
        response.status_code = 401
        error = requests.HTTPError(response=response)
        with Flask(__name__).app_context(), \
             patch('app.views.envision_authenticate', side_effect=[{'token': 'old'}, {'token': 'new'}]), \
             patch('app.views.invalidate_envision_token') as invalidate, \
             patch('app.views.envision_get_flights', side_effect=[error, [{'id': 1}]]) as fetch:
            token, flights = _fetch_gantt_flights('start', 'end')
        self.assertEqual((token, flights), ('new', [{'id': 1}]))
        invalidate.assert_called_once_with('old')
        self.assertEqual([call.args[0] for call in fetch.call_args_list], ['old', 'new'])

    def test_other_http_errors_are_not_retried(self):
        response = requests.Response()
        response.status_code = 503
        with Flask(__name__).app_context(), \
             patch('app.views.envision_authenticate', return_value={'token': 'old'}), \
             patch('app.views.envision_get_flights', side_effect=requests.HTTPError(response=response)) as fetch:
            with self.assertRaises(requests.HTTPError):
                _fetch_gantt_flights('start', 'end')
        self.assertEqual(fetch.call_count, 1)

    def test_rejected_old_token_does_not_clear_newer_token(self):
        with _ENVISION_AUTH_LOCK:
            original = dict(_ENVISION_AUTH_CACHE)
            _ENVISION_AUTH_CACHE.update(token='new', expires_at=123)
        try:
            invalidate_envision_token('old')
            self.assertEqual(_ENVISION_AUTH_CACHE['token'], 'new')
            invalidate_envision_token('new')
            self.assertIsNone(_ENVISION_AUTH_CACHE['token'])
        finally:
            with _ENVISION_AUTH_LOCK:
                _ENVISION_AUTH_CACHE.clear()
                _ENVISION_AUTH_CACHE.update(original)
