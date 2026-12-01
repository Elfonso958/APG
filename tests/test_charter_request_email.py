import json
import unittest
from datetime import datetime
from unittest.mock import patch

from app import create_app, db
from app.config import Config
from app.models import AppUser, CharterRequest, EmailSettings
from app.charter_email import charter_email_context


class CharterRequestEmailTest(unittest.TestCase):
    def setUp(self):
        Config.SQLALCHEMY_DATABASE_URI = "sqlite:///:memory:"
        self.app = create_app()
        self.app.config.update(TESTING=True)
        self.ctx = self.app.app_context()
        self.ctx.push()
        db.create_all()
        self.client = self.app.test_client()
        user = AppUser(email="requester@example.test", display_name="Test Requester", password_hash="unused",
                       is_active=True, permissions_json=json.dumps(["charter_requests"]))
        db.session.add_all([user, EmailSettings(id=1, charter_request_recipients="ops@example.test")])
        db.session.commit()
        with self.client.session_transaction() as session:
            session["apg_user_id"] = user.id
            session["apg_csrf_token"] = "csrf"
        self.sectors = [dict(date="2030-01-20", dep="AKL", arr="WLG", std="2330", sta="0030",
                            aircraft_group="aircraft-1", aircraft_type="SF34", flight_type="Charter",
                            passengers=0, baggage="320 kg", catering="Lunch Box Only", notes="<script>unsafe</script>\nMeet at Swissport"),
                        dict(date="2030-01-21", dep="WLG", arr="CHC", std="0900", sta="1000",
                             aircraft_group="aircraft-2", aircraft_type="ATR72", flight_type="Charter Positioning",
                             passengers=32, baggage="450 kg", catering="Bar Service", notes="Group coordinator on arrival")]

    def tearDown(self):
        db.session.remove()
        db.drop_all()
        self.ctx.pop()

    def submit(self):
        return self.client.post("/ops/charter-requests", data={"csrf_token": "csrf", "reference": "FULL-EMAIL",
            "title": "Team charter", "sectors_json": json.dumps(self.sectors)})

    @patch("app.routes._send_email_via_graph", return_value=True)
    def test_new_request_email_has_full_booking_and_every_sector_in_html_and_plain_text(self, send):
        response = self.submit()
        self.assertEqual(response.status_code, 302)
        send.assert_called_once()
        args, kwargs = send.call_args
        self.assertEqual(args[1], ["ops@example.test"])
        self.assertIn("FULL-EMAIL", args[2])
        self.assertIn("Team charter", args[2])
        html, text = kwargs["html_body"], args[3]
        for value in ("FULL-EMAIL", "Team charter", "Test Requester", "Saab 340", "ATR 72", "AKL", "WLG", "CHC",
                      "23:30", "00:30", "09:00", "10:00", "320 kg", "450 kg", "Lunch Box Only", "Bar Service",
                      "Meet at Swissport", "Group coordinator on arrival", "+1 day", "Charter Positioning"):
            self.assertIn(value, html)
            self.assertIn(value, text)
        self.assertIn("&lt;script&gt;unsafe&lt;/script&gt;", html)
        self.assertNotIn("<script>", html)
        self.assertIn("Review charter &amp; approve", html)
        self.assertIn("/APG/ops/charter-requests/", html)
        self.assertIn("Passengers: 0", text)
        self.assertEqual(CharterRequest.query.one().status, "Pending approval")

    @patch("app.routes._send_email_via_graph", return_value=False)
    def test_email_failure_preserves_the_request_and_reports_notification_failure(self, send):
        self.submit()
        self.assertEqual(CharterRequest.query.count(), 1)
        with self.client.session_transaction() as session:
            self.assertTrue(any("email could not be sent" in message for category, message in session["_flashes"]))

    @patch("app.routes._send_email_via_graph", return_value=True)
    def test_operations_recipients_are_used_when_charter_recipients_are_empty(self, send):
        settings = db.session.get(EmailSettings, 1)
        settings.charter_request_recipients = None
        settings.flight_operations_email = "fallback-ops@example.test"
        db.session.commit()
        self.submit()
        self.assertEqual(send.call_args.args[1], ["fallback-ops@example.test"])

    def test_context_preserves_zero_and_shows_submission_time_in_new_zealand(self):
        row = CharterRequest(reference="TEST", title="Test", created_by="Requester", created_at=datetime(2026, 10, 19))
        context = charter_email_context(row, self.sectors)
        self.assertEqual(context["aircraft_count"], 2)
        self.assertEqual(context["sector_count"], 2)
        self.assertEqual(context["aircraft_groups"][0]["sectors"][0]["passengers"], "0")
        self.assertEqual(context["submitted_at"], "19 Oct 2026, 13:00 NZDT")

    def test_amendment_email_context_keeps_original_times_for_inline_comparison(self):
        row = CharterRequest(reference="TEST", title="Test", created_by="Requester", created_at=datetime(2026, 10, 19))
        proposed = [{**self.sectors[0], "std": "2130", "sta": "2230"}]
        change = {"baseline": {"sectors": self.sectors}, "submitted_by": "Ops editor", "submitted_at": "2026-10-19T01:00:00"}
        context = charter_email_context(row, proposed, change)
        comparison = context["aircraft_groups"][0]["sectors"][0]["_changes"]
        self.assertEqual(comparison["std"], {"before": "23:30", "after": "21:30"})
        self.assertEqual(context["submitted_by"], "Ops editor")
