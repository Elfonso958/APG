import json
import importlib.util
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine, text

from app import create_app, db
from app.config import Config
from app.models import AppUser, CharterRequest, EmailSettings
from app.charter_amendments import pending_change, change_history


class CharterAmendmentTest(unittest.TestCase):
    def setUp(self):
        Config.SQLALCHEMY_DATABASE_URI = "sqlite:///:memory:"
        self.app = create_app()
        self.app.config.update(TESTING=True)
        self.ctx = self.app.app_context()
        self.ctx.push()
        db.create_all()
        self.client = self.app.test_client()
        self.user = AppUser(email="ops@example.test", display_name="Ops Reviewer", password_hash="unused",
                            is_active=True, permissions_json=json.dumps(["operations"]))
        self.sector = dict(date="2030-01-20", dep="AKL", arr="WAG", std="0900", sta="1000",
                           aircraft_type="SF34", flight_type="Charter", passengers="20", baggage="0",
                           catering="", notes="", envision_flight_id="123", tail="ZK-CIF",
                           flight_number="3C900", aircraft_group="aircraft-1")
        self.row = CharterRequest(reference="CHANGE-TEST", title="Time change", status="Pushed to Envision",
                                  sectors_json=json.dumps([self.sector]), created_by="Original requester",
                                  decision_by="Original approver", decision_note="Original approval",
                                  decided_at=datetime(2026, 10, 18))
        db.session.add_all([self.user, self.row, EmailSettings(id=1, charter_request_recipients="ops-team@example.test")])
        db.session.commit()
        with self.client.session_transaction() as session:
            session["apg_user_id"] = self.user.id
            session["apg_csrf_token"] = "csrf"
        self.mail = patch("app.routes._send_email_via_graph", return_value=True)
        self.sender = self.mail.start()

    def tearDown(self):
        self.mail.stop()
        db.session.remove()
        db.drop_all()
        self.ctx.pop()

    def edit(self, **updates):
        sector = {**self.sector, **updates}
        return self.client.post(f"/ops/charter-requests/{self.row.id}/edit", data={
            "csrf_token": "csrf", "reference": self.row.reference, "title": self.row.title,
            "sectors_json": json.dumps([sector])})

    def decide(self, action, **updates):
        return self.client.post(f"/ops/charter-requests/{self.row.id}/decide-amendment", data={
            "csrf_token": "csrf", "action": action, "change_token": pending_change(self.row)["token"], **updates})

    def test_edits_enter_pending_and_email_ops_with_old_new_times_and_review_link(self):
        response = self.edit(std="1100", sta="1200", envision_flight_id="injected-id", tail="injected-tail")
        self.assertEqual(response.status_code, 302)
        self.assertEqual(self.row.status, "Pending approval")
        self.assertIsNone(self.row.decision_by)
        self.assertEqual(json.loads(self.row.sectors_json)[0]["envision_flight_id"], "123")
        self.assertEqual(json.loads(self.row.sectors_json)[0]["tail"], "ZK-CIF")
        self.sender.assert_called_once()
        arguments = self.sender.call_args.args
        self.assertEqual(arguments[1], ["ops-team@example.test"])
        self.assertIn("approval required", arguments[2])
        self.assertIn("STD: 0900 -> 1100", arguments[3])
        self.assertIn("STA: 1000 -> 1200", arguments[3])
        self.assertIn(f"/APG/ops/charter-requests/{self.row.id}", arguments[3])
        self.assertIn("Review and approve changes", self.sender.call_args.kwargs["html_body"])
        page = self.client.get(f"/ops/charter-requests/{self.row.id}")
        self.assertEqual(page.status_code, 200)
        self.assertIn(b">0900</del>", page.data)
        self.assertIn(b">1100</strong>", page.data)
        self.assertNotIn(b"Changed field", page.data)
        self.assertIn(b"Approve changes", page.data)
        self.assertNotIn(b"Open planning Gantt", page.data)
        board = self.client.get("/ops/charter-requests?tab=pending")
        self.assertEqual(board.status_code, 200)
        self.assertIn(b"Review changes", board.data)

    def test_approval_keeps_existing_links_without_creating_duplicate_flights(self):
        self.edit(std="1100", sta="1200")
        with patch("app.views.envision_authenticate") as envision_auth:
            response = self.decide("approve", decision_note="New times approved")
        envision_auth.assert_not_called()
        self.assertEqual(response.status_code, 302)
        self.assertEqual(self.row.status, "Pushed to Envision")
        self.assertEqual(self.row.decision_by, "Ops Reviewer")
        self.assertEqual(json.loads(self.row.sectors_json)[0]["std"], "1100")
        self.assertEqual(json.loads(self.row.sectors_json)[0]["envision_flight_id"], "123")
        self.assertIsNone(pending_change(self.row))
        self.assertEqual(change_history(self.row)[-1]["state"], "approved")

    def test_rejection_restores_previous_approved_details_and_decision(self):
        self.edit(std="1100", sta="1200", notes="Proposed note")
        self.decide("reject", decision_note="Keep original times")
        self.assertEqual(self.row.status, "Pushed to Envision")
        self.assertEqual(json.loads(self.row.sectors_json), [self.sector])
        self.assertEqual(self.row.decision_by, "Original approver")
        self.assertEqual(self.row.decision_note, "Original approval")
        self.assertEqual(self.row.decided_at, datetime(2026, 10, 18))
        self.assertEqual(change_history(self.row)[-1]["decision_note"], "Keep original times")

    def test_repeated_edits_keep_the_approved_baseline_and_invalidate_old_approval_form(self):
        self.edit(std="1100", sta="1200")
        old_token = pending_change(self.row)["token"]
        self.edit(std="1300", sta="1400")
        current = pending_change(self.row)
        self.assertEqual(current["baseline"]["sectors"][0]["std"], "0900")
        self.assertEqual(current["changes"][0]["before"], "0900")
        page = self.client.get(f"/ops/charter-requests/{self.row.id}")
        self.assertIn(b">0900</del>", page.data)
        self.assertIn(b">1300</strong>", page.data)
        self.assertNotIn(b">1100</del>", page.data)
        self.decide("approve", change_token=old_token)
        self.assertEqual(self.row.status, "Pending approval")
        self.decide("reject")
        self.assertEqual(json.loads(self.row.sectors_json)[0]["std"], "0900")

    def test_unchanged_edit_does_not_send_email_or_reset_approval(self):
        self.edit(std="09:00", sta="10:00")
        self.sender.assert_not_called()
        self.assertEqual(self.row.status, "Pushed to Envision")
        self.assertEqual(change_history(self.row), [])

    def test_legacy_aircraft_and_positioning_labels_do_not_create_false_changes(self):
        self.sector.update(aircraft_type="AT72", flight_type="Position")
        self.row.sectors_json = json.dumps([self.sector])
        db.session.commit()
        page = self.client.get(f"/ops/charter-requests/{self.row.id}/edit")
        self.assertIn(b'value="Charter Positioning" selected', page.data)
        self.edit(aircraft_type="ATR72", flight_type="Charter Positioning")
        self.sender.assert_not_called()
        self.assertEqual(self.row.status, "Pushed to Envision")

    def test_default_charter_type_is_not_shown_as_a_change_from_blank(self):
        self.sector.pop("flight_type")
        self.row.sectors_json = json.dumps([self.sector])
        db.session.commit()
        self.edit(std="1100", sta="1200", flight_type="Charter")
        self.assertNotIn("Flight type", [item["field"] for item in pending_change(self.row)["changes"]])

    def test_approval_requires_ops_and_csrf_and_cannot_use_original_approval_endpoint(self):
        self.edit(std="1100", sta="1200")
        url = f"/ops/charter-requests/{self.row.id}/decide-amendment"
        self.assertEqual(self.client.post(url, data={"action": "approve"}).status_code, 403)
        self.client.post(f"/ops/charter-requests/{self.row.id}", data={"csrf_token": "csrf", "action": "approve"})
        self.assertEqual(self.row.status, "Pending approval")
        self.user.permissions_json = json.dumps(["charter_requests"])
        db.session.commit()
        self.assertEqual(self.decide("approve").status_code, 403)

    def test_failed_email_leaves_change_pending_and_reports_failure(self):
        self.sender.return_value = False
        self.edit(std="1100", sta="1200")
        self.assertEqual(self.row.status, "Pending approval")
        with self.client.session_transaction() as session:
            self.assertTrue(any("email could not be sent" in message for category, message in session["_flashes"]))

    def test_invalid_sector_payload_does_not_change_or_notify(self):
        response = self.client.post(f"/ops/charter-requests/{self.row.id}/edit", data={
            "csrf_token": "csrf", "sectors_json": '[null]'})
        self.assertEqual(response.status_code, 302)
        self.assertEqual(self.row.status, "Pushed to Envision")
        self.sender.assert_not_called()


class CharterAmendmentMigrationTest(unittest.TestCase):
    def test_upgrade_populates_existing_rows_and_downgrade_keeps_them(self):
        path = Path(__file__).resolve().parents[1] / "migrations/versions/13b4c5d6e7f8_add_charter_change_approvals.py"
        spec = importlib.util.spec_from_file_location("change_migration", path)
        migration = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(migration)
        engine = create_engine("sqlite:///:memory:")
        with engine.begin() as connection:
            connection.execute(text("CREATE TABLE charter_requests (id INTEGER PRIMARY KEY, status VARCHAR(24))"))
            connection.execute(text("INSERT INTO charter_requests VALUES (12, 'Pushed to Envision')"))
            with Operations.context(MigrationContext.configure(connection)):
                migration.upgrade()
                self.assertEqual(connection.execute(text("SELECT change_history_json FROM charter_requests WHERE id=12")).scalar(), "[]")
                migration.downgrade()
            self.assertEqual(connection.execute(text("SELECT status FROM charter_requests WHERE id=12")).scalar(), "Pushed to Envision")
        engine.dispose()
