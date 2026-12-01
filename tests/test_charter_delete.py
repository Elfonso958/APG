import json
import unittest
from datetime import datetime

from app import create_app, db
from app.config import Config
from app.models import AppUser, CharterRequest, CharterBrief, CharterChecklistItem


class CharterDeleteTest(unittest.TestCase):
    def setUp(self):
        Config.SQLALCHEMY_DATABASE_URI = "sqlite:///:memory:"
        self.app = create_app()
        self.app.config.update(TESTING=True)
        self.ctx = self.app.app_context()
        self.ctx.push()
        db.create_all()
        self.client = self.app.test_client()
        self.user = AppUser(email="charters@example.test", password_hash="unused", is_active=True,
                            permissions_json=json.dumps(["charter_requests"]))
        self.row = CharterRequest(reference="DELETE-PENDING", title="Unapproved charter",
                                  sectors_json=json.dumps([dict(date="2030-01-01", dep="AKL", arr="WAG",
                                                              std="0900", sta="1000", aircraft_type="SF34")]))
        db.session.add_all([self.user, self.row])
        db.session.commit()
        self.request_id = self.row.id
        self.url = f"/ops/charter-requests/{self.request_id}/delete"
        with self.client.session_transaction() as session:
            session["apg_user_id"] = self.user.id
            session["apg_csrf_token"] = "csrf"

    def tearDown(self):
        db.session.remove()
        db.drop_all()
        self.ctx.pop()

    def delete(self):
        return self.client.post(self.url, data={"csrf_token": "csrf"})

    def test_charter_user_can_delete_unapproved_request_after_confirmation(self):
        board = self.client.get("/ops/charter-requests?tab=pending")
        detail = self.client.get(f"/ops/charter-requests/{self.request_id}")
        for page in (board, detail):
            self.assertEqual(page.status_code, 200)
            self.assertIn(b"Delete pending charter", page.data)
            self.assertIn(b"This cannot be undone", page.data)
        response = self.delete()
        self.assertEqual(response.status_code, 302)
        self.assertIsNone(db.session.get(CharterRequest, self.request_id))
        page = self.client.get("/ops/charter-requests?tab=pending")
        self.assertIn(b"deleted.", page.data)
        self.assertNotIn(self.url.encode(), page.data)

    def test_approved_cancelled_and_archived_requests_cannot_be_deleted(self):
        for status in ("Approved", "Pushed to Envision", "Cancelled", "Cancellation requested", "Rejected"):
            self.row.status = status
            db.session.commit()
            self.assertEqual(self.delete().status_code, 409)
            self.assertIsNotNone(db.session.get(CharterRequest, self.request_id))
        self.row.status = "Pending approval"
        self.row.archived_at = datetime.utcnow()
        db.session.commit()
        self.assertEqual(self.delete().status_code, 409)

    def test_pending_amendment_of_approved_charter_cannot_be_deleted(self):
        self.row.change_history_json = json.dumps([{"state": "pending", "token": "test", "changes": [],
            "baseline": {"status": "Pushed to Envision"}, "submitted_by": "Ops"}])
        db.session.commit()
        self.assertEqual(self.delete().status_code, 409)
        self.assertNotIn(b"Delete pending charter", self.client.get("/ops/charter-requests?tab=pending").data)

    def test_pending_request_with_linked_flight_or_brief_cannot_be_deleted(self):
        original = self.row.sectors_json
        self.row.sectors_json = json.dumps([{"envision_flight_id": "123"}])
        db.session.commit()
        self.assertEqual(self.delete().status_code, 409)
        self.row.sectors_json = original
        db.session.add(CharterBrief(reference="BRIEF", title="Existing brief",
                                   details_json=json.dumps({"source_charter_request_ids": [self.request_id]})))
        db.session.commit()
        self.assertEqual(self.delete().status_code, 409)

    def test_pending_request_with_operational_checklist_cannot_be_deleted(self):
        db.session.add(CharterChecklistItem(charter_request_id=self.request_id, item_type="Transport",
                                           service_date="2030-01-01", location="WAG"))
        db.session.commit()
        self.assertEqual(self.delete().status_code, 409)
        self.assertEqual(CharterChecklistItem.query.count(), 1)

    def test_delete_requires_csrf_and_charter_access_and_is_post_only(self):
        self.assertEqual(self.client.get(self.url).status_code, 405)
        self.assertEqual(self.client.post(self.url).status_code, 403)
        self.user.permissions_json = "[]"
        db.session.commit()
        self.assertEqual(self.delete().status_code, 403)
        self.assertIsNotNone(db.session.get(CharterRequest, self.request_id))

    def test_edited_pending_request_can_still_be_deleted_before_first_approval(self):
        self.row.change_history_json = json.dumps([{"state": "pending", "baseline": {"status": "Pending approval"}}])
        db.session.commit()
        self.assertEqual(self.delete().status_code, 302)
        self.assertIsNone(db.session.get(CharterRequest, self.request_id))
