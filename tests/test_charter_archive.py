import json
import unittest
import importlib.util
from pathlib import Path
from datetime import date
from unittest.mock import patch

from app import create_app, db
from app.config import Config
from app.models import AppUser, CharterRequest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine, text, inspect


class CharterArchiveTest(unittest.TestCase):
    def setUp(self):
        Config.SQLALCHEMY_DATABASE_URI = "sqlite:///:memory:"
        self.app = create_app()
        self.app.config.update(TESTING=True)
        self.ctx = self.app.app_context()
        self.ctx.push()
        db.create_all()
        self.client = self.app.test_client()
        self.user = AppUser(email="ops@example.test", password_hash="unused", is_active=True,
                            permissions_json=json.dumps(["operations"]))
        db.session.add(self.user)
        db.session.commit()
        with self.client.session_transaction() as session:
            session["apg_user_id"] = self.user.id
            session["apg_csrf_token"] = "test-csrf"
        self.today = patch("app.views._nz_today", return_value=date(2026, 10, 19))
        self.today.start()

    def tearDown(self):
        self.today.stop()
        db.session.remove()
        db.drop_all()
        self.ctx.pop()

    def charter(self, dates, status="Pushed to Envision"):
        row = CharterRequest(reference="ARCHIVE-TEST", title="Archive test", status=status,
                             decision_by="Approver", sectors_json=json.dumps([
                                 {"date": day, "dep": "AKL", "arr": "WAG", "std": "0900",
                                  "sta": "1000", "aircraft_type": "SF34", "tail": "ZK-CIF",
                                  "envision_flight_id": str(index + 1)} for index, day in enumerate(dates)]))
        db.session.add(row)
        db.session.commit()
        return row

    def archive(self, row, **data):
        return self.client.post(f"/ops/charter-requests/{row.id}/archive",
                                data={"csrf_token": "test-csrf", **data})

    def test_archive_and_restore_keep_flights_and_approval_history(self):
        row = self.charter(["2026-10-17", "2026-10-18"])
        original_sectors = row.sectors_json
        response = self.archive(row)
        self.assertEqual(response.status_code, 302)
        self.assertIsNotNone(row.archived_at)
        self.assertEqual(row.archived_by, self.user.email)
        self.assertEqual(row.status, "Pushed to Envision")
        self.assertEqual(row.decision_by, "Approver")
        self.assertEqual(row.sectors_json, original_sectors)
        approved = self.client.get("/ops/charter-requests?tab=approved")
        archived = self.client.get("/ops/charter-requests?tab=archived")
        self.assertEqual(archived.status_code, 200)
        self.assertNotIn(b"ARCHIVE-TEST", approved.data)
        self.assertIn(b"ARCHIVE-TEST", archived.data)
        self.assertIn(b">Restore</button>", archived.data)
        self.assertNotIn(b">Replan tail</a>", archived.data)
        self.assertEqual(self.client.post(f"/ops/charter-requests/{row.id}", data={
            "csrf_token": "test-csrf", "action": "approve"}).status_code, 409)
        self.archive(row, action="restore")
        self.assertIsNone(row.archived_at)
        self.assertEqual(row.sectors_json, original_sectors)
        self.assertIn(b"ARCHIVE-TEST", self.client.get("/ops/charter-requests?tab=approved").data)

    def test_today_future_missing_and_mixed_dates_cannot_be_archived(self):
        for dates in (["2026-10-19"], ["2026-10-20"], ["2026-10-18", "2026-10-20"],
                      ["2026-10-18", ""], ["invalid"], []):
            with self.subTest(dates=dates):
                row = self.charter(dates)
                self.archive(row)
                self.assertIsNone(row.archived_at)
        row = self.charter(["2026-10-18"], status="Pending approval")
        self.archive(row)
        self.assertIsNone(row.archived_at)

    def test_archive_requires_operations_permission_and_csrf(self):
        row = self.charter(["2026-10-18"])
        url = f"/ops/charter-requests/{row.id}/archive"
        self.assertEqual(self.client.post(url).status_code, 403)
        self.user.permissions_json = json.dumps(["charter_requests"])
        db.session.commit()
        self.assertEqual(self.archive(row).status_code, 403)
        self.assertIsNone(row.archived_at)

    def test_archived_approved_requests_are_excluded_from_envision_sync(self):
        row = self.charter(["2026-10-18"], status="Approved")
        self.archive(row)
        with patch("app.views.envision_authenticate") as envision_auth:
            response = self.client.post("/ops/charter-requests/sync-envision", data={"csrf_token": "test-csrf"})
        self.assertEqual(response.status_code, 302)
        envision_auth.assert_not_called()


class CharterArchiveMigrationTest(unittest.TestCase):
    def test_migration_preserves_existing_request_and_is_reversible(self):
        path = Path(__file__).resolve().parents[1] / "migrations/versions/12a3b4c5d6e7_add_charter_request_archive.py"
        spec = importlib.util.spec_from_file_location("archive_migration", path)
        migration = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(migration)
        engine = create_engine("sqlite:///:memory:")
        with engine.begin() as connection:
            connection.execute(text("CREATE TABLE charter_requests (id INTEGER PRIMARY KEY, status VARCHAR(24))"))
            connection.execute(text("INSERT INTO charter_requests VALUES (12, 'Pushed to Envision')"))
            with Operations.context(MigrationContext.configure(connection)):
                migration.upgrade()
                row = connection.execute(text("SELECT status, archived_at, archived_by FROM charter_requests WHERE id = 12")).one()
                self.assertEqual(tuple(row), ("Pushed to Envision", None, None))
                migration.downgrade()
            self.assertEqual([column["name"] for column in inspect(connection).get_columns("charter_requests")], ["id", "status"])
        engine.dispose()
