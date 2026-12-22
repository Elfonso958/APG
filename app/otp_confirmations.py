"""Air Chathams cached reporting only. No network, database or application setup."""
import json
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path


@lru_cache(maxsize=1)
def confirmations():
    items = json.loads(Path(__file__).with_suffix(".json").read_text(encoding="utf-8"))
    entries = {str(item["id"]): item for item in items}
    if len(entries) != len(items) or any(item["operator"] != "Air Chathams" for item in items):
        raise ValueError("Duplicate or out-of-scope OTP confirmation.")
    return entries


MANUAL = "manualEnvisionConfirmation"
ACTUALS = ("departureActual", "departureTakeOff", "arrivalLanded", "arrivalActual")
FLEET = {"air chathams", "air chathams ltd", "air chathams limited"}


def operator_name(value):
    return " ".join(str(value or "").casefold().split())


def foreign_operator(row):
    return any(operator_name(row.get(k)) not in FLEET | {""}
               for k in ("operator", "aircraftOperator", "flightOperator", "operatorDescription"))


def _utc(value):
    # Envision /Flights supplies offset-free UTC; never use host local time.
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def confirmation(row, tenant=None):
    item = confirmations().get(str(row.get("id")))
    if not item or foreign_operator(row) or (tenant and operator_name(tenant) not in FLEET):
        return None
    if any(row.get(k) not in (None, "") for k in ACTUALS):
        return None
    if any(row.get(k) is False for k in ("cancelled", "isCancelled", "Cancelled")):
        return None
    # Only the exact, unassigned source shapes. A new assignment must go
    # through the normal directory join, never through this exception.
    if any(key not in row or row[key] is not None for key in
           ("flightRegistrationId", "flightRegistrationDescription")):
        return None
    if any(row.get(k) not in (None, "") for k in
           ("registrationId", "regId", "aircraftRegistrationId", "aircraftRegistration", "registration", "reg")):
        return None
    for key, expected in (
        ("flightNumberDescription", "flight"), ("departurePlaceDescription", "from"),
        ("arrivalPlaceDescription", "to"), ("flightStatusDescription", "status"),
        ("flightStatusId", "statusId"),
    ):
        if row.get(key) != item[expected]:
            return None
    for key, expected in (("departureScheduled", "departureUTC"), ("arrivalScheduled", "arrivalUTC")):
        stamp = _utc(row.get(key))
        if stamp is None or stamp != _utc(item[expected]):
            return None
    if row.get("originalRegistration") not in (None, item["registration"]):
        return None
    if row.get("registrationDisplay") not in (None, item["display"]):
        return None
    return item
