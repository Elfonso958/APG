import json
import os
from datetime import date, datetime, timezone
from typing import Any

from flask import current_app

from . import db
from .envision_otp_client import (
    HistoricalCancellation, PASSENGER_COUNTS, _sum_numbers, cached_fleet_evidence, flatten_otp_flight, otp_reporting_fields,
)
from .models import EnvisionOtpFlightCache
from .otp_confirmations import MANUAL, confirmation, confirmations


def parse_otp_cache_date(value: str | None, fallback: str) -> date:
    raw = str(value or fallback).strip()
    if "T" in raw:
        raw = raw.split("T", 1)[0]
    return date.fromisoformat(raw)


def _parse_dt(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    try:
        dt = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def infer_otp_flight_date(row: dict[str, Any]) -> date | None:
    for key in ("departureScheduled", "departureActual", "arrivalScheduled", "arrivalActual", "flightDate", "date"):
        dt = _parse_dt(row.get(key))
        if dt:
            return dt.date()
    return None


def infer_otp_departure_scheduled(row: dict[str, Any]) -> datetime | None:
    return _parse_dt(row.get("departureScheduled"))


def infer_otp_reg(row: dict[str, Any]) -> str | None:
    for key in ("flightRegistrationDescription", "aircraftRegistration", "registration", "reg"):
        value = str(row.get(key) or "").strip().upper()
        if value:
            return value if len(value) <= 16 else None
    return None


def otp_assignment_history(ids):
    """Read only candidate IDs. Release the connection before network enrichment."""
    table = EnvisionOtpFlightCache.__table__
    result = {}
    with db.engine.connect() as conn:
        for offset in range(0, len(ids), 500):
            query = db.select(table.c.envision_flight_id, table.c.row_json).where(
                table.c.envision_flight_id.in_(ids[offset:offset + 500])
            )
            for key, raw in conn.execute(query):
                try:
                    row = json.loads(raw)
                except (ValueError, TypeError):
                    continue
                if isinstance(row, dict) and str(row.get("id")) == key:
                    result[key] = row
    return result


REPORT_INPUTS = {
    "flightStatusId", "flightStatusDescription", "flightRegistrationId",
    "flightRegistrationDescription", "originalRegistration", "registrationDisplay",
    "abortCancelCodeId", "abortCancelCodeDescription", "isCancelled", "cancelled",
    "Cancelled", "cancellationReason",
}


def merge_otp_row(old, incoming, *, reporting_only=False):
    """Apply only source-backed values; never treat flattened defaults as clears."""
    keys = set(getattr(incoming, "supplied", incoming))
    if isinstance(incoming, HistoricalCancellation):
        if old != incoming.prior:
            raise ValueError("Historical OTP evidence changed; re-read before updating.")
        reporting_only = True
    elif reporting_only:
        keys &= REPORT_INPUTS
    row = dict(old)
    if "flightRegistrationId" in keys and incoming.get("flightRegistrationId") is not None:
        row.pop("originalRegistrationId", None)
    manual = incoming.get("cancellationSource") == MANUAL and confirmation(incoming)
    if manual:
        # A previously cached derived false is expected for Planning. Never
        # override independent evidence of a different flight or actual operation.
        prior = {**incoming, **old}
        prior.pop("Cancelled", None)
        if not confirmation(prior):
            raise ValueError("Existing flight conflicts with manual OTP confirmation.")
    if old.get("cancellationSource") == MANUAL and not manual:
        for key in ("originalRegistration", "registrationDisplay", "Cancelled", "cancellationSource",
                    "cancellationReason", "reportingStatus"):
            row.pop(key, None)
    if manual or cached_fleet_evidence(incoming):
        row.pop("_otpWithheld", None)
    row.update({k: incoming[k] for k in keys if k in incoming})
    if reporting_only and old.get("cancellationSource") == MANUAL and not manual:
        # A formerly unassigned flight now verified by the regular join needs
        # directory evidence on read; don't replace unrelated operational data.
        for key in ("aircraftStatus", "aircraftStatusId", "aircraftOperator"):
            if key in incoming:
                row[key] = incoming[key]
    if not reporting_only:
        # Never pair a new employee ID with stale details after a failed lookup.
        for role in ("Captain", "First Officer"):
            fields = {role, f"{role} Employee Id", f"{role} Employee No"}
            identity = f"{role} Employee Id"
            if (identity in keys and old.get(identity) is not None and row[identity] != old[identity]
                    and any(k not in keys and old.get(k) is not None for k in fields)):
                for field in fields:
                    if field in old:
                        row[field] = old[field]
                    else:
                        row.pop(field, None)
    if "flightRegistrationDescription" in keys:
        for key in ("originalRegistration", "registrationDisplay"):
            if key not in keys:
                row[key] = incoming["flightRegistrationDescription"]
    if "abortCancelCodeDescription" in keys and "cancellationReason" not in keys:
        row.pop("cancellationReason", None)
    if keys & {"flightStatusDescription", "flightRegistrationDescription", "registrationDisplay",
               "isCancelled", "cancelled", "Cancelled"}:
        # Do not feed a prior derived true back into a fresh status/assignment.
        for key in ("Cancelled", "reportingStatus", "cancellationSource"):
            row.pop(key, None)
        if "Cancelled" in keys and ("reportingStatus" not in incoming or incoming.get("cancellationSource") == "legacy:Cancelled"):
            row["Cancelled"] = incoming["Cancelled"]
    if manual:
        row["cancellationSource"] = MANUAL
        if not confirmation(row):
            raise ValueError("Cached operational evidence conflicts with manual OTP confirmation.")
    row.update(otp_reporting_fields(row))
    if reporting_only:
        return row
    derived = flatten_otp_flight(row, {})
    for inputs, outputs in (
        ({"departurePlaceDescription", "arrivalPlaceDescription"}, ("Route",)),
        ({"departureActual", "departureScheduled"}, ("Departure Delay Minutes", "Departure OTP")),
        ({"arrivalActual", "arrivalScheduled"}, ("Arrival Delay Minutes", "Arrival OTP")),
        ({"divertedPlaceDescription", "divertedReason"}, ("Diverted",)),
    ):
        if inputs & keys and inputs <= row.keys():
            for out in outputs:
                row[out] = derived[out]
    if keys.intersection(PASSENGER_COUNTS) and all(k in row for k in PASSENGER_COUNTS):
        row["Passenger Actual Total"] = _sum_numbers([row[k] for k in PASSENGER_COUNTS])
    return row


def stale_confirmations(withheld_ids):
    """Only explicit contrary observations, never absence from a source window."""
    keys = set(map(str, withheld_ids)) & confirmations().keys()
    if not keys:
        return []
    stale = []
    for item in EnvisionOtpFlightCache.query.filter(EnvisionOtpFlightCache.envision_flight_id.in_(keys)):
        row = json.loads(item.row_json)
        if row.get("cancellationSource") == MANUAL and not row.get("_otpWithheld"):
            stale.append((item, row))
    return stale


def upsert_otp_cache_rows(rows: list[dict[str, Any]], *, reporting_only=False, withheld_ids=()) -> dict[str, int]:
    now = datetime.utcnow()
    created = 0
    updated = 0
    skipped = 0

    unique = {}
    for row in rows:
        flight_id = str(row.get("id") or "").strip()
        if not flight_id:
            skipped += 1
            continue

        if flight_id in unique and unique[flight_id] != row:
            raise ValueError("Conflicting OTP rows for one cache ID.")
        unique[flight_id] = row

    for flight_id, row in unique.items():
        cached = EnvisionOtpFlightCache.query.filter_by(envision_flight_id=flight_id).first()
        if cached is None:
            if isinstance(row, HistoricalCancellation):
                raise ValueError("Historical OTP assignment no longer exists.")
            cached = EnvisionOtpFlightCache(
                envision_flight_id=flight_id,
                created_at=now,
            )
            db.session.add(cached)
            created += 1
        else:
            old = json.loads(cached.row_json)
            if str(old.get("id")) != flight_id:
                raise ValueError("Cache identity mismatch.")
            row = merge_otp_row(old, row, reporting_only=reporting_only)
            updated += 1

        row = {**row, **otp_reporting_fields(row)}
        cached.flight_date = infer_otp_flight_date(row)
        cached.departure_scheduled = infer_otp_departure_scheduled(row)
        cached.reg = infer_otp_reg(row)
        cached.row_json = json.dumps(row, ensure_ascii=False, default=str)
        cached.updated_at = now

    for item, row in stale_confirmations(withheld_ids):
        row["_otpWithheld"] = True
        item.row_json = json.dumps(row, ensure_ascii=False)
        item.updated_at = now
        updated += 1
    db.session.commit()
    return {"created": created, "updated": updated, "skipped": skipped}


def get_cached_otp_rows(date_from: date, date_to: date) -> list[dict[str, Any]]:
    query = (
        EnvisionOtpFlightCache.query
        .filter(EnvisionOtpFlightCache.flight_date >= date_from)
        .filter(EnvisionOtpFlightCache.flight_date <= date_to)
        .order_by(EnvisionOtpFlightCache.departure_scheduled.asc(), EnvisionOtpFlightCache.id.asc())
    )

    tenant = current_app.config.get("ENVISION_TENANT") or os.getenv("ENVISION_TENANT")
    rows: list[dict[str, Any]] = []
    for cached in query.all():
        try:
            row = json.loads(cached.row_json or "{}")
            if not isinstance(row, dict) or str(row.get("id")) != cached.envision_flight_id:
                continue
            if row.get("cancellationSource") == MANUAL and not confirmation(row, tenant):
                continue
            if cached_fleet_evidence(row):
                row.pop("_otpWithheld", None)
                rows.append({**row, **otp_reporting_fields(row)})
        except json.JSONDecodeError:
            continue
    return rows

