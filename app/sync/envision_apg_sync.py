import os
import sys
import json
import logging
import re
from flask import current_app
from ..models import AppConfig
from .. import db
from requests import HTTPError
from datetime import datetime, date, time, timedelta, timezone
try:
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
except Exception:
    ZoneInfo = None
    ZoneInfoNotFoundError = Exception  # type: ignore
from typing import Any, Dict, List, Optional, Union
from dotenv import load_dotenv
from zoneinfo import ZoneInfo  # Python 3.9+
import time
import signal
import argparse

import hashlib
import base64
import threading
from html.parser import HTMLParser
from urllib.parse import urlparse
CACHE_FILE = os.getenv("SYNC_CACHE_FILE", ".apg_sync_cache.json")

# Optional lightweight popup UI
try:
    import tkinter as _tk
    from tkinter import messagebox as _mb
    _HAS_TK = True
except Exception:
    _HAS_TK = False

LOCAL_TZ = ZoneInfo(os.getenv("LOCAL_TZ", "Pacific/Auckland"))

SYNC_EVENTS: list[dict] = []
from contextvars import ContextVar
_SYNC_EVENT_CALLBACK = ContextVar("sync_event_callback", default=None)
_SYNC_EVENT_LIST = ContextVar("sync_event_list", default=None)
_SYNC_PROGRESS_CALLBACK = ContextVar("sync_progress_callback", default=None)

def _sync_progress(message):
    callback = _SYNC_PROGRESS_CALLBACK.get()
    if callback:
        callback(message)


load_dotenv()

import requests

# ===========================
# Configuration (use env vars)
# ===========================

# Envision
ENVISION_BASE_PROD = os.getenv("ENVISION_BASE", "https://<envision-host>/v1").strip()
ENVISION_BASE_TEST = os.getenv("ENVISION_TEST", "").strip()
ENVISION_ENV = (os.getenv("ENVISION_ENV") or "").strip().lower()
ENVISION_USE_TEST = (os.getenv("ENVISION_USE_TEST") or "").strip().lower() in {"1", "true", "yes", "on"}

# Default runtime target is always ENVISION_BASE from .env.
# TEST is only used when explicitly selected in-session or via ENVISION_USE_TEST.
if ENVISION_USE_TEST:
    ENVISION_BASE = ENVISION_BASE_TEST or ENVISION_BASE_PROD
    ENVISION_ACTIVE_NAME = "TEST" if ENVISION_BASE_TEST else "BASE"
else:
    ENVISION_BASE = ENVISION_BASE_PROD
    ENVISION_ACTIVE_NAME = "BASE"

_env_host = ""
try:
    _env_host = (urlparse(ENVISION_BASE).netloc or "").strip()
except Exception:
    _env_host = ""
ENVISION_ACTIVE_HOST = _env_host or ENVISION_BASE

ENVISION_USER = os.getenv("ENVISION_USER", "")   # e.g. "OJB"
ENVISION_PASS = os.getenv("ENVISION_PASS", "")   # e.g. "********"


def _canonical_envision_env(env_name: str | None) -> str:
    raw = (env_name or "").strip().lower()
    if raw in {"test", "uat", "staging"}:
        return "test"
    return "base"


def set_envision_environment(env_name: str | None) -> dict:
    """
    Switch Envision runtime target between BASE and TEST for subsequent calls.
    """
    global ENVISION_BASE, ENVISION_ACTIVE_NAME, ENVISION_ACTIVE_HOST

    chosen = _canonical_envision_env(env_name)
    if chosen == "test":
        if not ENVISION_BASE_TEST:
            raise RuntimeError("ENVISION_TEST is not configured.")
        ENVISION_BASE = ENVISION_BASE_TEST
        ENVISION_ACTIVE_NAME = "TEST"
    else:
        ENVISION_BASE = ENVISION_BASE_PROD
        ENVISION_ACTIVE_NAME = "BASE"

    try:
        host = (urlparse(ENVISION_BASE).netloc or "").strip()
    except Exception:
        host = ""
    ENVISION_ACTIVE_HOST = host or ENVISION_BASE
    _EMP_CACHE.clear()
    _CREW_POS_CACHE.clear()
    _CREW_POS_RECENCY_CACHE.clear()
    _FLIGHT_RECENCY_CACHE.clear()
    _PIC_POS_IDS.clear()
    _PILOT_POS_IDS.clear()
    _MISSING_EMPLOYEE_IDS.clear()
    _PLACES_CACHE.update({"ts": 0.0, "items": []})
    _EMPLOYEE_LIST_CACHE.update({"ts": 0.0, "items": []})
    _EMPLOYEE_QUAL_CACHE.update({"ts": 0.0, "items": []})
    _EMPLOYEE_SKILL_CACHE.update({"ts": 0.0, "items": []})
    _NOTE_TYPES_CACHE.update({"ts": 0.0, "items": []})
    _CANCEL_CODES_CACHE.update({"ts": 0.0, "items": []})
    _REGISTRATIONS_CACHE.update({"ts": 0.0, "items": []})
    return get_envision_environment()


def get_envision_environment() -> dict:
    return {
        "key": _canonical_envision_env("test" if ENVISION_ACTIVE_NAME == "TEST" else "base"),
        "name": ENVISION_ACTIVE_NAME,
        "host": ENVISION_ACTIVE_HOST,
        "base": ENVISION_BASE,
        "test_available": bool(ENVISION_BASE_TEST),
    }

# APG (RocketRoute / FlightPlan API)
APG_BASE = os.getenv("APG_BASE", "https://fly.rocketroute.com/api")
APG_APP_KEY = os.getenv("APG_APP_KEY", "")             # Provisioned by APG
APG_API_VERSION = os.getenv("APG_API_VERSION", "1.18") # Must be sent on each call
APG_EMAIL = os.getenv("APG_EMAIL", "")                 # API user email (from APG)
APG_PASSWORD = os.getenv("APG_PASSWORD", "")           # API user password (from APG)

# Sync window
WINDOW_PAST_HOURS = int(os.getenv("WINDOW_PAST_HOURS", "24"))
WINDOW_FUTURE_HOURS = int(os.getenv("WINDOW_FUTURE_HOURS", "48"))

# Envision pagination
ENVISION_PAGE_LIMIT = int(os.getenv("ENVISION_PAGE_LIMIT", "100"))

# Registration â†’ APG aircraft_id mapping (populate for your fleet)
REG_TO_APG_AIRCRAFT_ID = {
    # "ZK-CIZ": 137997,
}

# Optional overrides from .env (comma-separated IDs). If unset we auto-discover from /Crews/Positions.
ENV_PIC_POS_OVRD = os.getenv("ENVISION_PIC_POSITION_IDS", "").strip()
ENV_PILOT_POS_OVRD = os.getenv("ENVISION_PILOT_POSITION_IDS", "").strip()

# Defaults if not provided by Envision (tune to your ops)
DEFAULT_RULES = os.getenv("DEFAULT_RULES", "I")      # I (IFR) / V (VFR)
DEFAULT_FTYPE = os.getenv("DEFAULT_FTYPE", "S")      # S=Scheduled, G=General, etc.
DEFAULT_ROUTE = os.getenv("DEFAULT_ROUTE", "DCT")    # Put real routing if available
DEFAULT_FL    = os.getenv("DEFAULT_FL", "300")       # FL as string, e.g. "300"

# --- PIC resolution caches (add near other globals) ---
_EMP_CACHE: dict[int, dict] = {}
_CREW_POS_CACHE: list[dict] = []
_CREW_POS_RECENCY_CACHE: list[dict] = []
_FLIGHT_RECENCY_CACHE: list[dict] = []
_PIC_POS_IDS: set[int] = set()
_PILOT_POS_IDS: set[int] = set()
_MISSING_EMPLOYEE_IDS: set[int] = set()
_PLACES_CACHE: dict[str, Any] = {"ts": 0.0, "items": []}
_EMPLOYEE_LIST_CACHE: dict[str, Any] = {"ts": 0.0, "items": []}
_EMPLOYEE_QUAL_CACHE: dict[str, Any] = {"ts": 0.0, "items": []}
_EMPLOYEE_SKILL_CACHE: dict[str, Any] = {"ts": 0.0, "items": []}
_NOTE_TYPES_CACHE: dict[str, Any] = {"ts": 0.0, "items": []}
_CANCEL_CODES_CACHE: dict[str, Any] = {"ts": 0.0, "items": []}
_REGISTRATIONS_CACHE: dict[str, Any] = {"ts": 0.0, "items": []}

# IATA -> ICAO mapping (extend as needed)
IATA_TO_ICAO = {
    "AKL": "NZAA",  # Auckland
    "WLG": "NZWN",  # Wellington
    "CHC": "NZCH",  # Christchurch
    "ZQN": "NZQN",  # Queenstown
    "DUD": "NZDN",  # Dunedin
    "NSN": "NZNS",  # Nelson
    "NPL": "NZNP",  # New Plymouth
    "TRG": "NZTG",  # Tauranga
    "NPE": "NZNR",  # Napier / Hawke's Bay
    "ROT": "NZRO",  # Rotorua
    "PMR": "NZPM",  # Palmerston North
    "HLZ": "NZHN",  # Hamilton
    "IVC": "NZNV",  # Invercargill
    "GIS": "NZGS",  # Gisborne
    "BHE": "NZWB",  # Blenheim / Woodbourne
    "TUO": "NZAP",  # Taupo
    "WRE": "NZWR",  # Whangarei
    "OAM": "NZOU",  # Oamaru

    # Regionals / Smaller Commercial Airports
    "PPQ": "NZPP",  # Paraparaumu
    "WHK": "NZWK",  # Whakatane
    "WAG": "NZWU",  # Whanganui
    "KAT": "NZKT",  # Kaitaia
    "KKE": "NZKK",  # Kerikeri / Bay of Islands
    "TIU": "NZTU",  # Timaru
    "HKK": "NZHK",  # Hokitika
    "PCN": "NZPN",  # Picton
    "MRO": "NZMS",  # Masterton
    "WSZ": "NZWS",  # Westport
    "GBZ": "NZGB",  # Great Barrier Island
    "TEU": "NZMO",  # Coromandel
    "ALR": "NZLX",  # Alexandra
    "WKA": "NZWF",  # Wanaka
    "MON": "NZGT",  # Mount Cook / Aoraki
    "ASG": "NZAS",  # Ashburton
    "AMZ": "NZAR",  # Ardmore


    # Chatham Islands
    "CHT": "NZCI",  # Chatham Islands Tuuta Airport

    # Tonga (corrected codes)
    "TBU": "NFTF",  # Fua'amotu International (Tongatapu)
    "VAV": "NFTV",  # Vava'u
    "HPA": "NFTL",  # Ha'apai (NOT "HAP")
    "NTT": "NFTP",  # Niuatoputapu
}
ICAO_TO_IATA = {icao: iata for iata, icao in IATA_TO_ICAO.items()}


# --- APG aircraft caches/indexes ---
_APG_AIRCRAFT_RAW: list[dict] = []
_APG_BY_REG: dict[str, list[dict]] = {}   # REG (no/with dash variants) -> list of APG aircraft rows
_ENVISION_AUTH_CACHE: dict[str, Any] = {"token": None, "refreshToken": None, "expires_at": 0.0, "cache_key": None}
_ENVISION_AUTH_LOCK = threading.Lock()

# Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)

##################
### APG HELPER ###
##################

def fetch_envision_crew_for_apg(envision_flight_id: int, include_available_employees: bool = True):
    """
    Fetch operating crew from Envision for a given flight and normalise into:
        {
            "position": "PIC" | "FO" | "FA" | <raw description>,
            "name": "LAST FIRST",
            "employee_id": 1234,
            "position_id": 71,
            "is_operating": True,
        }
    """
    env_auth = envision_authenticate()
    env_token = env_auth["token"]

    # Build / cache PIC + pilot position ID sets
    pic_pos_ids, pilot_pos_ids = build_pic_pilot_position_sets(env_token)
    crew_positions = envision_get_crew_positions(env_token) or []
    crew_position_by_id = {
        int(row.get("id") or 0): row
        for row in crew_positions
        if int(row.get("id") or 0) > 0
    }
    crew_pos_recencies = envision_get_crew_position_recencies(env_token) or []
    flight_recencies = envision_get_flight_recencies(env_token) or []
    recency_def_by_id = {
        int(row.get("id") or 0): row
        for row in flight_recencies
        if int(row.get("id") or 0) > 0
    }
    recency_ids_by_position: dict[int, set[int]] = {}
    for row in crew_pos_recencies:
        try:
            pos_id = int(row.get("crewPositionId") or 0)
            recency_id = int(row.get("recencyId") or 0)
        except (TypeError, ValueError):
            continue
        if pos_id <= 0 or recency_id <= 0:
            continue
        recency_ids_by_position.setdefault(pos_id, set()).add(recency_id)

    # Raw crew from /Flights/{flightId}/Crew
    crew_raw = envision_get_flight_crew(env_token, envision_flight_id)

    def _normalise_crew_member(c: dict, is_operating: bool) -> dict:
        emp_id = c.get("employeeId")
        pos_id = c.get("positionId") or c.get("crewPositionId")
        try:
            pos_id_int = int(pos_id or 0)
        except (TypeError, ValueError):
            pos_id_int = 0
        crew_row_id = int(c.get("id") or 0)
        available_employees = []

        # --- Look up employee to get proper names ---
        emp: dict = {}
        if emp_id and int(emp_id) not in _MISSING_EMPLOYEE_IDS:
            try:
                emp = envision_get_employee(env_token, emp_id)
            except HTTPError as e:
                # 400 "Sequence contains no elements." -> missing employee in Envision
                if e.response is not None and e.response.status_code == 400:
                    _MISSING_EMPLOYEE_IDS.add(int(emp_id))
                    logging.warning(
                        "fetch_envision_crew_for_apg: employee %s not found (400). "
                        "Skipping name enrichment for this crew member.",
                        emp_id,
                    )
                    emp = {}
                else:
                    logging.exception(
                        "fetch_envision_crew_for_apg: HTTP error for employee %s",
                        emp_id,
                    )
                    emp = {}
            except Exception:
                # Don't break the whole crew fetch if one lookup fails
                logging.exception(
                    "fetch_envision_crew_for_apg: non-HTTP error for employee %s",
                    emp_id,
                )
                emp = {}

        should_fetch_available = crew_row_id > 0 and (
            include_available_employees
            or not emp
            or not (
                str(c.get("firstName") or c.get("givenName") or "").strip()
                or str(c.get("lastName") or c.get("familyName") or c.get("surname") or "").strip()
            )
        )
        if should_fetch_available:
            try:
                available_employees = envision_get_flight_crew_employees(env_token, envision_flight_id, crew_row_id)
            except Exception:
                logging.exception(
                    "fetch_envision_crew_for_apg: failed to load available employees for flight %s crew %s",
                    envision_flight_id, crew_row_id,
                )
                available_employees = []

        try:
            assigned_emp_id = int(emp_id or 0)
        except (TypeError, ValueError):
            assigned_emp_id = 0
        assigned_employee = next(
            (row for row in available_employees if int(row.get("id") or 0) == assigned_emp_id),
            {},
        ) if assigned_emp_id > 0 else {}

        # Prefer employee record names, fall back to crew record
        first = (
            emp.get("firstName")
            or emp.get("givenName")
            or assigned_employee.get("firstName")
            or c.get("firstName")
            or c.get("givenName")
            or ""
        ).strip()

        last = (
            emp.get("lastName")
            or emp.get("familyName")
            or emp.get("surname")
            or assigned_employee.get("surname")
            or c.get("lastName")
            or c.get("familyName")
            or c.get("surname")
            or ""
        ).strip()

        # Start with whatever Envision gives us for position text
        pos_desc = (
            c.get("crewPositionDescription")
            or c.get("positionCode")
            or ""
        ).strip()

        # Derive a clean position label from the position id first. Envision can
        # return labels like CPT, but the rest of this app treats captain as PIC.
        if pos_id_int in pic_pos_ids:
            pos_desc = "PIC"
        elif not pos_desc:
            if pos_id_int in pilot_pos_ids:
                pos_desc = "FO"
            else:
                pos_desc = "FA"

        if not is_operating:
            pos_desc = f"{pos_desc} (non-op)" if pos_desc else "Non-op"

        position_meta = crew_position_by_id.get(pos_id_int) or {}
        allowed_recency_ids = recency_ids_by_position.get(pos_id_int, set())
        recencies = []
        for rec in (c.get("recencies") or []):
            try:
                recency_id = int(rec.get("recencyId") or 0)
            except (TypeError, ValueError):
                recency_id = 0
            meta = recency_def_by_id.get(recency_id) or {}
            recencies.append({
                "id": rec.get("id"),
                "recency_id": recency_id or None,
                "name": meta.get("recency") or f"Recency {recency_id}",
                "value": rec.get("value"),
                "approach_type_id": rec.get("approachTypeId"),
                "is_boolean": bool(meta.get("isBoolean")),
                "is_numeric": bool(meta.get("isNumeric")),
                "is_time": bool(meta.get("isTime")),
                "is_landing": bool(meta.get("isLanding")),
            })

        ir_candidates = [
            r for r in recencies
            if re.search(r"\bIR\b|instrument", str(r.get("name") or ""), flags=re.IGNORECASE)
        ]
        if not ir_candidates:
            for recency_id in sorted(allowed_recency_ids):
                meta = recency_def_by_id.get(recency_id) or {}
                name = str(meta.get("recency") or "")
                if not re.search(r"\bIR\b|instrument", name, flags=re.IGNORECASE):
                    continue
                ir_candidates.append({
                    "id": None,
                    "recency_id": recency_id,
                    "name": name or f"Recency {recency_id}",
                    "value": None,
                    "approach_type_id": None,
                    "is_boolean": bool(meta.get("isBoolean")),
                    "is_numeric": bool(meta.get("isNumeric")),
                    "is_time": bool(meta.get("isTime")),
                    "is_landing": bool(meta.get("isLanding")),
                })
        ir_recency = ir_candidates[0] if ir_candidates else None

        employee_no = (emp.get("employeeNo") or "").strip().upper() or None
        if not employee_no:
            employee_no = (
                str(
                    assigned_employee.get("employeeNo")
                    or assigned_employee.get("employeeCode")
                    or c.get("employeeNo")
                    or c.get("employeeCode")
                    or c.get("employeeUsername")
                    or ""
                ).strip().upper() or None
            )
        if not first and not last:
            display_name = (
                str(
                    assigned_employee.get("employeeName")
                    or assigned_employee.get("displayName")
                    or c.get("employeeName")
                    or c.get("displayName")
                    or c.get("crewMemberName")
                    or ""
                ).strip()
            )
            if display_name:
                parts = display_name.split()
                if len(parts) == 1:
                    last = parts[0]
                elif len(parts) >= 2:
                    first = " ".join(parts[:-1])
                    last = parts[-1]
        phone_value = (
            emp.get("mobilePhoneNumber")
            or emp.get("phoneNumber")
            or emp.get("officePhone")
            or emp.get("telephone")
            or None
        )

        return {
            "id": crew_row_id,
            "flight_id": envision_flight_id,
            "position": pos_desc,
            "name": f"{last.upper()} {first}".strip(),
            "employee_id": emp_id,
            "employee_no": employee_no,
            "phone": phone_value,
            "position_id": pos_id_int or None,
            "position_code": position_meta.get("crewPosition") or None,
            "position_description": position_meta.get("description") or None,
            "is_operating": is_operating,
            "is_pilot": pos_id_int in pilot_pos_ids,
            "is_pilot_flying": bool(c.get("isPilotFlying")),
            "is_complete": bool(c.get("isComplete")),
            "display_order": c.get("displayOrder"),
            "recencies": recencies,
            "ir_recency": ir_recency,
            "available_employees": [
                {
                    "id": row.get("id"),
                    "name": f"{str(row.get('surname') or '').strip().upper()} {str(row.get('firstName') or '').strip()}".strip(),
                    "valid_skill": bool(row.get("validSkill")),
                }
                for row in available_employees if row.get("id")
            ],
        }

    operating: list[dict] = []
    non_operating: list[dict] = []

    for c in crew_raw:
        is_operating = bool(c.get("isOperating", True))
        if is_operating:
            operating.append(_normalise_crew_member(c, True))
        else:
            non_operating.append(_normalise_crew_member(c, False))

    # If no operating crew are returned, fall back to non-operating
    if not operating and non_operating:
        return non_operating

    return operating

# ===========================
# Helpers
# ===========================

def _fmt_local(dt: Optional[datetime]) -> Optional[str]:
    if not dt:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(_get_local_tz()).strftime("%d-%m-%y %H:%M")

def _get_local_tz():
    tzname = os.getenv("LOCAL_TZ", "Pacific/Auckland")
    if tzname == "New Zealand Standard Time":
        tzname = "Pacific/Auckland"
    if ZoneInfo:
        try:
            return ZoneInfo(tzname)
        except ZoneInfoNotFoundError:
            pass
    try:
        from dateutil.tz import gettz
        tz = gettz(tzname)
        if tz:
            return tz
    except Exception:
        pass
    logging.warning("Time zone '%s' not found; falling back to UTC. Install 'tzdata' to fix.", tzname)
    return timezone.utc

LOCAL_TZ = _get_local_tz()

def _load_cache() -> dict:
    """Load idempotency cache from disk + DB. Returns an empty dict on any error."""
    cache: dict = {}
    # 1) File cache (legacy)
    try:
        with open(CACHE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, dict):
                cache.update(data)
    except FileNotFoundError:
        pass
    except Exception:
        logging.warning("Cache load failed; starting with empty cache.", exc_info=True)

    # 2) DB state (preferred if available)
    try:
        from app import db  # noqa: F401
        from app.models import SyncFlightState
        rows = SyncFlightState.query.all()
        for r in rows:
            entry = {}
            if r.core_json:
                try:
                    entry["core"] = json.loads(r.core_json)
                except Exception:
                    entry["core"] = None
            if r.fp:
                entry["fp"] = r.fp
            if r.apg_id is not None:
                entry["apg_id"] = r.apg_id
            if entry:
                cache[str(r.envision_flight_id)] = entry
    except Exception:
        # DB may be unavailable outside app context; ignore
        pass

    return cache

def _save_cache(cache: dict) -> None:
    """Atomically persist the cache to disk and DB."""
    try:
        tmp = CACHE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cache, f, ensure_ascii=False, indent=2, sort_keys=True)
        os.replace(tmp, CACHE_FILE)
    except Exception:
        logging.warning("Cache save failed; cache not updated on disk.", exc_info=True)

    # Persist to DB as well (best-effort)
    try:
        from app import db
        from app.models import SyncFlightState
        now = datetime.utcnow()
        # One read replaces a query for each cached flight. Only write rows
        # whose stored state actually changed.
        existing = {str(row.envision_flight_id): row for row in SyncFlightState.query.all()}
        for fid, entry in cache.items():
            if not isinstance(entry, dict) or not any(k in entry for k in ("core", "fp", "apg_id")):
                continue
            row = existing.get(str(fid))
            is_new = row is None
            if is_new:
                row = SyncFlightState(envision_flight_id=str(fid), created_at=now)
            core = entry.get("core")
            try:
                core_json = json.dumps(core, ensure_ascii=False) if core is not None else None
            except Exception:
                core_json = None
            changed = is_new
            if core is not None and row.core_json != core_json:
                row.core_json = core_json
                changed = True
            if entry.get("fp") is not None and row.fp != entry["fp"]:
                row.fp = entry["fp"]
                changed = True
            if entry.get("apg_id") is not None and row.apg_id != entry["apg_id"]:
                row.apg_id = entry["apg_id"]
                changed = True
            if changed:
                row.updated_at = now
                db.session.add(row)
        db.session.commit()
    except Exception:
        db.session.rollback()
        logging.warning("DB state save failed; continuing without DB cache.", exc_info=True)

def envision_get_crew_positions(token: str) -> list[dict]:
    """GET /v1/Crews/Positions (cached)."""
    global _CREW_POS_CACHE
    if _CREW_POS_CACHE:
        return _CREW_POS_CACHE
    headers = {"Authorization": f"Bearer {token}"}
    url = f"{ENVISION_BASE}/Crews/Positions"
    r = requests.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    data = r.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected /Crews/Positions response: {data}")
    _CREW_POS_CACHE = data
    return data


def envision_get_line_registrations(token: str) -> list[dict]:
    """
    GET /v1/Lines/Registrations
    Returns Envision line registration rows.
    """
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    url = f"{ENVISION_BASE.rstrip('/')}/Lines/Registrations"
    resp = requests.get(url, headers=headers, timeout=30)
    resp.raise_for_status()
    data = resp.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected /Lines/Registrations response: {data!r}")
    return data


def envision_get_lines(token: str) -> list[dict]:
    """Return Envision operational lines, including each line's default registration."""
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    url = f"{ENVISION_BASE.rstrip('/')}/Lines"
    resp = requests.get(url, headers=headers, timeout=30)
    resp.raise_for_status()
    data = resp.json() or []
    if isinstance(data, dict):
        data = data.get("items") or data.get("data") or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected /Lines response: {data!r}")
    return data


def envision_get_flight_types(token: str) -> list[dict]:
    """
    GET /v1/Flights/Types
    Returns Envision flight type rows.
    """
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    url = f"{ENVISION_BASE.rstrip('/')}/Flights/Types"
    resp = requests.get(url, headers=headers, timeout=30)
    resp.raise_for_status()
    data = resp.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected /Flights/Types response: {data!r}")
    return data


def _cached_lookup(cache: dict[str, Any], ttl_seconds: int) -> Optional[list[dict]]:
    items = cache.get("items")
    ts = float(cache.get("ts") or 0.0)
    if items and (time.time() - ts) <= ttl_seconds:
        return items if isinstance(items, list) else None
    return None


def _store_lookup(cache: dict[str, Any], items: list[dict]) -> list[dict]:
    cache["ts"] = time.time()
    cache["items"] = items
    return items


def _fetch_envision_list(token: str, path: str, ttl_cache: Optional[dict[str, Any]] = None, ttl_seconds: int = 0, params: Optional[dict] = None) -> list[dict]:
    if ttl_cache is not None:
        cached = _cached_lookup(ttl_cache, ttl_seconds)
        if cached is not None:
            return cached

    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    url = f"{ENVISION_BASE.rstrip('/')}/{path.lstrip('/')}"

    # Some Envision endpoints support limit/offset. Others appear to ignore offset and
    # keep returning the same first page, so we stop on repeated page signatures.
    page_size = ENVISION_PAGE_LIMIT
    offset = 0
    results: list[dict] = []
    seen_page_signatures: set[str] = set()

    while True:
        query = dict(params or {})
        query.setdefault("limit", page_size)
        query.setdefault("offset", offset)
        resp = requests.get(url, headers=headers, params=query, timeout=30)
        resp.raise_for_status()
        data = resp.json() or []
        if not isinstance(data, list):
            raise RuntimeError(f"Unexpected {path} response: {data!r}")

        page_signature = json.dumps(data, sort_keys=True, default=str)
        if page_signature in seen_page_signatures:
            logging.warning(
                "Envision list endpoint %s repeated page data at offset=%s; stopping pagination.",
                path,
                offset,
            )
            break
        seen_page_signatures.add(page_signature)

        results.extend(data)
        if len(data) < page_size:
            break
        offset += page_size

    if ttl_cache is not None:
        return _store_lookup(ttl_cache, results)
    return results


def envision_get_places(token: str, ttl_seconds: int = 3600) -> list[dict]:
    return _fetch_envision_list(token, "Places", ttl_cache=_PLACES_CACHE, ttl_seconds=ttl_seconds)


def envision_get_employees(token: str, employee_no: Optional[str] = None, ttl_seconds: int = 900) -> list[dict]:
    if not employee_no:
        return _fetch_envision_list(token, "Employees", ttl_cache=_EMPLOYEE_LIST_CACHE, ttl_seconds=ttl_seconds)
    return _fetch_envision_list(token, "Employees", params={"employeeNo": employee_no})


def envision_get_employee_qualifications(token: str, ttl_seconds: int = 900) -> list[dict]:
    return _fetch_envision_list(token, "Employees/Qualifications", ttl_cache=_EMPLOYEE_QUAL_CACHE, ttl_seconds=ttl_seconds)


def envision_get_employee_skills(token: str, ttl_seconds: int = 900) -> list[dict]:
    return _fetch_envision_list(token, "Employees/Skills", ttl_cache=_EMPLOYEE_SKILL_CACHE, ttl_seconds=ttl_seconds)


def envision_get_defect_statuses(token: str) -> list[dict]:
    """GET /v1/Defects/Statuses."""
    return _fetch_envision_list(token, "Defects/Statuses")


def envision_get_defects(
    token: str,
    defect_status_id: int | str,
    delta_datetime_utc: str | None = None,
) -> list[dict]:
    """GET /v1/Defects for one required defectStatusId."""
    params: dict[str, Any] = {"defectStatusId": int(defect_status_id)}
    if delta_datetime_utc:
        params["deltaDateTimeUtc"] = str(delta_datetime_utc)
    return _fetch_envision_list(token, "Defects", params=params)


def envision_get_registrations(
    token: str,
    registration: str | None = None,
    ttl_seconds: int = 900,
) -> list[dict]:
    """GET /v1/Registrations."""
    params = {"registration": registration} if registration else None
    ttl_cache = None if registration else _REGISTRATIONS_CACHE
    return _fetch_envision_list(
        token,
        "Registrations",
        ttl_cache=ttl_cache,
        ttl_seconds=ttl_seconds,
        params=params,
    )


def _normalise_aircraft_registration(value: Any) -> str:
    return re.sub(r"\s+", "", str(value or "").strip().upper())


def _is_active_envision_registration(row: dict) -> bool:
    status = _normalise_aircraft_registration(row.get("status"))
    status_id = str(row.get("statusId") or "").strip()
    return status == "ACTIVE" or status_id == "1"


def _friendly_aircraft_type(model: Any) -> str | None:
    raw = str(model or "").strip()
    if not raw:
        return None
    compact = re.sub(r"[\s_-]+", "", raw.upper())
    if compact.startswith("SF340") or "SAAB340" in compact:
        return "Saab 340"
    if compact.startswith("ATR72") or compact.startswith("ATR4272"):
        return "ATR72"
    if compact in {"DC3", "DOUGLASDC3"}:
        return "DC-3"
    if compact in {"CV580", "CONVAIRCV580"}:
        return "Convair 580"
    return raw


def _build_registration_lookups(registrations: list[dict]) -> tuple[dict[str, dict], dict[str, dict]]:
    by_id: dict[str, dict] = {}
    by_reg: dict[str, dict] = {}
    for row in registrations:
        reg_id = str(row.get("id") or "").strip()
        reg = _normalise_aircraft_registration(row.get("registration"))
        if reg_id:
            by_id[reg_id] = row
        if reg:
            by_reg[reg] = row
    return by_id, by_reg


def _find_defect_registration(defect: dict, by_id: dict[str, dict], by_reg: dict[str, dict]) -> dict | None:
    reg_id = str(defect.get("regId") or defect.get("registrationId") or "").strip()
    if reg_id and reg_id in by_id:
        return by_id[reg_id]
    reg = _normalise_aircraft_registration(
        defect.get("reg")
        or defect.get("registration")
        or defect.get("flightRegistrationDescription")
        or defect.get("aircraftRegistration")
    )
    if reg and reg in by_reg:
        return by_reg[reg]
    return None


def _enrich_defect_with_registration(defect: dict, registration: dict | None) -> dict:
    enriched = dict(defect)
    model = registration.get("model") if registration else None
    enriched["aircraftType"] = _friendly_aircraft_type(model)
    enriched["aircraftModel"] = model
    enriched["aircraftModelId"] = registration.get("modelId") if registration else None
    enriched["aircraftStatus"] = registration.get("status") if registration else None
    enriched["aircraftStatusId"] = registration.get("statusId") if registration else None
    enriched["aircraftSerialNo"] = registration.get("serialNo") if registration else None
    enriched["aircraftOperator"] = registration.get("operator") if registration else None
    enriched["aircraftAssetId"] = registration.get("assetId") if registration else None
    return enriched


def _enrich_defects_with_registration_details(
    token: str,
    defects: list[dict],
    active_aircraft_only: bool = False,
) -> list[dict]:
    registrations = envision_get_registrations(token)
    by_id, by_reg = _build_registration_lookups(registrations)
    enriched: list[dict] = []
    for defect in defects:
        registration = _find_defect_registration(defect, by_id, by_reg)
        if active_aircraft_only and not (registration and _is_active_envision_registration(registration)):
            continue
        enriched.append(_enrich_defect_with_registration(defect, registration))
    return enriched


def envision_get_defects_for_powerbi(
    token: str,
    defect_status_id: int | str | None = None,
    delta_datetime_utc: str | None = None,
    active_aircraft_only: bool = False,
) -> tuple[list[dict], list[dict]]:
    """
    Fetch Envision defect rows as a flat list suitable for PowerBI import.

    Envision requires a defectStatusId on /Defects, so when no status is
    requested we query every configured status and de-duplicate by defect id.
    """
    statuses = envision_get_defect_statuses(token)
    if defect_status_id not in (None, ""):
        defects = envision_get_defects(token, defect_status_id, delta_datetime_utc)
        defects = _enrich_defects_with_registration_details(
            token,
            defects,
            active_aircraft_only=active_aircraft_only,
        )
        return defects, statuses

    status_ids = [
        row.get("id")
        for row in statuses
        if row.get("id") not in (None, "")
    ]
    if not status_ids:
        raise RuntimeError("Envision returned no defect statuses to query.")

    defects_by_id: dict[Any, dict] = {}
    defects_without_id: list[dict] = []
    for status_id in status_ids:
        for defect in envision_get_defects(token, status_id, delta_datetime_utc):
            defect_id = defect.get("id")
            if defect_id in (None, ""):
                defects_without_id.append(defect)
                continue
            defects_by_id[defect_id] = defect

    defects = list(defects_by_id.values()) + defects_without_id
    defects = _enrich_defects_with_registration_details(
        token,
        defects,
        active_aircraft_only=active_aircraft_only,
    )
    return defects, statuses



def envision_get_flight_note_types(token: str, ttl_seconds: int = 3600) -> list[dict]:
    cached = _cached_lookup(_NOTE_TYPES_CACHE, ttl_seconds)
    if cached is not None:
        return cached
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    url = f"{ENVISION_BASE.rstrip('/')}/Flights/NoteTypes"
    resp = requests.get(url, headers=headers, timeout=30)
    resp.raise_for_status()
    data = resp.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected /Flights/NoteTypes response: {data!r}")
    return _store_lookup(_NOTE_TYPES_CACHE, data)


def envision_get_cancel_codes(token: str, ttl_seconds: int = 3600) -> list[dict]:
    cached = _cached_lookup(_CANCEL_CODES_CACHE, ttl_seconds)
    if cached is not None:
        return cached
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    for path in ("CancelCodes", "Flights/CancelCodes"):
        url = f"{ENVISION_BASE.rstrip('/')}/{path}"
        resp = requests.get(url, headers=headers, timeout=30)
        if resp.status_code == 404:
            continue
        resp.raise_for_status()
        data = resp.json() or []
        if not isinstance(data, list):
            raise RuntimeError(f"Unexpected /{path} response: {data!r}")
        return _store_lookup(_CANCEL_CODES_CACHE, data)
    raise RuntimeError("Envision cancel codes endpoint was not found.")


def envision_create_flight(token: str, payload: dict) -> dict:
    return _envision_request(token, "POST", "Flights", payload, timeout=90)


def envision_create_flight_crew(token: str, flight_id: int | str, payload: dict) -> dict:
    return _envision_request(token, "POST", f"Flights/{flight_id}/Crew", payload, timeout=60)

def _core_from(
    payload: dict,
    pic_name: str | None,
    apg_pic_id: int | None,
    cc_names: str | None = None,
    cc_empnos: str | None = None,
) -> dict:
    crew = payload.get("crew") or {}
    return {
        "eobt_key": _canon_eobt_to_utc_min_str(payload.get("eobt")),
        "pic_name": (pic_name or None),
        "pic_id": apg_pic_id or None,
        # Crew assignment state that affects APG.
        "fo_id": crew.get("fo_id") or None,
        "cc_names": (cc_names or "").strip() or None,
        "cc_empnos": (cc_empnos or "").strip() or None,
    }


def _describe_changes(old_core: Optional[dict], new_core: dict) -> Optional[str]:
    if old_core is None:
        return None

    changes: list[str] = []

    # EOBT diff (show local HH:MM)
    old_k, new_k = old_core.get("eobt_key"), new_core.get("eobt_key")
    if old_k != new_k:
        def _fmt(k: Optional[str]) -> str:
            if not k:
                return "-"
            dt = datetime.strptime(k, "%Y-%m-%dT%H:%MZ").replace(tzinfo=timezone.utc).astimezone(_get_local_tz())
            return dt.strftime("%H:%M")
        changes.append(f"EOBT {_fmt(old_k)}->{_fmt(new_k)}")

    # PIC name
    if (old_core.get("pic_name") or "") != (new_core.get("pic_name") or ""):
        changes.append(f"PIC {(old_core.get('pic_name') or '-')}->{(new_core.get('pic_name') or '-')}")

    # NEW: FO (prefer names; fall back to ids)
    if (old_core.get("fo_name") or old_core.get("fo_id")) != (new_core.get("fo_name") or new_core.get("fo_id")):
        old_fo = (old_core.get("fo_name") or old_core.get("fo_id") or "-")
        new_fo = (new_core.get("fo_name") or new_core.get("fo_id") or "-")
        changes.append(f"FO {old_fo}->{new_fo}")

    if (old_core.get("cc_names") or old_core.get("cc_empnos")) != (new_core.get("cc_names") or new_core.get("cc_empnos")):
        old_cc = old_core.get("cc_names") or old_core.get("cc_empnos") or "-"
        new_cc = new_core.get("cc_names") or new_core.get("cc_empnos") or "-"
        changes.append(f"Cabin Crew: {old_cc} -> {new_cc}")

    return "; ".join(changes) if changes else None



def build_pic_pilot_position_sets(token: str) -> tuple[set[int], set[int]]:
    """
    Build sets of position IDs:
      - PIC positions (isCaptain == True)
      - Pilot positions (isCaptain or isFirstOfficer)
    Overridable via ENVISION_PIC_POSITION_IDS / ENVISION_PILOT_POSITION_IDS.
    """
    global _PIC_POS_IDS, _PILOT_POS_IDS

    if ENV_PIC_POS_OVRD:
        _PIC_POS_IDS = {int(x) for x in ENV_PIC_POS_OVRD.split(",") if x.strip().isdigit()}
    if ENV_PILOT_POS_OVRD:
        _PILOT_POS_IDS = {int(x) for x in ENV_PILOT_POS_OVRD.split(",") if x.strip().isdigit()}

    if _PIC_POS_IDS and _PILOT_POS_IDS:
        return _PIC_POS_IDS, _PILOT_POS_IDS

    positions = envision_get_crew_positions(token)

    def _position_text(row: dict) -> str:
        return " ".join(
            str(row.get(key) or "").strip().upper()
            for key in ("crewPosition", "description")
            if str(row.get(key) or "").strip()
        )

    def _looks_like_captain(row: dict) -> bool:
        text = _position_text(row)
        return bool(row.get("isCaptain")) or "CPT" in text or "CAPTAIN" in text or "PIC" in text

    def _looks_like_fo(row: dict) -> bool:
        text = _position_text(row)
        return bool(row.get("isFirstOfficer")) or re.search(r"\bFO\b|FIRST\s+OFFICER", text) is not None

    if not _PIC_POS_IDS:
        _PIC_POS_IDS = {p["id"] for p in positions if p.get("id") not in (None, "") and _looks_like_captain(p)}
    if not _PILOT_POS_IDS:
        _PILOT_POS_IDS = {p["id"] for p in positions if p.get("id") not in (None, "") and (_looks_like_captain(p) or _looks_like_fo(p))}

    # Safety fallback if API empty
    if not _PIC_POS_IDS:
        _PIC_POS_IDS = {71, 1072, 1074, 1075}  # CPT, C/T CPT, LT CPT, S CPT
    if not _PILOT_POS_IDS:
        _PILOT_POS_IDS = _PIC_POS_IDS | {75, 1073}  # + FO, LT FO

    return _PIC_POS_IDS, _PILOT_POS_IDS

def envision_get_flight_crew(token: str, flight_id: int) -> list[dict]:
    """GET /v1/Flights/{flightId}/Crew."""
    headers = {"Authorization": f"Bearer {token}"}
    url = f"{ENVISION_BASE}/Flights/{flight_id}/Crew"
    r = requests.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    data = r.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected /Crew response for flight {flight_id}: {data}")
    return data

def envision_get_employee(token: str, employee_id: int) -> dict:
    """GET /v1/Employees/{employeeId} (cached)."""
    if employee_id in _EMP_CACHE:
        return _EMP_CACHE[employee_id]
    headers = {"Authorization": f"Bearer {token}"}
    url = f"{ENVISION_BASE}/Employees/{employee_id}"
    r = requests.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    emp = r.json() or {}
    _EMP_CACHE[employee_id] = emp
    return emp

def envision_get_flight_crew_item(token: str, flight_id: int, crew_id: int) -> dict:
    """GET /v1/Flights/{flightId}/Crew/{crewId}."""
    headers = {"Authorization": f"Bearer {token}"}
    url = f"{ENVISION_BASE}/Flights/{flight_id}/Crew/{crew_id}"
    r = requests.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    data = r.json() or {}
    if not isinstance(data, dict):
        raise RuntimeError(f"Unexpected /Crew/{{crewId}} response for flight {flight_id}: {data}")
    return data

def envision_update_flight_crew(token: str, flight_id: int, crew_id: int, payload: dict) -> dict:
    """PUT /v1/Flights/{flightId}/Crew/{crewId}."""
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    url = f"{ENVISION_BASE}/Flights/{flight_id}/Crew/{crew_id}"
    r = requests.put(url, headers=headers, json=payload, timeout=30)
    r.raise_for_status()
    data = r.json() or {}
    if not isinstance(data, dict):
        raise RuntimeError(f"Unexpected crew update response for flight {flight_id}: {data}")
    return data

def envision_get_flight_crew_employees(token: str, flight_id: int, crew_id: int) -> list[dict]:
    """GET /v1/Flights/{flightId}/Crew/{crewId}/Employees."""
    headers = {"Authorization": f"Bearer {token}"}
    url = f"{ENVISION_BASE}/Flights/{flight_id}/Crew/{crew_id}/Employees"
    r = requests.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    data = r.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected crew employees response for flight {flight_id}: {data}")
    return data

def envision_set_flight_crew_pilot_flying(token: str, flight_id: int, crew_id: int, enabled: bool) -> None:
    """PUT or DELETE /v1/Flights/{flightId}/Crew/{crewId}/PilotFlying."""
    headers = {"Authorization": f"Bearer {token}"}
    url = f"{ENVISION_BASE}/Flights/{flight_id}/Crew/{crew_id}/PilotFlying"
    if enabled:
        r = requests.put(url, headers=headers, timeout=30)
    else:
        r = requests.delete(url, headers=headers, timeout=30)
    r.raise_for_status()

def envision_update_flight_crew_recencies(token: str, flight_id: int, crew_id: int, payload: dict) -> list[dict]:
    """PUT /v1/Flights/{flightId}/Crew/{crewId}/Recencies."""
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    url = f"{ENVISION_BASE}/Flights/{flight_id}/Crew/{crew_id}/Recencies"
    r = requests.put(url, headers=headers, json=payload, timeout=30)
    r.raise_for_status()
    data = r.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected crew recencies response for flight {flight_id}: {data}")
    return data

def envision_get_crew_position_recencies(token: str) -> list[dict]:
    """GET /v1/Crews/Positions/Recencies (cached)."""
    global _CREW_POS_RECENCY_CACHE
    if _CREW_POS_RECENCY_CACHE:
        return _CREW_POS_RECENCY_CACHE
    headers = {"Authorization": f"Bearer {token}"}
    url = f"{ENVISION_BASE}/Crews/Positions/Recencies"
    r = requests.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    data = r.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected crew position recencies response: {data}")
    _CREW_POS_RECENCY_CACHE = data
    return data

def envision_get_flight_recencies(token: str) -> list[dict]:
    """GET /v1/Flights/Recencies (cached)."""
    global _FLIGHT_RECENCY_CACHE
    if _FLIGHT_RECENCY_CACHE:
        return _FLIGHT_RECENCY_CACHE
    headers = {"Authorization": f"Bearer {token}"}
    url = f"{ENVISION_BASE}/Flights/Recencies"
    r = requests.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    data = r.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected flight recencies response: {data}")
    _FLIGHT_RECENCY_CACHE = data
    return data

def format_employee_name(emp: dict) -> Optional[str]:
    first = (emp.get("firstName") or "").strip()
    last  = (emp.get("surname") or "").strip()
    if first or last:
        return (first + " " + last).strip()
    return (emp.get("shortDisplayName") or emp.get("employeeUsername") or "").strip() or None


def safe_employee_name_and_no(
    token: str,
    employee_id: int,
    *,
    flight_id: object = None,
    role: str = "crew",
) -> tuple[Optional[str], Optional[str]]:
    try:
        emp_id = int(employee_id)
    except (TypeError, ValueError):
        return None, None

    if emp_id in _MISSING_EMPLOYEE_IDS:
        return None, None

    try:
        emp = envision_get_employee(token, emp_id)
    except HTTPError as e:
        if e.response is not None and e.response.status_code == 400:
            _MISSING_EMPLOYEE_IDS.add(emp_id)
            logging.warning(
                "Envision employee %s for %s on flight %s was not found (400). "
                "Continuing without that crew link.",
                emp_id,
                role,
                flight_id or "-",
            )
            return None, None
        logging.exception(
            "Envision employee lookup failed for %s on flight %s employee %s",
            role,
            flight_id or "-",
            emp_id,
        )
        return None, None
    except Exception:
        logging.exception(
            "Envision employee lookup failed for %s on flight %s employee %s",
            role,
            flight_id or "-",
            emp_id,
        )
        return None, None

    return format_employee_name(emp), (emp.get("employeeNo") or "").strip().upper() or None

def resolve_pic_for_flight(token: str, flight: dict, crew: Optional[list[dict]] = None) -> tuple[Optional[str], Optional[str]]:
    """
    Returns (pic_name, pic_employee_no).
    Priority:
      1) Any crew in a Captain position
      2) Pilot Flying among pilot positions
      3) First pilot by displayOrder
    """
    fid = flight.get("id")
    if not fid:
        return None, None

    try:
        pic_pos, pilot_pos = build_pic_pilot_position_sets(token)
        if crew is None:
            crew = envision_get_flight_crew(token, int(fid))
    except Exception as e:
        logging.warning(f"Could not resolve PIC for flight {fid}: {e}")
        return None, None

    # 1) Explicit Captain role
    for c in crew:
        if c.get("crewPositionId") in pic_pos and c.get("employeeId"):
            name, emp_no = safe_employee_name_and_no(token, c["employeeId"], flight_id=fid, role="PIC")
            if name or emp_no:
                return name, emp_no

    # 2) Pilot Flying among pilots
    for c in crew:
        if c.get("isPilotFlying") and c.get("crewPositionId") in pilot_pos and c.get("employeeId"):
            name, emp_no = safe_employee_name_and_no(token, c["employeeId"], flight_id=fid, role="pilot flying")
            if name or emp_no:
                return name, emp_no

    # 3) First pilot by displayOrder
    pilots = [c for c in crew if c.get("crewPositionId") in pilot_pos and c.get("employeeId")]
    for c in sorted(pilots, key=lambda x: (x.get("displayOrder") or 0)):
        name, emp_no = safe_employee_name_and_no(token, c["employeeId"], flight_id=fid, role="pilot")
        if name or emp_no:
            return name, emp_no

    return None, None

def resolve_fo_for_flight(token: str, flight: dict, crew: Optional[list[dict]] = None) -> tuple[Optional[str], Optional[str]]:
    """
    Returns (fo_name, fo_employee_no).
    Priority:
      1) Explicit First Officer role
      2) Among pilot positions, the first non-captain with lowest displayOrder
    """
    fid = flight.get("id")
    if not fid:
        return None, None

    try:
        pic_pos, pilot_pos = build_pic_pilot_position_sets(token)
        if crew is None:
            crew = envision_get_flight_crew(token, int(fid))
    except Exception as e:
        logging.warning(f"Could not resolve FO for flight {fid}: {e}")
        return None, None

    # 1) Explicit FO roles: positions that are pilot but not captain
    for c in crew:
        pid = c.get("crewPositionId")
        if pid in pilot_pos and pid not in (pic_pos or set()) and c.get("employeeId"):
            name, emp_no = safe_employee_name_and_no(token, c["employeeId"], flight_id=fid, role="FO")
            if name or emp_no:
                return name, emp_no

    # 2) Fallback: any pilot not in captain set, lowest displayOrder
    fo_candidates = [c for c in crew if c.get("crewPositionId") in pilot_pos and c.get("crewPositionId") not in (pic_pos or set()) and c.get("employeeId")]
    for c in sorted(fo_candidates, key=lambda x: (x.get("displayOrder") or 0)):
        name, emp_no = safe_employee_name_and_no(token, c["employeeId"], flight_id=fid, role="FO")
        if name or emp_no:
            return name, emp_no

    return None, None


def resolve_cabincrew_for_flight(token: str, flight: dict, crew: Optional[list[dict]] = None) -> list[tuple[Optional[str], Optional[str]]]:
    """
    Returns list of (name, employee_no) for all cabin crew on the flight.
    We treat any crew not in pilot_pos as 'cabin' (adjust if you have explicit flags).
    """
    fid = flight.get("id")
    if not fid:
        return []

    try:
        _, pilot_pos = build_pic_pilot_position_sets(token)
        if crew is None:
            crew = envision_get_flight_crew(token, int(fid))
    except Exception as e:
        logging.warning(f"Could not resolve Cabin Crew for flight {fid}: {e}")
        return []

    out: list[tuple[Optional[str], Optional[str]]] = []

    for c in crew:
        pid = c.get("crewPositionId")
        emp_id = c.get("employeeId")
        if not emp_id:
            continue

        # Non-pilot positions -> cabin crew
        if pid not in (pilot_pos or set()):
            try:
                emp = envision_get_employee(token, int(emp_id))
            except HTTPError as e:
                # 400 "Sequence contains no elements." => missing employee
                if e.response is not None and e.response.status_code == 400:
                    logging.warning(
                        "resolve_cabincrew_for_flight: employee %s not found (400). "
                        "Skipping this cabin crew member on flight %s.",
                        emp_id, fid,
                    )
                    continue
                else:
                    logging.exception(
                        "resolve_cabincrew_for_flight: HTTP error for employee %s on flight %s",
                        emp_id, fid,
                    )
                    continue
            except Exception as e:
                logging.exception(
                    "resolve_cabincrew_for_flight: non-HTTP error for employee %s on flight %s: %s",
                    emp_id, fid, e,
                )
                continue

            name = format_employee_name(emp)
            eno = (emp.get("employeeNo") or "").strip().upper() or None
            out.append((name, eno))

    # Stable order for UI
    return sorted(out, key=lambda t: (t[0] or "", t[1] or ""))

def to_icao(code: Optional[str]) -> Optional[str]:
    """Return ICAO code for a supplied aerodrome code (IATA or ICAO)."""
    if not code:
        return None
    c = code.strip().upper()
    if len(c) == 4:
        return c  # already ICAO
    if len(c) == 3:
        if c in IATA_TO_ICAO:
            return IATA_TO_ICAO[c]
        logging.warning(f"Unknown IATA code '{c}' â€” add to IATA_TO_ICAO to proceed.")
        return None
    # Fallback: sometimes Envision passes names; try guess_code then recurse once
    g = guess_code(c)
    if g and g != c:
        return to_icao(g)
    return None

def guess_code(raw: Optional[str]) -> Optional[str]:
    """Pick a likely aerodrome code from the Envision field (handles 'AKL', 'NZAA', 'Auckland (AKL)' etc.)."""
    if not raw:
        return None
    s = raw.strip().upper()
    # If it looks like "Auckland (AKL)" pull the token in parentheses
    if "(" in s and ")" in s:
        inside = s[s.find("(")+1:s.find(")")]
        if inside:
            return inside.strip().upper()
    # Otherwise return the last contiguous Aâ€“Z block
    tokens = [t for t in ''.join([c if c.isalpha() else ' ' for c in s]).split() if t.isalpha()]
    return tokens[-1] if tokens else s


def parse_iso(dt: Optional[str]) -> Optional[datetime]:
    if not dt:
        return None
    if dt.endswith("Z"):
        dt = dt.replace("Z", "+00:00")
    return datetime.fromisoformat(dt)

def to_rfc3339(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()

def minutes_to_eet_str(mins: Optional[int]) -> Optional[str]:
    if mins is None:
        return None
    try:
        mins = int(mins)
        if mins < 0:
            return None
        hh = mins // 60
        mm = mins % 60
        return f"{hh:02d}{mm:02d}"
    except Exception:
        return None


def eet_to_minutes(value: Any) -> Optional[int]:
    """Parse APG's EET format (usually HHMM) into minutes."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    match = re.fullmatch(r"(\d{1,3}):?(\d{2})", text)
    if not match:
        return None
    hours, minutes = int(match.group(1)), int(match.group(2))
    if minutes >= 60:
        return None
    return hours * 60 + minutes


def _airport_taxi_code(raw_code: Any) -> Optional[str]:
    """Normalise an Envision/APG aerodrome value to the admin-facing code."""
    code = guess_code(str(raw_code or ""))
    if not code:
        return None
    code = code.upper()
    return ICAO_TO_IATA.get(code, code)


def _configured_airport_taxi_times() -> dict[str, int]:
    """Load the administrator-managed taxi time table; unknown ports use 5 min."""
    try:
        cfg = db.session.get(AppConfig, 1)
        raw_times = json.loads((cfg.airport_taxi_times_json if cfg else "{}") or "{}")
    except Exception:
        logging.exception("Could not load airport taxi-time settings; using five-minute defaults.")
        return {}
    if not isinstance(raw_times, dict):
        return {}

    times: dict[str, int] = {}
    for raw_code, raw_minutes in raw_times.items():
        code = _airport_taxi_code(raw_code)
        try:
            minutes = int(raw_minutes)
        except (TypeError, ValueError):
            continue
        if code:
            times[code] = min(max(minutes, 0), 180)
    return times


def _apg_plan_is_filed(plan: dict) -> bool:
    """Return whether APG has activated/filed the plan for operational use."""
    if not isinstance(plan, dict):
        return False
    status_keys = {
        "status", "planstatus", "flightplanstatus", "flightstatus",
        "filingstatus", "state", "stage", "statusname", "statusdescription",
    }
    values: list[str] = []

    def visit(value: Any, key: str = "", depth: int = 0) -> None:
        if depth > 3:
            return
        if isinstance(value, dict):
            for child_key, child_value in value.items():
                visit(child_value, str(child_key).replace("_", "").lower(), depth + 1)
        elif isinstance(value, list):
            for item in value:
                visit(item, key, depth + 1)
        elif key in status_keys and value is not None:
            values.append(str(value).strip().lower())

    visit(plan)
    # RocketRoute exposes a successfully filed plan as ``active`` in its plan
    # API, while other versions use ``filed``.  Both mean APG owns the EET.
    return any("filed" in value or value == "active" for value in values)


def build_filed_delay_message(plan: dict, flight: dict) -> Optional[dict]:
    """Prepare a DLA candidate without transmitting it."""
    if not isinstance(plan, dict) or not isinstance(flight, dict):
        raise ValueError("APG plan and Envision flight are required")
    if str(plan.get("stage") or "").strip().lower() != "filed_nonecnl" or flight.get("departureActual") or flight.get("departureTakeOff") or flight.get("arrivalActual") or flight.get("arrivalLanded"):
        return None
    estimate = flight.get("departureEstimate")
    if not estimate:
        return None
    try:
        current = _coerce_utc(plan.get("eobt"))
        requested = _coerce_utc(estimate)
    except (ValueError, TypeError, OverflowError) as exc:
        raise ValueError("Unable to parse departure times") from exc
    if current is None or requested is None:
        raise ValueError("APG EOBT is required")
    current = current.replace(second=0, microsecond=0)
    requested = requested.replace(second=0, microsecond=0)
    if requested <= current:
        return None
    plan_id = _plan_id_from_row(plan)
    if plan_id is None:
        raise ValueError("APG plan ID is required")
    return {"id": str(plan_id), "cmd": "DLA", "dof": requested.strftime("%y%m%d"), "eobt": requested.strftime("%H%M")}


def send_filed_delay_once(bearer: str, plan: dict, flight: dict) -> tuple[str, str]:
    """Submit at most one DLA per verified plan state; hold uncertain outcomes."""
    from ..models import ApgDelayMessage
    from sqlalchemy.exc import IntegrityError
    message = build_filed_delay_message(plan, flight)
    if not message:
        return "unchanged", "No later filed-plan EOBT to send."
    plan_id = int(message["id"])
    flight_id = str(flight.get("id") or "")
    if not flight_id:
        raise ValueError("Envision flight ID is required")
    target = _coerce_utc(flight["departureEstimate"]).replace(second=0, microsecond=0).isoformat()
    row = ApgDelayMessage.query.filter_by(apg_plan_id=plan_id).first()
    if row:
        if row.envision_flight_id != flight_id or row.state != "verified":
            return "review", "Previous delay submission requires review before another can be sent."
        if row.target_eobt == target:
            return "verified", "Delay was already sent and verified."
        previous_target = _coerce_utc(row.target_eobt)
        actual_eobt = _coerce_utc(plan.get("eobt"))
        if not actual_eobt or actual_eobt < previous_target:
            return "review", "Previous submitted EOBT is not reflected in APG; review required."
        changed = ApgDelayMessage.query.filter_by(id=row.id, state="verified", target_eobt=row.target_eobt).update(
            {"state": "sending", "target_eobt": target, "response_json": None, "updated_at": datetime.utcnow()}, synchronize_session=False)
        if not changed:
            db.session.rollback()
            return "review", "A delay submission is already being processed."
    else:
        db.session.add(ApgDelayMessage(apg_plan_id=plan_id, envision_flight_id=flight_id, target_eobt=target, state="sending"))
    try:
        db.session.commit()
    except IntegrityError:
        db.session.rollback()
        return "review", "A delay submission is already being processed."

    # Commit the claim before contacting APG: a crash or timeout must never
    # automatically cause a duplicate operational message.
    row = ApgDelayMessage.query.filter_by(apg_plan_id=plan_id).one()
    try:
        response = requests.post(f"{APG_BASE.rstrip('/')}/plan/message", headers=apg_headers(bearer), json=message, timeout=60)
        response.raise_for_status()
        result = response.json()
        row.response_json = json.dumps(result, default=str)[:12000]
        status = result.get("status") or {}
        data = result.get("data") or {}
        if not status.get("success") or str(data.get("response") or "").upper() != "ACK":
            row.state = "review"
            detail = "APG did not return an unambiguous ACK; review the message in APG."
        else:
            refreshed = apg_plan_get_details(bearer, plan_id)
            actual = _coerce_utc(refreshed.get("eobt"))
            if actual and actual.replace(second=0, microsecond=0) == _coerce_utc(target):
                row.state = "verified"
                detail = "APG acknowledged the DLA and the updated EOBT was verified."
            else:
                row.state = "review"
                detail = "APG acknowledged the DLA but the updated EOBT could not be verified."
    except Exception as exc:
        row.state = "review"
        detail = f"Delay outcome is uncertain ({type(exc).__name__}); review APG before retrying."
        logging.exception("APG delay submission requires review for plan %s", plan_id)
    row.updated_at = datetime.utcnow()
    db.session.commit()
    return row.state, detail


def _apg_plan_eet(plan: dict) -> Optional[int]:
    """Return EET from APG plan/get data, including common nested response shapes."""
    if not isinstance(plan, dict):
        return None
    for key in ("eet", "estimatedElapsedTime", "estimated_elapsed_time"):
        minutes = eet_to_minutes(plan.get(key))
        if minutes is not None:
            return minutes
    for key in ("plan", "flightPlan", "flight_plan", "route"):
        nested = plan.get(key)
        if isinstance(nested, dict):
            minutes = _apg_plan_eet(nested)
            if minutes is not None:
                return minutes
    return None


def update_envision_eta_after_apg_filing(
    env_token: str,
    apg_bearer: str,
    envision_flight: dict,
    apg_plan_id: int,
    plan: Optional[dict] = None,
) -> bool:
    """Set Envision ETA from ETD + APG EET + taxi at both stations after filing."""
    if envision_flight.get("arrivalLanded") or envision_flight.get("arrivalActual"):
        return False
    if plan is None:
        plan = apg_plan_get_details(apg_bearer, apg_plan_id)
    if not _apg_plan_is_filed(plan):
        return False

    eet_minutes = _apg_plan_eet(plan)
    etd = parse_iso(envision_flight.get("departureEstimate") or envision_flight.get("departureScheduled"))
    departure_code = _airport_taxi_code(envision_flight.get("departurePlaceDescription"))
    arrival_code = _airport_taxi_code(envision_flight.get("arrivalPlaceDescription"))
    if eet_minutes is None or etd is None or not departure_code or not arrival_code:
        logging.warning(
            "Skipping ETA update for Envision flight %s: EET, ETD, or airport code is missing.",
            envision_flight.get("id"),
        )
        return False

    taxi_times = _configured_airport_taxi_times()
    departure_taxi = taxi_times.get(departure_code, 5)
    arrival_taxi = taxi_times.get(arrival_code, 5)
    eta = etd + timedelta(minutes=eet_minutes + departure_taxi + arrival_taxi)
    if eta.tzinfo is None:
        eta = eta.replace(tzinfo=timezone.utc)
    eta_text = eta.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    current_eta = parse_iso(envision_flight.get("arrivalEstimate"))
    if current_eta and current_eta.astimezone(timezone.utc).replace(second=0, microsecond=0) == eta.astimezone(timezone.utc).replace(second=0, microsecond=0):
        return False

    # Envision's Flights PUT endpoint expects its complete time-update model,
    # not a PATCH-style body containing only arrivalEstimate.  Preserve every
    # existing time/status value and replace just the calculated ETA.
    flight_id = int(envision_flight["id"])
    base = envision_get_flight_times(env_token, flight_id)
    update_body = {
        "id": int(base.get("id") or flight_id),
        "flightStatusId": base.get("flightStatusId") or 0,
        "departureEstimate": base.get("departureEstimate"),
        "departureActual": base.get("departureActual"),
        "departureTakeOff": base.get("departureTakeOff"),
        "arrivalEstimate": eta_text,
        "arrivalLanded": base.get("arrivalLanded"),
        "arrivalActual": base.get("arrivalActual"),
        "plannedFlightTime": base.get("plannedFlightTime") or 0,
        "calculatedTakeOffTime": base.get("calculatedTakeOffTime"),
    }
    envision_update_flight_times(
        env_token,
        flight_id,
        {key: value for key, value in update_body.items() if value is not None},
    )
    logging.info(
        "Updated Envision ETA for flight %s from filed APG plan %s: ETD + %s EET + %sm %s taxi + %sm %s taxi = %s.",
        envision_flight.get("id"), apg_plan_id, minutes_to_eet_str(eet_minutes),
        departure_taxi, departure_code, arrival_taxi, arrival_code, eta_text,
    )
    return True

def normalize_flight_no(s: Optional[str]) -> str:
    if not s:
        return ""
    s = s.replace(" ", "").upper()
    if s.startswith("3C"):
        return "CVA" + s[2:]
    return s

def aircraft_id_for_reg(reg: str) -> Optional[int]:
    if not reg:
        return None
    key = (reg or "").strip().upper().replace(" ", "")
    if key in REG_TO_APG_AIRCRAFT_ID:
        return REG_TO_APG_AIRCRAFT_ID[key]
    no_dash = key.replace("-", "")
    if no_dash in REG_TO_APG_AIRCRAFT_ID:
        return REG_TO_APG_AIRCRAFT_ID[no_dash]
    if "-" not in key and len(key) >= 3:
        with_dash = key[:2] + "-" + key[2:]
        if with_dash in REG_TO_APG_AIRCRAFT_ID:
            return REG_TO_APG_AIRCRAFT_ID[with_dash]
    return None

def _emit_flight_event(**kw):
    rec = dict(
        envision_flight_id=str(kw.get("envision_flight_id") or ""),
        flight_no=kw.get("flight_no"),
        adep=kw.get("adep"),
        ades=kw.get("ades"),
        eobt=kw.get("eobt"),
        eobt_str=kw.get("eobt_str"),
        std=kw.get("std"),
        std_str=kw.get("std_str"),
        etd=kw.get("etd"),
        etd_str=kw.get("etd_str"),
        reg=kw.get("reg"),
        aircraft_id=kw.get("aircraft_id"),
        # PIC
        pic_name=kw.get("pic_name"),
        pic_empno=kw.get("pic_empno"),
        apg_pic_id=kw.get("apg_pic_id"),
        # FO
        fo_name=kw.get("fo_name"),
        fo_empno=kw.get("fo_empno"),
        apg_fo_id=kw.get("apg_fo_id"),
        # Cabin Crew (comma-separated strings)
        cc_names=kw.get("cc_names"),
        cc_empnos=kw.get("cc_empnos"),
        apg_cc_ids=kw.get("apg_cc_ids"),
        # Outcome
        result=kw.get("result"),
        reason=kw.get("reason"),
        warnings=kw.get("warnings"),
    )
    events = _SYNC_EVENT_LIST.get()
    (events if events is not None else SYNC_EVENTS).append(rec)
    callback = _SYNC_EVENT_CALLBACK.get()
    if callback:
        callback(rec)



def ask_refresh_popup() -> bool:
    if _HAS_TK and os.getenv("USE_POPUP", "1") not in ("0", "false", "False"):
        root = _tk.Tk()
        root.withdraw()
        try:
            return _mb.askyesno("Envision â†’ APG", "Refresh flights now?")
        finally:
            root.destroy()
    ans = input("Refresh flights now? [Y/n]: ").strip().lower()
    return ans in ("", "y", "yes")

def _norm_reg(reg: str) -> str:
    return (reg or "").strip().upper().replace(" ", "")

def build_aircraft_index_from_apg(aircraft: list[dict]) -> dict[str, list[dict]]:
    by_reg: dict[str, list[dict]] = {}
    for a in aircraft or []:
        reg = a.get("registration") or a.get("reg") or a.get("tail") or a.get("callsign")
        if not reg:
            continue
        n = _norm_reg(reg)
        no_dash = n.replace("-", "")
        with_dash = no_dash if "-" in n else (no_dash[:2] + "-" + no_dash[2:] if len(no_dash) >= 3 else no_dash)
        for key in {no_dash, with_dash}:
            by_reg.setdefault(key, []).append(a)
    return by_reg

FREIGHT_KEYWORDS = {"freight", "freight charter", "intl freight"}

def is_freight_flight(envision_flight: dict) -> bool:
    desc = (envision_flight.get("flightTypeDescription") or "").strip().lower()
    return any(k in desc for k in FREIGHT_KEYWORDS)

def _plan_id_from_row(row: dict) -> Optional[int]:
    for k in ("id", "plan_id", "planId", "route_id", "routeId", "routeID"):
        value = _first_any(row, k)
        if value is not None:
            try:
                return int(value)
            except Exception:
                pass
    return None

def _plan_key_from_apg_row(row: dict) -> Optional[tuple[str, str, str, Optional[str]]]:
    flight_no = normalize_flight_no(str(_first_any(
        row,
        "flight_no", "flightNo", "flight_number", "flightNumber",
        "flight", "callsign", "callSign",
    ) or "").strip())
    adep = (to_icao(_first_any(
        row,
        "adep", "dep", "from", "origin", "departure",
        "departure_aerodrome", "departureAerodrome",
    )) or "").strip().upper()
    ades = (to_icao(_first_any(
        row,
        "ades", "dest", "to", "destination", "arrival",
        "arrival_aerodrome", "arrivalAerodrome",
    )) or "").strip().upper()
    eobt_key = _apg_plan_eobt_key_from_row(row)
    if not (flight_no and adep and ades and eobt_key):
        return None
    return (flight_no, adep, ades, eobt_key)

_APG_PRESENCE_CACHE = {}
_APG_PRESENCE_LOCK = threading.Lock()


def _cached_apg_presence_plans(bearer, statuses):
    from concurrent.futures import ThreadPoolExecutor
    cache_key = (APG_BASE, APG_EMAIL, tuple(statuses))
    def fetch():
        with ThreadPoolExecutor(max_workers=4) as pool:
            jobs = [(st, pool.submit(apg_get_plan_list, bearer, status=st, page_size=200, after=None)) for st in statuses]
            return [(st, job.result()) for st, job in jobs]

    cached = _APG_PRESENCE_CACHE.get(cache_key)
    if cached and time.monotonic() - cached[0] < 300:
        if time.monotonic() - cached[0] >= 60 and _APG_PRESENCE_LOCK.acquire(blocking=False):
            def refresh():
                try:
                    result = fetch()
                    _APG_PRESENCE_CACHE[cache_key] = (time.monotonic(), result)
                except Exception:
                    logging.exception("APG presence background refresh failed")
                finally:
                    _APG_PRESENCE_LOCK.release()
            threading.Thread(target=refresh, daemon=True).start()
        return cached[1]
    with _APG_PRESENCE_LOCK:
        cached = _APG_PRESENCE_CACHE.get(cache_key)
        if cached and time.monotonic() - cached[0] < 60:
            return cached[1]
        result = fetch()
        _APG_PRESENCE_CACHE[cache_key] = (time.monotonic(), result)
        return result


def build_existing_plan_index(
    bearer: str,
    window_from_utc: datetime,
    window_to_utc: datetime,
    plan_status_by_id: Optional[dict[int, str]] = None,
) -> dict[tuple[str, str, str, Optional[str]], Optional[int]]:
    configured = [s.strip().lower() for s in os.getenv("APG_EXIST_STATUSES", "draft,active").split(",") if s.strip()]
    # Older installations used unsupported planned/filed filters. Those calls
    # never returned plans; keep the valid filters and fail closed if none remain.
    statuses = list(dict.fromkeys(s for s in configured if s in {"draft", "active", "historic"}))
    if not statuses:
        raise ValueError("No supported APG presence statuses configured")
    index: dict[tuple[str, str, str, Optional[str]], Optional[int]] = {}
    seen = kept = 0

    for st, plans in _cached_apg_presence_plans(bearer, statuses):
        for p in plans:
            seen += 1
            key = _plan_key_from_apg_row(p)
            if not key:
                continue
            # decode eobt back to dt for window filter
            try:
                dt = datetime.strptime(key[3], "%Y-%m-%dT%H:%MZ").replace(tzinfo=timezone.utc) if key[3] else None
            except Exception:
                dt = None
            if not _dt_in_apg_link_window(dt, window_from_utc, window_to_utc):
                continue
            pid = _plan_id_from_row(p)
            index[key] = pid
            if plan_status_by_id is not None and pid is not None:
                # This list was explicitly requested with ``status=st``.  Use
                # that known APG status even where the list row omits it.
                plan_status_by_id[int(pid)] = str(
                    p.get("status") or p.get("planStatus") or st
                ).strip().lower()
            kept += 1

    logging.info(f"APG presence across statuses {','.join(statuses)} â†’ scanned {seen}, kept {kept} within window")
    return index


def build_sync_presence_index(bearer: str, window_from_utc: datetime, window_to_utc: datetime) -> dict:
    """Use status lists normally; fall back to the complete unfiltered list on error."""
    try:
        return build_existing_plan_index(bearer, window_from_utc, window_to_utc)
    except Exception as exc:
        logging.warning("Status-filtered APG presence lookup failed: %s", exc)
        if os.getenv("APG_RECON_WIDEN", "1").lower() not in ("1", "true", "yes"):
            raise RuntimeError("APG plan presence could not be verified; refusing to create or update plans.") from exc
    try:
        plans = apg_get_plan_list(bearer, page_size=200, after=None)
        index = {}
        for plan in plans:
            key = _plan_key_from_apg_row(plan)
            pid = _plan_id_from_row(plan)
            if not key or pid is None:
                continue
            dt = _utc_min_dt_from_key(key[3])
            if _dt_in_apg_link_window(dt, window_from_utc, window_to_utc):
                index[key] = pid
        logging.info("Using unfiltered APG presence fallback: scanned %d, kept %d.", len(plans), len(index))
        return index
    except Exception as exc:
        raise RuntimeError("APG plan presence could not be verified; refusing to create or update plans.") from exc


def _sync_plan_id_for_key(
    key: tuple[str, str, str, Optional[str]],
    existing_index: dict[tuple[str, str, str, Optional[str]], Optional[int]],
    cached_plan_id: Optional[int] = None,
) -> Optional[int]:
    """Find an APG plan for a sync flight without crossing its NZ operating date."""
    exact_id = existing_index.get(key)
    if exact_id is not None:
        return exact_id

    target_dt = _utc_min_dt_from_key(key[3])
    if target_dt is None:
        return None
    target_local_date = target_dt.astimezone(_get_local_tz()).date()

    candidates: list[tuple[float, int]] = []
    for candidate_key, candidate_id in existing_index.items():
        if candidate_id is None or candidate_key[:3] != key[:3]:
            continue
        candidate_dt = _utc_min_dt_from_key(candidate_key[3])
        if candidate_dt is None:
            continue
        if candidate_dt.astimezone(_get_local_tz()).date() != target_local_date:
            continue
        delta_min = abs((candidate_dt - target_dt).total_seconds()) / 60
        candidates.append((delta_min, int(candidate_id)))

    if not candidates:
        return None

    # A cached association does not override time: historical cache entries
    # can point multiple Envision flights at the same APG plan.
    tolerance_min = int(os.getenv("APG_SYNC_MATCH_TIME_TOLERANCE_MIN", "90") or "90")
    candidates.sort(key=lambda item: item[0])
    best_delta, best_id = candidates[0]
    if best_delta > tolerance_min:
        return None
    if len(candidates) > 1 and candidates[1][0] == best_delta and candidates[1][1] != best_id:
        return None
    return best_id


def _cancelled_plan_can_be_replaced(plan: dict, cached_id: int, flight_id: str,
                                    key: tuple, cache: dict, existing_index: dict) -> bool:
    """Permit recreation only for a verified cancelled plan with no possible replacement."""
    if not isinstance(plan, dict) or str(plan.get("stage") or "").strip().lower() not in {"cancelled", "canceled"}:
        return False
    if _plan_id_from_row(plan) != int(cached_id):
        return False
    old_key = _plan_key_from_apg_row(plan)
    if not old_key or old_key[:3] != key[:3]:
        return False
    old_dt, new_dt = _utc_min_dt_from_key(old_key[3]), _utc_min_dt_from_key(key[3])
    if not old_dt or not new_dt or old_dt.astimezone(_get_local_tz()).date() != new_dt.astimezone(_get_local_tz()).date():
        return False
    owners = [str(fid) for fid, entry in cache.items() if isinstance(entry, dict) and str(entry.get("apg_id")) == str(cached_id)]
    if owners != [str(flight_id)]:
        return False
    for candidate, candidate_id in existing_index.items():
        candidate_dt = _utc_min_dt_from_key(candidate[3]) if candidate and len(candidate) > 3 else None
        if candidate_id is not None and candidate[:3] == key[:3] and candidate_dt and candidate_dt.astimezone(_get_local_tz()).date() == new_dt.astimezone(_get_local_tz()).date():
            return False
    return True


def _saved_delayed_plan_matches(plan: dict, cached_id: int, flight_id: str,
                                key: tuple, cache: dict, existing_index: dict) -> bool:
    """Verify the saved plan against its prior identity and the current route/date."""
    if not isinstance(plan, dict) or _plan_id_from_row(plan) != int(cached_id):
        return False
    if str(plan.get("status") or "").strip().lower() not in {"draft", "active"}:
        return False
    if str(plan.get("stage") or "").strip().lower() in {"cancelled", "canceled", "closed"}:
        return False
    owners = [str(fid) for fid, entry in cache.items() if isinstance(entry, dict) and str(entry.get("apg_id")) == str(cached_id)]
    if owners != [str(flight_id)]:
        return False
    entry = cache.get(str(flight_id)) or {}
    core = entry.get("core") or {}
    prior = (core.get("flight_no"), core.get("adep"), core.get("ades"), _canon_eobt_to_utc_min_str(core.get("eobt")))
    actual = _plan_key_from_apg_row(plan)
    if not actual or actual[:3] != prior[:3] or prior[1:3] != key[1:3]:
        return False
    # A changed flight number can be reconciled only on a confirmed draft;
    # filed plans require the approved amendment process.
    if prior[0] != key[0] and (str(plan.get("status") or "").strip().lower() != "draft"
                              or str(plan.get("stage") or "").strip().lower() != "draft"):
        return False
    previous_dt, actual_dt, target_dt = (_utc_min_dt_from_key(value) for value in (prior[3], actual[3], key[3]))
    if not previous_dt or not actual_dt or not target_dt:
        return False
    if abs((actual_dt - previous_dt).total_seconds()) > 90 * 60:
        return False
    if actual_dt.astimezone(_get_local_tz()).date() != target_dt.astimezone(_get_local_tz()).date():
        return False
    for candidate, candidate_id in existing_index.items():
        candidate_dt = _utc_min_dt_from_key(candidate[3]) if candidate and len(candidate) > 3 else None
        if (candidate_id is not None and str(candidate_id) != str(cached_id) and candidate[:3] == key[:3]
                and candidate_dt and candidate_dt.astimezone(_get_local_tz()).date() == target_dt.astimezone(_get_local_tz()).date()):
            return False
    return True


def _cached_plan_owner_is_unambiguous(cache: dict, fid: str, plan_id: int,
                                       index: dict) -> bool:
    """Reject a plan claimed by another cached flight unless this flight is
    uniquely closest to the actual APG departure time for that same route.
    """
    claims = [(str(other_fid), entry) for other_fid, entry in cache.items()
              if isinstance(entry, dict) and str(entry.get("apg_id")) == str(plan_id)]
    if len(claims) <= 1:
        return not claims or claims[0][0] == str(fid)
    plan_keys = [key for key, value in index.items() if value == plan_id and key and key[3]]
    if len(plan_keys) != 1:
        return False
    plan_key = plan_keys[0]
    plan_time = _utc_min_dt_from_key(plan_key[3])
    if plan_time is None:
        return False
    scores = []
    for other_fid, entry in claims:
        core = entry.get("core") or {}
        if (core.get("flight_no"), core.get("adep"), core.get("ades")) != plan_key[:3]:
            return False
        stamp = _canon_eobt_to_utc_min_str(core.get("eobt"))
        departure = _utc_min_dt_from_key(stamp)
        if departure is None:
            return False
        scores.append((abs((departure - plan_time).total_seconds()), other_fid))
    scores.sort()
    return scores[0][1] == str(fid) and scores[0][0] < scores[1][0]


def choose_apg_aircraft_id_for_flight(envision_flight: dict) -> Optional[int]:
    reg_raw = (envision_flight.get("flightRegistrationDescription") or "")
    if not reg_raw:
        return None
    reg_keys = {_norm_reg(reg_raw).replace("-", "")}
    n = next(iter(reg_keys))
    if len(n) >= 3:
        reg_keys.add(n[:2] + "-" + n[2:])
    rows: list[dict] = []
    for k in reg_keys:
        rows.extend(_APG_BY_REG.get(k, []))
    if not rows:
        return None
    wants_freight = is_freight_flight(envision_flight)
    def ref_is_frghtr(r: dict) -> bool:
        return (r.get("reference") or "").strip().upper() == "FRGHTR"
    prefer = [r for r in rows if ref_is_frghtr(r)] if wants_freight else [r for r in rows if not ref_is_frghtr(r)]
    if prefer:
        try:
            return int(prefer[0].get("id"))
        except Exception:
            pass
    try:
        return int(rows[0].get("id"))
    except Exception:
        return None


def apply_creation_reserve_fuel(payload: dict, aircraft: dict) -> None:
    """Set Saab reserves on new plans, using the aircraft's configured mass unit."""
    if payload.get("id") is not None:
        return
    definition = aircraft.get("definition") or {}
    aircraft_type = definition.get("aircraftType") or {}
    icao = str(aircraft_type.get("icao") or "").strip().upper()
    if not icao:
        raise ValueError("APG aircraft type is unavailable; cannot determine creation fuel settings.")
    if icao != "SF34":
        return
    units = (aircraft.get("massAndBalance") or {}).get("units") or {}
    if str(units.get("mass") or "").strip().lower() != "kg":
        raise ValueError("Saab aircraft mass units are not confirmed as kg; cannot set 45 kg fuel reserves.")
    payload["reserveFuel"] = {**(payload.get("reserveFuel") or {}), "approachFuel": 45, "missedApproachFuel": 45}

def _coerce_utc(dtish: Optional[Union[str, datetime]]) -> Optional[datetime]:
    """Parse an ISO string or datetime into an aware UTC datetime."""
    if not dtish:
        return None
    if isinstance(dtish, datetime):
        dt = dtish
    else:
        s = str(dtish).strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


# ---------------------------
# APG: plan list (simple)
# ---------------------------
def apg_get_plan_list(bearer: str, status: Optional[str] = None, page_size: int = 200, after: Optional[str] = None) -> list[dict]:
    url = f"{APG_BASE}/plan/list"
    headers = {
        "Authorization": bearer,
        "X-API-Version": APG_API_VERSION,
        "Content-Type": "application/json",
        "User-Agent": "AirChathams-Bridge/1.0",
    }
    payload = {"page": 1, "page_size": page_size, "is_template": 0}
    if status:
        payload["status"] = status
    if after:
        payload["after"] = after

    out: list[dict] = []
    while True:
        r = requests.post(url, headers=headers, json=payload, timeout=30)
        r.raise_for_status()
        data = r.json()
        if isinstance(data, dict) and isinstance(data.get("status"), dict) and data["status"].get("success") is False:
            raise RuntimeError("APG plan list failed: " + str(data["status"].get("message") or "unknown error"))
        if isinstance(data, list):
            rows = [p for p in data if isinstance(p, dict)]
        else:
            d = (data or {}).get("data")
            if isinstance(d, list):
                rows = d
            elif isinstance(d, dict):
                rows = next((v for v in d.values() if isinstance(v, list)), [])
            else:
                rows = []
            rows = [p for p in rows if isinstance(p, dict)]
        if rows and out and rows == out[-len(rows):]:
            raise RuntimeError("APG plan list repeated a page; refusing an incomplete plan list")
        out.extend(rows)
        if not rows:
            break
        payload["page"] += 1
    return out

# ===========================
# Envision API
# ===========================
def invalidate_envision_token(token: str) -> None:
    """Discard only the rejected token, preserving any newer concurrent login."""
    with _ENVISION_AUTH_LOCK:
        if _ENVISION_AUTH_CACHE.get("token") == token:
            _ENVISION_AUTH_CACHE.update(token=None, refreshToken=None, expires_at=0.0, cache_key=None)


def envision_authenticate() -> Dict[str, str]:
    base = ENVISION_BASE.rstrip("/")
    cache_key = (
        base,
        (ENVISION_USER or "").strip(),
        (os.getenv("ENVISION_TENANT") or "").strip(),
    )
    now_ts = time.time()
    with _ENVISION_AUTH_LOCK:
        if (
            _ENVISION_AUTH_CACHE.get("token")
            and _ENVISION_AUTH_CACHE.get("cache_key") == cache_key
            and float(_ENVISION_AUTH_CACHE.get("expires_at") or 0) > now_ts + 60
        ):
            return {
                "token": str(_ENVISION_AUTH_CACHE.get("token") or ""),
                "refreshToken": str(_ENVISION_AUTH_CACHE.get("refreshToken") or ""),
            }

    if base.endswith("/v1"):
        auth_url = f"{base}/Authenticate"
    else:
        auth_url = f"{base}/v1/Authenticate"

    # ðŸ‘‡ add this line
    logging.info("Authenticating to Envisionâ€¦ base=%s auth_url=%s", base, auth_url)

    payload = {
        "username": (ENVISION_USER or "").strip(),
        "password": (ENVISION_PASS or "").strip(),
    }
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    tenant = os.getenv("ENVISION_TENANT")
    if tenant:
        headers["X-Tenant-Id"] = tenant
        # (optional) show tenant without duplicating the whole header
        logging.info("Envision tenant header set: %s", tenant)

    try:
        r = requests.post(auth_url, json=payload, headers=headers, timeout=30)
        if r.status_code == 401:
            raise RuntimeError(f"Envision auth 401. URL={auth_url} Body={r.text}")
        r.raise_for_status()
    except requests.RequestException as e:
        raise RuntimeError(f"Envision auth failed. URL={auth_url} Error={e}")

    data = r.json()
    token = data.get("token")
    if not token:
        raise RuntimeError(f"Envision auth response missing token. Body={r.text}")
    refresh_token = data.get("refreshToken")

    expires_at = now_ts + 900
    try:
        token_parts = str(token).split(".")
        if len(token_parts) >= 2:
            payload_b64 = token_parts[1] + "=" * (-len(token_parts[1]) % 4)
            payload = json.loads(base64.urlsafe_b64decode(payload_b64.encode("ascii")).decode("utf-8"))
            exp = payload.get("exp")
            if exp:
                expires_at = float(exp)
    except Exception:
        logging.debug("Unable to decode Envision JWT expiry; using fallback TTL.", exc_info=True)

    with _ENVISION_AUTH_LOCK:
        _ENVISION_AUTH_CACHE.update({
            "token": token,
            "refreshToken": refresh_token,
            "expires_at": expires_at,
            "cache_key": cache_key,
        })
    return {"token": token, "refreshToken": refresh_token, "expires_at": expires_at}


def envision_authenticate_with_credentials(username: str, password: str, base: str | None = None) -> Dict[str, str]:
    env_base = (base or ENVISION_BASE or "").rstrip("/")
    if env_base.endswith("/v1"):
        auth_url = f"{env_base}/Authenticate"
    else:
        auth_url = f"{env_base}/v1/Authenticate"

    payload = {
        "username": (username or "").strip(),
        "password": (password or "").strip(),
    }
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    tenant = os.getenv("ENVISION_TENANT")
    if tenant:
        headers["X-Tenant-Id"] = tenant

    try:
        r = requests.post(auth_url, json=payload, headers=headers, timeout=30)
        if r.status_code == 401:
            raise RuntimeError(f"Envision auth 401. URL={auth_url} Body={r.text}")
        r.raise_for_status()
    except requests.RequestException as e:
        raise RuntimeError(f"Envision auth failed. URL={auth_url} Error={e}") from e

    data = r.json()
    token = data.get("token")
    if not token:
        raise RuntimeError(f"Envision auth response missing token. Body={r.text}")
    refresh_token = data.get("refreshToken")

    expires_at = time.time() + 900
    try:
        token_parts = str(token).split(".")
        if len(token_parts) >= 2:
            payload_b64 = token_parts[1] + "=" * (-len(token_parts[1]) % 4)
            payload = json.loads(base64.urlsafe_b64decode(payload_b64.encode("ascii")).decode("utf-8"))
            exp = payload.get("exp")
            if exp:
                expires_at = float(exp)
    except Exception:
        logging.debug("Unable to decode Envision JWT expiry for manual login; using fallback TTL.", exc_info=True)

    return {"token": token, "refreshToken": refresh_token, "expires_at": expires_at}


def envision_get_flights(token: str, date_from: datetime, date_to: datetime) -> List[Dict[str, Any]]:
    headers = {"Authorization": f"Bearer {token}"}
    offset = 0
    results: List[Dict[str, Any]] = []

    while True:
        params = {
            "dateFrom": to_rfc3339(date_from),
            "dateTo": to_rfc3339(date_to),
            "offset": offset,
            "limit": ENVISION_PAGE_LIMIT,
        }
        url = f"{ENVISION_BASE}/Flights"
        r = requests.get(url, headers=headers, params=params, timeout=60)
        r.raise_for_status()
        page = r.json() or []
        if not isinstance(page, list):
            raise RuntimeError(f"Unexpected /Flights response: {page}")
        results.extend(page)
        logging.info(f"Envision: fetched {len(page)} (offset={offset}), total={len(results)}")
        if len(page) < ENVISION_PAGE_LIMIT:
            break
        offset += ENVISION_PAGE_LIMIT

    return results

# ===========================
# APG (RocketRoute) API
# ===========================
def apg_login(email: str, password: str) -> Dict[str, str]:
    base = (APG_BASE or "").strip().rstrip("/")
    app_key = (APG_APP_KEY or "").strip()
    ver_primary = (APG_API_VERSION or "1.18").strip()
    ver_fallback = "1.14"
    email = (email or "").strip()
    password = (password or "").strip()

    if not base:
        raise RuntimeError("APG_BASE is empty. Set it in your .env (e.g., https://fly.rocketroute.com/api or https://flydev.rocketroute.com/api)")
    if not app_key:
        raise RuntimeError("APG_APP_KEY is empty. Paste the AppKey APG issued (NOT an access token) into your .env")
    if not email or not password:
        raise RuntimeError("APG_EMAIL or APG_PASSWORD is empty. Set both in your .env")

    def host_toggle(u: str) -> str:
        if "flydev.rocketroute.com" in u:
            return u.replace("flydev.rocketroute.com", "fly.rocketroute.com")
        if "fly.rocketroute.com" in u:
            return u.replace("fly.rocketroute.com", "flydev.rocketroute.com")
        return u

    candidates = [
        (base, ver_primary),
        (base, ver_fallback) if ver_primary != ver_fallback else None,
        (host_toggle(base), ver_primary),
        (host_toggle(base), ver_fallback) if ver_primary != ver_fallback else None,
    ]
    candidates = [c for c in candidates if c is not None]

    last_error = None
    for host, ver in candidates:
        url = f"{host}/login"
        headers = {
            "Authorization": f"AppKey {app_key}",
            "X-API-Version": ver,
            "Content-Type": "application/json",
            "User-Agent": "AirChathams-Bridge/1.0",
        }
        payload = {"email": email, "password": password}

        print(f"[APG] Trying login â†’ host={host} ver={ver} appkey_len={len(app_key)} email_set={bool(email)}")

        try:
            r = requests.post(url, headers=headers, json=payload, timeout=30)
        except requests.RequestException as re:
            last_error = f"Network error to {url}: {re}"
            print("[APG] ", last_error)
            continue

        ct = r.headers.get("Content-Type", "")
        if not r.ok:
            body_preview = (r.text or "")[:600]
            last_error = f"HTTP {r.status_code} (ver {ver}) CT={ct} Body={body_preview}"
            print("[APG] Login failed:", last_error)
            continue

        try:
            data = r.json()
        except Exception:
            body_preview = (r.text or "")[:600]
            last_error = f"Non-JSON response (ver {ver}) CT={ct} Body={body_preview}"
            print("[APG] Login failed:", last_error)
            continue

        status = data.get("status", {})
        if not status.get("success"):
            last_error = f"JSON error (ver {ver}): {status.get('message')} Body={data}"
            print("[APG] Login failed:", last_error)
            continue

        bearer = r.headers.get("Authorization")
        if not bearer or not bearer.startswith("Bearer "):
            access_token = data.get("data", {}).get("access_token")
            if not access_token:
                last_error = f"Success without token (ver {ver}). Body={data}"
                print("[APG] Login failed:", last_error)
                continue
            bearer = f"Bearer {access_token}"

        refresh = data.get("data", {}).get("refresh_token", "")
        print(f"[APG] Login OK on host={host} ver={ver}")
        return {"authorization": bearer, "refresh_token": refresh}

    raise RuntimeError(
        "APG login failed across all hosts/versions. "
        "Most likely causes: invalid/missing AppKey, wrong environment (prod vs dev), user not API-activated, or proxy stripping Authorization. "
        f"Last error: {last_error}"
    )

def apg_refresh(refresh_token: str) -> Dict[str, str]:
    url = f"{APG_BASE}/login"
    headers = {
        "Authorization": f"AppKey {APG_APP_KEY}",
        "X-API-Version": APG_API_VERSION,
        "Content-Type": "application/json",
    }
    payload = {"refresh_token": refresh_token}
    r = requests.post(url, headers=headers, json=payload, timeout=30)
    r.raise_for_status()
    data = r.json()
    status = data.get("status", {})
    if not status.get("success"):
        raise RuntimeError(f"APG refresh failed: {status.get('message')}")
    auth_header = r.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        access_token = data.get("data", {}).get("access_token")
        if not access_token:
            raise RuntimeError("APG refresh succeeded but no access token found")
        auth_header = f"Bearer {access_token}"
    new_refresh = data.get("data", {}).get("refresh_token", "")
    return {"authorization": auth_header, "refresh_token": new_refresh}

def apg_headers(bearer: str) -> Dict[str, str]:
    return {
        "Authorization": bearer,
        "X-API-Version": APG_API_VERSION,
        "Content-Type": "application/json",
    }

def apg_plan_edit(bearer: str, plan_payload: Dict[str, Any]) -> Dict[str, Any]:
    url = f"{APG_BASE}/plan/edit"
    headers = apg_headers(bearer)

    # ðŸ”¹ Debug payload when APG_DEBUG_PAYLOAD is enabled
    if os.getenv("APG_DEBUG_PAYLOAD", "0").lower() in ("1", "true", "yes"):
        try:
            logging.info(
                "[APG] plan/edit payload:\n%s",
                json.dumps(plan_payload, ensure_ascii=False, default=str, indent=2)[:4000],
            )
        except Exception:
            logging.info("[APG] plan/edit payload (repr): %r", plan_payload)

    r = requests.post(url, headers=headers, json=plan_payload, timeout=60)
    r.raise_for_status()
    data = r.json() or {}
    status = data.get("status", {})
    if not status.get("success", False):
        raise RuntimeError(f"APG plan/edit error: {status.get('message', 'unknown')}")
    return data

# ===========================
# Transform: Envision â†’ APG
# ===========================
def build_creation_field19(raft: dict | None, passenger_count: int, crew_count: int, is_cht: bool = True) -> dict:
    """Build the supplementary search-and-rescue details for a new plan."""
    if passenger_count < 0 or crew_count < 1 or passenger_count + crew_count > 999:
        raise ValueError("Unable to determine a valid total POB from booked passengers and assigned crew.")
    field = {"P": f"{passenger_count + crew_count:03d}"}
    if not is_cht:
        return field
    if not isinstance(raft, dict):
        raise ValueError("Life raft settings are missing for this aircraft.")
    quantity = int(raft.get("quantity", 0))
    capacity = raft.get("capacity")
    if quantity and (capacity is None or int(capacity) <= 0):
        raise ValueError("A positive total life raft capacity is required for this aircraft.")
    field.update({"DINGHIESNUMBER": str(quantity), "DINGHIESCAPACITY": str(capacity or 0), "DINGHIESCOLOR": "YELLOW", "R": "VE", "S": "M", "J": "LF"})
    return field


def reconcile_field19(plan: dict, desired: dict) -> tuple[dict, list[str]]:
    """Preserve unrelated Field 19 values while describing managed changes."""
    existing = plan.get("field19") or {}
    if not isinstance(existing, dict):
        raise ValueError("APG returned an invalid Field 19 object")
    merged = dict(existing)
    changes = []
    for key, value in desired.items():
        previous = existing.get(key)
        if str(previous if previous is not None else "") != str(value):
            changes.append(f"{key}: {previous if previous not in (None, '') else '-'} -> {value}")
        merged[key] = value
    return merged, changes


def creation_field19_for_flight(f: dict, etd: datetime, crew_count: int, all_flights: list, passenger_cache: dict) -> dict:
    """Read the same passenger source as the flight board for a new plan."""
    from ..equipment import read_config, normalize_reg
    from ..models import FlightCargoAllocation
    from ..jumpseat import load_identity, matching_indexes
    from ..views import _enrich_rows_with_dcs, _propagate_through_pax, _apply_charter_manifests
    cfg = db.session.get(AppConfig, 1)
    equipment = read_config(cfg.equipment_config_json if cfg else None)
    reg = normalize_reg(f.get("flightRegistrationDescription") or f.get("aircraftRegistration"))
    raft = (equipment.get("rafts") or {}).get(reg)
    is_cht = any(str(f.get(key) or "").strip().upper() in {"CHT", "NZCI"} for key in ("departurePlaceDescription", "arrivalPlaceDescription"))
    if is_cht and raft is None:
        raise ValueError(f"Life raft settings are missing for {reg or 'this aircraft'}.")
    if not etd:
        raise ValueError("Flight departure time is missing.")
    day = etd.astimezone(LOCAL_TZ).date()
    if day not in passenger_cache:
        rows = []
        for item in all_flights:
            departure = parse_iso(item.get("departureEstimate") or item.get("departureScheduled") or "")
            if not departure or departure.astimezone(LOCAL_TZ).date() != day:
                continue
            arrival = parse_iso(item.get("arrivalEstimate") or item.get("arrivalScheduled") or "")
            rows.append({"envision_flight_id": item.get("id"), "dep": str(item.get("departurePlaceDescription") or ""), "ades": str(item.get("arrivalPlaceDescription") or ""), "flight_number": str(item.get("flightNumberDescription") or ""), "reg": str(item.get("flightRegistrationDescription") or item.get("aircraftRegistration") or ""), "service_type": str(item.get("flightTypeDescription") or item.get("flightType") or ""), "std_nz": departure.astimezone(LOCAL_TZ), "sta_nz": arrival.astimezone(LOCAL_TZ) if arrival else None, "pax_list": [], "dcs_linked": False})
        rows.sort(key=lambda item: item["std_nz"])
        try:
            _enrich_rows_with_dcs(rows, day)
            _propagate_through_pax(rows)
            _apply_charter_manifests(rows)
            passenger_cache[day] = {str(item.get("envision_flight_id")): item for item in rows}
        except Exception:
            logging.warning("Unable to load passenger data for %s; Field 19 will use assigned crew counts", day, exc_info=True)
            passenger_cache[day] = {}
    row = passenger_cache[day].get(str(f.get("id")))
    charter_source = row and row.get("charter_manifest_linked") and "charter" in row.get("service_type", "").lower()
    if row is None or row.get("error") or not (row.get("dcs_linked") or charter_source):
        logging.warning("Passenger data unavailable for flight %s; Field 19 POB defaults to assigned crew count %s", f.get("id"), crew_count)
        return build_creation_field19(raft, 0, crew_count, is_cht=is_cht)
    passengers = row.get("pax_list") or []
    pax_count = len(passengers)
    jump = FlightCargoAllocation.query.filter_by(envision_flight_id=str(f.get("id"))).first()
    if jump and jump.jumpseat_occupied:
        identity = load_identity(jump)
        if identity:
            if len(matching_indexes(passengers, identity)) != 1:
                raise ValueError("The selected jumpseat passenger could not be uniquely matched to the booked passenger list.")
        else:
            pax_count += 1
    return build_creation_field19(raft, pax_count, crew_count, is_cht=is_cht)


def envision_to_apg_plan(f: Dict[str, Any], aircraft_id: Optional[int], pic_name: Optional[str] = None) -> Optional[Dict[str, Any]]:
    adep = to_icao(f.get("departurePlaceDescription"))
    ades = to_icao(f.get("arrivalPlaceDescription"))

    # Prefer latest estimate if present; otherwise use scheduled
    eobt_raw = f.get("departureEstimate") or f.get("departureScheduled")
    eobt = parse_iso(eobt_raw) if eobt_raw else None

    flight_no = normalize_flight_no(f.get("flightNumberDescription"))
    eet = minutes_to_eet_str(f.get("plannedFlightTime"))

    missing = []
    if not adep: missing.append("ADEP")
    if not ades: missing.append("ADES")
    if not eobt: missing.append("EOBT")
    if not aircraft_id: missing.append("aircraft_id")
    if missing:
        logging.warning(f"Skipping flight {f.get('id')} â€” missing: {', '.join(missing)}")
        return None

    plan = {
        "adep": adep,
        "ades": ades,
        "rules": DEFAULT_RULES,
        "flight_type": DEFAULT_FTYPE,
        "flight_no": flight_no,
        "route": DEFAULT_ROUTE,
        "fl": DEFAULT_FL,
        "eobt": to_rfc3339(eobt),
        "aircraft_id": aircraft_id,
    }
    if eet:
        plan["eet"] = eet
    if pic_name:
        plan["pic"] = pic_name
    return plan

# ===========================
# Main
# ===========================
def main(
    date_from_utc: Optional[Union[str, datetime]] = None,
    date_to_utc: Optional[Union[str, datetime]] = None,
    future_hours_override: Optional[int] = None,
):
    """
    One sync pass: Envision â†’ APG.

    If date_from_utc/date_to_utc are given (UTC ISO or datetime), use that exact window.
    Otherwise use env-driven rolling window and drop past flights.
    """
    import json as _json
    import hashlib, requests, os, logging
    from datetime import datetime, timedelta, timezone
    from typing import Optional, Union

    # ---------- tiny helpers (local to this function) ----------
    def _build_core(
        payload: dict,
        pic_name: str | None,
        apg_pic_id: int | None,
        pic_code: str | None,
        fo_name: str | None = None,
        cc_names: str | None = None,
        cc_empnos: str | None = None,
        cc_count: int = 0,
    ) -> dict:
        crew = payload.get("crew") or {}
        return {
            "adep": payload.get("adep"),
            "ades": payload.get("ades"),
            "eobt": payload.get("eobt"),
            "aircraft_id": payload.get("aircraft_id"),
            "flight_no": payload.get("flight_no"),
            "route": payload.get("route"),
            "fl": payload.get("fl"),
            "eet": payload.get("eet"),
            "pic_id": apg_pic_id or None,
            "pic_name": (pic_name or "").strip() or None,
            "pic_code": (pic_code or "").strip().upper() or None,
            "fo_id": crew.get("fo_id") or None,
            "fo_name": (fo_name or "").strip() or None,
            "cc_names": (cc_names or "").strip() or None,
            "cc_empnos": (cc_empnos or "").strip() or None,
            "cc_count": int(cc_count or 0),
        }


    def _fingerprint(core: dict) -> str:
        s = _json.dumps(core, sort_keys=True, separators=(",", ":"))
        return hashlib.sha1(s.encode("utf-8")).hexdigest()

    def _window_now():
        local_tz = _get_local_tz()
        now_local = datetime.now(local_tz)
        date_from_local = now_local
        future_hours = WINDOW_FUTURE_HOURS if future_hours_override is None else min(max(int(future_hours_override), 1), 336)
        date_to_local   = now_local + timedelta(hours=future_hours)
        return (now_local, date_from_local, date_to_local,
                date_from_local.astimezone(timezone.utc),
                date_to_local.astimezone(timezone.utc))

    def _apg_plan_delete(bearer: str, plan_id: int) -> dict:
        """
        Delete a plan in APG by id.
        """
        url = f"{APG_BASE.rstrip('/')}/plan/delete"
        headers = {
            "Authorization": bearer,
            "X-API-Version": APG_API_VERSION,
            "Content-Type": "application/json",
            "User-Agent": "AirChathams-Bridge/1.0",
        }
        r = requests.post(url, headers=headers, json={"id": int(plan_id)}, timeout=30)
        r.raise_for_status()
        data = r.json() or {}
        status = data.get("status", {})
        if not status.get("success", False):
            raise RuntimeError(f"APG delete failed: {status.get('message', 'unknown')}")
        return data

    # ---------- sanity checks ----------
    missing = []
    if not ENVISION_USER or not ENVISION_PASS or "<envision-host>" in (ENVISION_BASE or ""):
        missing.append("Envision (ENVISION_BASE/ENVISION_USER/ENVISION_PASS)")
    if not APG_APP_KEY or not APG_EMAIL or not APG_PASSWORD:
        missing.append("APG (APG_APP_KEY/APG_EMAIL/APG_PASSWORD)")
    if missing:
        logging.error(f"Missing config: {', '.join(missing)}")
        raise RuntimeError("Configuration incomplete")

    # ---------- window (supports overrides) ----------
    dfu = _coerce_utc(date_from_utc)
    dtu = _coerce_utc(date_to_utc)

    if dfu and dtu:
        window_from_utc = dfu
        window_to_utc = dtu
        window_from_local = window_from_utc.astimezone(_get_local_tz())
        window_to_local = window_to_utc.astimezone(_get_local_tz())
        apply_past_filter = False
    else:
        _, window_from_local, window_to_local, window_from_utc, window_to_utc = _window_now()
        apply_past_filter = False

    logging.info(
        "Fetching Envision flights (local NZ) %s â†’ %s | (UTC) %s â†’ %s",
        window_from_local.isoformat(), window_to_local.isoformat(),
        window_from_utc.isoformat(), window_to_utc.isoformat()
    )

    # ---------- cache ----------
    cache = _load_cache()  # fid -> {"fp": "...", "core": {...}, "apg_id": int, "key": (...) } OR legacy "fp" string

    # ---------- Envision ----------
    _sync_progress("Connecting to Zenith and fetching scheduled flights.")
    logging.info("Authenticating to Envisionâ€¦")
    env_auth = envision_authenticate()
    env_token = env_auth["token"]

    flights = envision_get_flights(env_token, window_from_utc, window_to_utc)
    logging.info(f"Envision flights fetched: {len(flights)}")
    _sync_progress(f"Fetched {len(flights)} scheduled flights; connecting to APG.")

    # Exact in-window filter by EOBT (UTC)
    def _eobt_utc(f):
        for k in ("departureScheduled", "departureEstimate"):
            s = f.get(k)
            if s:
                dt = parse_iso(s)
                if dt:
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    return dt.astimezone(timezone.utc)
        return None

    pre_count = len(flights)
    flights = [f for f in flights if (e := _eobt_utc(f)) and (window_from_utc <= e <= window_to_utc)]
    logging.info("After in-window filter: kept %d of %d", len(flights), pre_count)

    if apply_past_filter:
        leeway = int(os.getenv("PAST_LEEWAY_MIN", "0"))
        now_utc = datetime.now(timezone.utc)
        cutoff = now_utc - timedelta(minutes=leeway)

        pre = len(flights)
        # use your existing helper that returns a tz-aware UTC datetime
        flights = [f for f in flights if (_dt := _eobt_utc(f)) and _dt >= cutoff]

        logging.info(
            "After past-filter (cutoff %s): kept %d of %d",
            cutoff.isoformat(), len(flights), pre
        )

    # Optional testing cap
    test_limit_env = os.getenv("SYNC_TEST_LIMIT", "").strip()
    if test_limit_env:
        try:
            tlim = int(test_limit_env)
        except Exception:
            tlim = 0
    else:
        tlim = int(os.getenv("LEGACY_TEST_LIMIT", "20"))
    if tlim > 0:
        flights = flights[:tlim]
        logging.info(f"Limiting to first {len(flights)} flights for testing")

    # ---------- APG auth & lookups (always do this, even if Envision has 0 flights -> for reconciliation) ----------
    logging.info("Authenticating to APGâ€¦")
    apg_auth = apg_login(APG_EMAIL, APG_PASSWORD)
    apg_bearer = apg_auth["authorization"]
    apg_refresh_token = apg_auth.get("refresh_token", "")

    # Aircraft index
    try:
        aircraft = apg_get_aircraft_list(apg_bearer)
        logging.info(f"Loaded {len(aircraft)} aircraft from APG.")
        global _APG_AIRCRAFT_RAW, _APG_BY_REG
        _APG_AIRCRAFT_RAW = aircraft
        _APG_BY_REG = build_aircraft_index_from_apg(aircraft)
    except Exception as e:
        logging.warning(f"Could not fetch aircraft list from APG: {e}")
        _APG_AIRCRAFT_RAW, _APG_BY_REG = [], {}

    # Crew mapping
    try:
        crewcode_to_id = build_crewcode_to_id(apg_bearer)
        logging.info(f"Loaded {len(crewcode_to_id)} crew from APG.")
    except Exception as e:
        logging.warning(f"Could not fetch APG crew list: {e}")
        crewcode_to_id = {}

    # Fail closed if no complete presence list is available: an empty index
    # after an API failure could otherwise create duplicate flight plans.
    _sync_progress("Checking existing APG flight plans and possible duplicates.")
    existing_index = build_sync_presence_index(apg_bearer, window_from_utc, window_to_utc)
    _sync_progress(f"Found {len(existing_index)} APG plan matches in the search window; reconciling flights.")

    # also index by (flight_no, ADEP, ADES) to ignore EOBT when matching
    existing_index_by3: dict[tuple[str, str, str], Optional[int]] = {}
    for k, v in existing_index.items():
        if k:
            existing_index_by3[(k[0], k[1], k[2])] = v

    # --- Ignore APG plans we previously failed to delete with 'Forbidden' ---
    ignore_ids = {
        e.get("apg_id")
        for e in cache.values()
        if isinstance(e, dict) and e.get("apg_delete_forbidden") and e.get("apg_id")
    }
    if ignore_ids:
        removed = 0
        for k, pid in list(existing_index.items()):
            if pid in ignore_ids:
                existing_index.pop(k, None)
                if k:
                    existing_index_by3.pop((k[0], k[1], k[2]), None)
                removed += 1
        if removed:
            logging.info("Presence index: ignoring %d APG plans flagged delete-forbidden to allow recreate.", removed)

    # --- Reconcile deletes: Envision -> APG (runs regardless of how many flights we fetched) ---
    env_ids: set[str] = {str(f.get("id") or "") for f in flights}

    recon_scanned = recon_cand = recon_inwin = recon_noid = recon_deleted = 0

    for fid, entry in list(cache.items()):
        recon_scanned += 1

        # only consider rows our sync created (dict form with metadata)
        if not isinstance(entry, dict):
            continue

        # if Envision still returned this flight id this pass, keep it
        if fid in env_ids:
            continue

        apg_id = entry.get("apg_id")
        key    = entry.get("key")  # tuple: (flight_no, ADEP, ADES, eobt_key 'YYYY-MM-DDTHH:MMZ')

        # need at least a key (to check window) or a plan id to attempt delete
        if not key and not apg_id:
            continue

        recon_cand += 1

        # keep deletes inside the current run window
        in_window = False
        dt_for_event = None
        if key and len(key) == 4 and key[3]:
            try:
                dt_for_event = datetime.strptime(key[3], "%Y-%m-%dT%H:%MZ").replace(tzinfo=timezone.utc)
                in_window = (window_from_utc <= dt_for_event <= window_to_utc)
            except Exception:
                in_window = False

        if not in_window:
            continue
        recon_inwin += 1

        # Never delete by route alone or by an unverified/shared cache entry.
        del_id = existing_index.get(tuple(key)) if key else None
        if del_id != apg_id or sum(
            1 for e in cache.values()
            if isinstance(e, dict) and e.get("apg_id") == del_id
        ) != 1:
            del_id = None

        if not del_id:
            recon_noid += 1
            logging.debug("Reconcile skip (no id): fid=%s key=%s apg_id=%s", fid, key, apg_id)
            continue  # nothing visible to delete

        try:
            logging.info("Reconcile deleting APG plan id=%s (fid=%s key=%s)", del_id, fid, key)
            _apg_plan_delete(apg_bearer, int(del_id))
            recon_deleted += 1

            # emit a 'deleted' event for the UI/history
            _emit_flight_event(
                envision_flight_id=fid,
                flight_no=key[0] if key else None,
                adep=key[1] if key else None,
                ades=key[2] if key else None,
                eobt=dt_for_event,
                eobt_str=_fmt_local(dt_for_event),
                std=None, std_str=None,
                etd=None, etd_str=None,
                reg=None,
                aircraft_id=None,
                pic_name=None, pic_empno=None, apg_pic_id=None,
                result="deleted",
                reason="Missing from Envision â†’ removed in APG",
                warnings=None,
            )

            # tidy indexes/cache so we donâ€™t try to act on it again
            if key:
                existing_index.pop(tuple(key), None)
                existing_index_by3.pop((key[0], key[1], key[2]), None)
            entry["apg_id"] = None
            del cache[fid]

        except Exception as ex:
            msg = str(ex)
            if "forbidden" in msg.lower():
                # Mark as undeletable so we stop retrying and wonâ€™t let it block creation
                entry["apg_delete_forbidden"] = True
                # Also drop from in-memory presence indices for THIS run
                if key:
                    existing_index.pop(tuple(key), None)
                    existing_index_by3.pop((key[0], key[1], key[2]), None)
                logging.warning(
                    "APG refused delete for plan id=%s (Forbidden). Marked undeletable and ignoring for presence.",
                    del_id,
                )
                _emit_flight_event(
                    envision_flight_id=fid,
                    flight_no=(key[0] if key else None),
                    adep=(key[1] if key else None),
                    ades=(key[2] if key else None),
                    eobt=dt_for_event,
                    eobt_str=_fmt_local(dt_for_event),
                    std=None, std_str=None,
                    etd=None, etd_str=None,
                    reg=None,
                    aircraft_id=None,
                    pic_name=None, pic_empno=None, apg_pic_id=None,
                    result="skipped",
                    reason="APG refused delete (Forbidden); will ignore and allow recreate",
                    warnings=None,
                )
            else:
                logging.exception("Failed to delete APG plan id=%s for missing Envision fid=%s", del_id, fid)
                _emit_flight_event(
                    envision_flight_id=fid,
                    flight_no=(key[0] if key else None),
                    adep=(key[1] if key else None),
                    ades=(key[2] if key else None),
                    eobt=dt_for_event,
                    eobt_str=_fmt_local(dt_for_event),
                    std=None, std_str=None,
                    etd=None, etd_str=None,
                    reg=None,
                    aircraft_id=None,
                    pic_name=None, pic_empno=None, apg_pic_id=None,
                    result="failed",
                    reason="Tried to delete orphaned APG plan but failed",
                    warnings=msg[:400],
                )

    logging.info("Reconcile summary: scanned=%d candidates=%d in_window=%d no_del_id=%d deleted=%d",
                 recon_scanned, recon_cand, recon_inwin, recon_noid, recon_deleted)

    REQUIRE_PIC_IN_APG = os.getenv("REQUIRE_PIC_IN_APG", "false").lower() in ("1", "true", "yes")
    created, skipped, warnings_total = 0, 0, 0

    # ---------- If no flights to process, finish after reconciliation ----------
    if not flights:
        _save_cache(cache)
        logging.info(f"Done. Created/updated: {created}, skipped: {skipped}, APG warnings: {warnings_total}")
        return {
            "created": created,
            "skipped": skipped,
            "warnings_total": warnings_total,
            "warnings": warnings_total,
            "window_from_local": window_from_local,
            "window_to_local": window_to_local,
            "window_from_utc": window_from_utc,
            "window_to_utc": window_to_utc,
        }

    # Passenger rows are fetched only when a new plan is needed and reused per day.
    creation_passenger_cache = {}
    creation_aircraft_cache = {}
    from ..equipment import read_config
    sync_config = db.session.get(AppConfig, 1)
    field19_enabled = bool(read_config(sync_config.equipment_config_json if sync_config else None).get("field19_enabled", False))
    # ---------- process each (remaining) flight ----------
    _sync_progress(f"Checking {len(flights)} flights; results will appear as each flight is processed.")
    for f in flights:
        # Resolve crew (single Envision call per flight)
        crew_raw = None
        fid = f.get("id")
        if fid:
            try:
                crew_raw = envision_get_flight_crew(env_token, int(fid))
            except Exception as e:
                logging.warning("Could not fetch crew for flight %s: %s", fid, e)

        pic_name, pic_empno = resolve_pic_for_flight(env_token, f, crew=crew_raw)
        fo_name, fo_empno   = resolve_fo_for_flight(env_token, f, crew=crew_raw)
        cc_list             = resolve_cabincrew_for_flight(env_token, f, crew=crew_raw)  # returns [(name, empno), ...]

        # Compute timings up-front
        std_dt = parse_iso(f.get("departureScheduled") or "")
        etd_dt = parse_iso(f.get("departureEstimate") or "")
        effective_eobt = etd_dt or std_dt

        # Choose APG aircraft
        aircraft_id = choose_apg_aircraft_id_for_flight(f)
        if not aircraft_id:
            reg_raw = (f.get("flightRegistrationDescription") or "").strip() or None
            logging.warning(f"Skip flight {f.get('id')} â€” no APG aircraft match for reg {reg_raw}")

            # Try to locate the corresponding APG plan and DELETE it
            fid = str(f.get("id") or "")
            key = (
                normalize_flight_no(f.get("flightNumberDescription")),
                (to_icao(f.get("departurePlaceDescription")) or "").strip().upper(),
                (to_icao(f.get("arrivalPlaceDescription")) or "").strip().upper(),
                _canon_eobt_to_utc_min_str((effective_eobt.isoformat() if effective_eobt else None)),
            )

            prev_entry = cache.get(fid)
            saved_id = prev_entry.get("apg_id") if isinstance(prev_entry, dict) else None
            del_id = existing_index.get(key)
            if del_id != saved_id or sum(
                1 for e in cache.values()
                if isinstance(e, dict) and e.get("apg_id") == del_id
            ) != 1:
                del_id = None

            if del_id:
                try:
                    _apg_plan_delete(apg_bearer, int(del_id))
                    _emit_flight_event(
                        envision_flight_id=f.get("id"),
                        flight_no=normalize_flight_no(f.get("flightNumberDescription")),
                        adep=to_icao(f.get("departurePlaceDescription")),
                        ades=to_icao(f.get("arrivalPlaceDescription")),
                        eobt=effective_eobt,
                        eobt_str=_fmt_local(effective_eobt),
                        std=std_dt,  std_str=_fmt_local(std_dt),
                        etd=etd_dt,  etd_str=_fmt_local(etd_dt),
                        reg=reg_raw,
                        aircraft_id=None,
                        pic_name=None, pic_empno=None, apg_pic_id=None,
                        result="deleted",
                        reason="No registration in Envision â†’ removed from APG",
                        warnings=None,
                    )
                    if key:
                        existing_index.pop(key, None)
                        existing_index_by3.pop((key[0], key[1], key[2]), None)
                    if isinstance(cache.get(fid), dict):
                        cache[fid]["apg_id"] = None
                except Exception as ex:
                    logging.exception("Failed to delete APG plan id=%s for flight %s", del_id, fid)
                    _emit_flight_event(
                        envision_flight_id=f.get("id"),
                        flight_no=normalize_flight_no(f.get("flightNumberDescription")),
                        adep=to_icao(f.get("departurePlaceDescription")),
                        ades=to_icao(f.get("arrivalPlaceDescription")),
                        eobt=effective_eobt,
                        eobt_str=_fmt_local(effective_eobt),
                        std=std_dt,  std_str=_fmt_local(std_dt),
                        etd=etd_dt,  etd_str=_fmt_local(etd_dt),
                        reg=reg_raw,
                        aircraft_id=None,
                        pic_name=None, pic_empno=None, apg_pic_id=None,
                        result="failed",
                        reason="Tried to delete APG plan but failed",
                        warnings=str(ex)[:400],
                    )

            if not del_id:
                _emit_flight_event(envision_flight_id=f.get("id"), flight_no=normalize_flight_no(f.get("flightNumberDescription")), adep=to_icao(f.get("departurePlaceDescription")), ades=to_icao(f.get("arrivalPlaceDescription")), eobt=effective_eobt, reg=reg_raw, result="skipped", reason="No matching APG aircraft for registration; no plan created or updated", warnings=None)
            skipped += 1
            continue

        payload = envision_to_apg_plan(f, aircraft_id=aircraft_id, pic_name=pic_name)
        if not payload:
            missing = []
            if not to_icao(f.get("departurePlaceDescription")): missing.append("departure airport")
            if not to_icao(f.get("arrivalPlaceDescription")): missing.append("arrival airport")
            if not effective_eobt: missing.append("departure time")
            _emit_flight_event(envision_flight_id=f.get("id"), flight_no=normalize_flight_no(f.get("flightNumberDescription")), adep=to_icao(f.get("departurePlaceDescription")), ades=to_icao(f.get("arrivalPlaceDescription")), eobt=effective_eobt, reg=(f.get("flightRegistrationDescription") or "").strip().upper(), aircraft_id=aircraft_id, result="skipped", reason="Missing or unrecognised " + (", ".join(missing) or "required flight details") + "; no plan created or updated", warnings=None)
            skipped += 1
            continue

        base_evt = dict(
            envision_flight_id=f.get("id"),
            flight_no=normalize_flight_no(f.get("flightNumberDescription")),
            adep=to_icao(f.get("departurePlaceDescription")),
            ades=to_icao(f.get("arrivalPlaceDescription")),
            eobt=effective_eobt,
            eobt_str=_fmt_local(effective_eobt),
            std=std_dt,  std_str=_fmt_local(std_dt),
            etd=etd_dt,  etd_str=_fmt_local(etd_dt),
            reg=(f.get("flightRegistrationDescription") or "").strip().upper(),
            aircraft_id=(payload or {}).get("aircraft_id"),
            pic_name=pic_name,
            pic_empno=pic_empno,
            apg_pic_id=None,
        )

        # Attach APG crew IDs if available
        apg_pic_id = None
        if pic_empno:
            pic_empno = pic_empno.strip().upper()
            apg_pic_id = crewcode_to_id.get(pic_empno)

        # Start/merge crew block. Cabin crew are not APG crew/TIC; clear TIC
        # so any previous incorrect sync does not leave them there.
        crew_block = payload.get("crew", {"pic_id": 0, "fo_id": 0, "tic_id": 0})
        crew_block["tic_id"] = 0

        if apg_pic_id:
            crew_block["pic_id"] = apg_pic_id
            base_evt["apg_pic_id"] = apg_pic_id
        else:
            if REQUIRE_PIC_IN_APG and pic_empno:
                logging.warning(f"Skipping flight {f.get('id')} â€” PIC employeeNo {pic_empno} not found in APG crew.")
                skipped += 1
                _emit_flight_event(
                    **base_evt,
                    result="skipped",
                    reason="PIC not found in APG and REQUIRE_PIC_IN_APG=true",
                    warnings=None,
                )
                continue
            if pic_name and pic_empno:
                logging.warning(
                    f"No APG crew match for PIC employeeNo={pic_empno} (flight {f.get('id')}). Proceeding without crew linkage."
                )

        # --- FIRST OFFICER (FO) ---
        apg_fo_id = None
        if fo_empno:
            fo_empno = fo_empno.strip().upper()
            apg_fo_id = crewcode_to_id.get(fo_empno)
        if apg_fo_id:
            crew_block["fo_id"] = apg_fo_id
            base_evt["apg_fo_id"] = apg_fo_id
        else:
            if fo_name and fo_empno:
                logging.warning(
                    f"No APG crew match for FO employeeNo={fo_empno} (flight {f.get('id')}). Proceeding without FO linkage."
                )

        # --- CABIN CREW (CC) ---
        cc_names: list[str] = []
        cc_empnos: list[str] = []
        if cc_list:
            for cc_name, cc_empno in cc_list:
                cc_empno_norm = (cc_empno or "").strip().upper()
                cc_names.append((cc_name or "").strip())
                cc_empnos.append(cc_empno_norm)

        # Persist FO context into event/logs (for readable diffs)
        if fo_name is not None:
            base_evt["fo_name"] = fo_name
        if fo_empno is not None:
            base_evt["fo_empno"] = fo_empno

        # Persist for the UI/logs
        cc_names_text = ", ".join([name for name in cc_names if name])
        cc_empnos_text = ", ".join(cc_empnos)
        cc_count = len(cc_list or [])
        if cc_names:
            base_evt["cc_names"] = cc_names_text
            base_evt["cc_empnos"] = cc_empnos_text
            base_evt["apg_cc_ids"] = None

        # Finalize merged crew block
        payload["crew"] = crew_block


        # --- prior run state / cache ---
        fid = str(f.get("id") or "")
        prev_core = None
        prev_fp = None
        prev_apg_id = None
        prev_entry = cache.get(fid)
        if isinstance(prev_entry, dict):
            prev_core = prev_entry.get("core")
            prev_fp = prev_entry.get("fp")
            prev_apg_id = prev_entry.get("apg_id")
        elif isinstance(prev_entry, str):
            prev_fp = prev_entry  # legacy: just fp

        # current state
        new_core = _core_from(payload, pic_name, apg_pic_id, cc_names_text, cc_empnos_text)
        # Ensure FO/cabin crew are present in new_core.
        new_core["fo_id"] = crew_block.get("fo_id") or None
        new_core["fo_name"] = base_evt.get("fo_name")
        new_core["cc_names"] = cc_names_text or None
        new_core["cc_empnos"] = cc_empnos_text or None
        new_core["cc_count"] = cc_count

        core = _build_core(
            payload,
            pic_name,
            apg_pic_id,
            None,
            fo_name=base_evt.get("fo_name"),
            cc_names=cc_names_text,
            cc_empnos=cc_empnos_text,
            cc_count=cc_count,
        )  # PIC code unknown -> None
        # Ensure FO/cabin crew affect fingerprint & extra diff.
        core["fo_id"] = crew_block.get("fo_id") or None
        core["fo_name"] = base_evt.get("fo_name")
        core["cc_names"] = cc_names_text or None
        core["cc_empnos"] = cc_empnos_text or None
        core["cc_count"] = cc_count

        fp = _fingerprint(core)

        # human-readable diff (EOBT + PIC + FO/cabin crew)
        change_reason = _describe_changes(prev_core, new_core)

        # small formatter for â€œextraâ€ diffs (PIC code / AC / route / FL / FO / TIC)
        def _format_changes(old, new):
            if not old:
                return None
            def _v(x): return x if (x is not None and x != "") else "-"
            changes = []
            if old.get("pic_name") != new.get("pic_name"):
                changes.append(f"PIC: {_v(old.get('pic_name'))} -> {_v(new.get('pic_name'))}")
            if old.get("pic_code") != new.get("pic_code"):
                changes.append(f"PIC Code: {_v(old.get('pic_code'))} -> {_v(new.get('pic_code'))}")
            if old.get("aircraft_id") != new.get("aircraft_id"):
                changes.append(f"AC ID: {_v(old.get('aircraft_id'))} -> {_v(new.get('aircraft_id'))}")
            if old.get("route") != new.get("route"):
                changes.append(f"Route: {_v(old.get('route'))} -> {_v(new.get('route'))}")
            if old.get("fl") != new.get("fl"):
                changes.append(f"FL: {_v(old.get('fl'))} -> {_v(new.get('fl'))}")
            if (old.get("fo_name") or old.get("fo_id")) != (new.get("fo_name") or new.get("fo_id")):
                changes.append(f"FO: {_v(old.get('fo_name') or old.get('fo_id'))} -> {_v(new.get('fo_name') or new.get('fo_id'))}")
            return "; ".join(changes) if changes else None

        def _creation_field19():
            if crew_raw is None:
                raise ValueError("Assigned crew information is unavailable; cannot calculate POB.")
            crew_count = int(bool(pic_name or pic_empno)) + int(bool(fo_name or fo_empno)) + len(cc_list or [])
            return creation_field19_for_flight(f, effective_eobt, crew_count, flights, creation_passenger_cache)

        def _prepare_creation_fuel(create_payload):
            if aircraft_id not in creation_aircraft_cache:
                creation_aircraft_cache[aircraft_id] = apg_aircraft_get(apg_bearer, aircraft_id)
            apply_creation_reserve_fuel(create_payload, creation_aircraft_cache[aircraft_id])

        # inner push with 401-refresh and special error handling
        def _push(_payload: dict, event_result: str, reason_text: Optional[str]) -> Optional[dict]:
            nonlocal apg_bearer, apg_refresh_token, warnings_total, created, skipped, cache, core
            try:
                res = apg_plan_edit(apg_bearer, _payload)

            except RuntimeError as e:
                msg = str(e).lower()

                # Access denied on update â†’ drop id and retry as create
                if "access denied" in msg:
                    if _payload.get("id") is not None:
                        bad_id = _payload.get("id")
                        logging.error("APG plan/edit denied on update id=%s â€” retrying as CREATE (drop id)â€¦", bad_id)
                        create_payload = dict(_payload); create_payload.pop("id", None)
                        try:
                            _prepare_creation_fuel(create_payload)
                            if field19_enabled:
                                create_payload["field19"] = _creation_field19()
                            res = apg_plan_edit(apg_bearer, create_payload)
                            reason_text = (reason_text + "; " if reason_text else "") + "APG access denied on update â†’ recreated"
                            _payload = create_payload
                        except Exception:
                            skipped += 1
                            _emit_flight_event(**base_evt, result="failed",
                                               reason="Access denied on update; retry as create failed",
                                               warnings=None)
                            logging.exception("Retry as create failed after access denied")
                            return None
                    else:
                        skipped += 1
                        _emit_flight_event(**base_evt, result="failed", reason="Access denied", warnings=None)
                        logging.error("APG plan/edit denied on create â€” access denied")
                        return None

                # Invalid crew IDs can happen if APG crew_code mappings are stale.
                # Keep any other valid crew links instead of dropping the whole block.
                elif (
                    "invalid pic_id" in msg
                    or "pic id" in msg
                    or "invalid fo_id" in msg
                    or "fo id" in msg
                    or "invalid tic_id" in msg
                    or "tic id" in msg
                ):
                    crew_payload = dict((_payload.get("crew") or {}))
                    bad_fields: list[str] = []
                    if "pic" in msg:
                        bad_fields.append("pic_id")
                    if "fo" in msg:
                        bad_fields.append("fo_id")
                    if "tic" in msg:
                        bad_fields.append("tic_id")
                    if not bad_fields:
                        bad_fields = ["pic_id", "fo_id", "tic_id"]

                    bad_values = {field: crew_payload.get(field) for field in bad_fields}
                    for field in bad_fields:
                        crew_payload.pop(field, None)

                    clean_payload = dict(_payload)
                    if crew_payload:
                        clean_payload["crew"] = crew_payload
                    else:
                        clean_payload.pop("crew", None)

                    clean_core = dict(core)
                    for field in bad_fields:
                        clean_core[field] = None
                        if field == "fo_id":
                            clean_core["fo_name"] = None
                    logging.warning(
                        "APG rejected crew field(s) %s=%s; retrying with remaining crew linkage.",
                        ", ".join(bad_fields),
                        bad_values,
                    )
                    core = clean_core
                    try:
                        res = apg_plan_edit(apg_bearer, clean_payload)
                        reason_text = (
                            (reason_text + "; " if reason_text else "")
                            + f"APG rejected {', '.join(bad_fields)} -> retried without rejected crew link"
                        )
                        _payload = clean_payload
                    except Exception:
                        skipped += 1
                        _emit_flight_event(**base_evt, result="failed",
                                           reason="Invalid crew id and retry without rejected crew field failed",
                                           warnings=None)
                        logging.exception("Retry without rejected crew field failed")
                        return None
                else:
                    skipped += 1
                    _emit_flight_event(**base_evt, result="failed", reason=str(e), warnings=None)
                    logging.exception("Error pushing flight %s to APG", f.get("id"))
                    return None

            except requests.HTTPError as http_err:
                code = http_err.response.status_code if http_err.response is not None else None
                body = http_err.response.text[:500] if (http_err.response and http_err.response.text) else ""
                if code == 401 and apg_refresh_token:
                    logging.info("APG 401 â€” refreshing token and retrying onceâ€¦")
                    tokens = apg_refresh(apg_refresh_token)
                    apg_bearer = tokens["authorization"]
                    apg_refresh_token = tokens.get("refresh_token", apg_refresh_token)
                    res = apg_plan_edit(apg_bearer, _payload)
                elif code == 403 and _payload.get("id") is not None:
                    bad_id = _payload.get("id")
                    logging.error("APG HTTP 403 on update id=%s â€” retrying as CREATE (drop id)â€¦", bad_id)
                    create_payload = dict(_payload); create_payload.pop("id", None)
                    try:
                        _prepare_creation_fuel(create_payload)
                        if field19_enabled:
                            create_payload["field19"] = _creation_field19()
                        res = apg_plan_edit(apg_bearer, create_payload)
                        reason_text = (reason_text + "; " if reason_text else "") + "APG 403 on update â†’ recreated"
                        _payload = create_payload
                    except Exception:
                        skipped += 1
                        _emit_flight_event(**base_evt, result="failed",
                                           reason="HTTP 403 on update; retry as create failed",
                                           warnings=body or None)
                        logging.exception("HTTP 403 retry as create failed")
                        return None
                else:
                    skipped += 1
                    _emit_flight_event(**base_evt, result="failed",
                                       reason=f"HTTP {code if code is not None else ''}",
                                       warnings=body or None)
                    logging.exception("HTTP error pushing flight %s to APG", f.get("id"))
                    return None

            # success path
            status = res.get("status", {}) if isinstance(res, dict) else {}
            warns = status.get("warnings")
            if warns:
                warnings_total += len(warns)
                logging.warning("APG warnings for Envision flight %s: %s", f.get("id"), warns)

            created += 1  # count updates together with creates

            try:
                ret_id = _plan_id_from_row(res.get("data", {}) if isinstance(res, dict) else {})
            except Exception:
                ret_id = None

            new_key = _plan_key_from_payload(_payload)
            cache[str(fid)] = {
                "fp": _fingerprint(core),
                "core": core,
                "apg_id": ret_id if ret_id is not None else (_payload.get("id") if isinstance(_payload, dict) else None),
                "key": new_key,
            }
            if new_key:
                existing_index[new_key] = cache[str(fid)]["apg_id"]
                existing_index_by3[(new_key[0], new_key[1], new_key[2])] = cache[str(fid)]["apg_id"]

            _emit_flight_event(**base_evt,
                               result=event_result,
                               reason=reason_text or "; ".join([t for t in [change_reason, _format_changes(prev_core, core)] if t]) or "changed",
                               warnings=_json.dumps(warns) if warns else None)
            return res

        # ---------- identity & existence ----------
        key = (
            normalize_flight_no(payload["flight_no"]),
            (payload["adep"] or "").strip().upper(),
            (payload["ades"] or "").strip().upper(),
            _canon_eobt_to_utc_min_str(payload.get("eobt")),
        )

        # Presence must be on this NZ operating date. Route-only and stale cached
        # matches must not suppress creation of a missing APG flight.
        plan_id_presence = _sync_plan_id_for_key(key, existing_index, prev_apg_id)

        if plan_id_presence is not None and prev_apg_id is not None and str(plan_id_presence) != str(prev_apg_id):
            skipped += 1
            logging.warning("APG plan %s differs from cached plan %s for flight %s; manual review required", plan_id_presence, prev_apg_id, fid)
            _emit_flight_event(**base_evt, result="failed", reason="APG plan differs from saved association; manual review required", warnings=None)
            continue
        if plan_id_presence is not None and not _cached_plan_owner_is_unambiguous(
            cache, fid, int(plan_id_presence), existing_index
        ):
            skipped += 1
            logging.warning("APG plan %s has a conflicting cached owner for flight %s; manual review required", plan_id_presence, fid)
            _emit_flight_event(**base_evt, result="failed", reason="APG plan has a conflicting cached owner; manual review required", warnings=None)
            continue
        replacing_cancelled_plan = False
        if plan_id_presence is None and prev_apg_id is not None:
            try:
                cached_plan = apg_plan_get_details(apg_bearer, int(prev_apg_id))
                if _saved_delayed_plan_matches(cached_plan, int(prev_apg_id), fid, key, cache, existing_index):
                    plan_id_presence = int(prev_apg_id)
                else:
                    replacing_cancelled_plan = _cancelled_plan_can_be_replaced(cached_plan, int(prev_apg_id), fid, key, cache, existing_index)
            except Exception:
                logging.exception("Could not verify cached APG plan %s for flight %s", prev_apg_id, fid)
            if plan_id_presence is None and not replacing_cancelled_plan:
                skipped += 1
                logging.warning("Cached APG plan %s does not match flight %s; manual review required", prev_apg_id, fid)
                _emit_flight_event(**base_evt, result="failed", reason="Cached APG plan does not match; manual review required", warnings=None)
                continue
            if replacing_cancelled_plan:
                logging.info("Cached APG plan %s is cancelled; creating a replacement for flight %s", prev_apg_id, fid)

        # Visible *now* means only what presence index says (not cache)
        visible_now = plan_id_presence is not None

        plan_id_to_update = plan_id_presence

        # APG owns EET once the plan is filed.  Mirror that operational ETA
        # back to Envision without waiting for any other Envision field to
        # change, so the normal no-change shortcut below remains safe.
        existing_plan = None
        plan_fetch_error = None
        if plan_id_to_update is not None and (field19_enabled or not (f.get("arrivalLanded") or f.get("arrivalActual"))):
            try:
                existing_plan = apg_plan_get_details(apg_bearer, int(plan_id_to_update))
            except Exception as exc:
                plan_fetch_error = exc
                logging.exception("Could not fetch APG plan %s for flight %s.", plan_id_to_update, fid)
        if plan_id_to_update is not None and existing_plan is not None:
            try:
                update_envision_eta_after_apg_filing(
                    env_token, apg_bearer, f, int(plan_id_to_update), plan=existing_plan
                )
            except Exception:
                logging.exception(
                    "Could not update Envision ETA from filed APG plan %s for flight %s.",
                    plan_id_to_update, fid,
                )

        if plan_id_to_update is not None and existing_plan is None:
            skipped += 1
            _emit_flight_event(**base_evt, result="failed", reason="APG plan could not be checked; update held for review", warnings=None)
            continue

        if existing_plan is not None and _apg_plan_is_filed(existing_plan):
            if prev_apg_id is None or int(prev_apg_id) != int(plan_id_to_update):
                skipped += 1
                _emit_flight_event(**base_evt, result="failed", reason="Filed plan has no confirmed saved flight association; delay held for review", warnings=None)
                continue
            actual_key = _plan_key_from_apg_row(existing_plan)
            if _plan_id_from_row(existing_plan) != int(plan_id_to_update) or not actual_key or actual_key[:3] != key[:3]:
                skipped += 1
                _emit_flight_event(**base_evt, result="failed", reason="Filed APG plan identity or route does not match; delay held for review", warnings=None)
                continue
            try:
                delay_state, delay_detail = send_filed_delay_once(apg_bearer, existing_plan, f)
            except Exception:
                logging.exception("Unable to prepare APG delay for flight %s", fid)
                delay_state, delay_detail = "review", "Unable to prepare or record APG delay; review required."
            if delay_state == "review":
                warnings_total += 1
            else:
                skipped += 1
            _emit_flight_event(**base_evt, result="updated" if delay_state == "verified" else ("failed" if delay_state == "review" else "skipped"), reason=delay_detail, warnings=None)
            continue

        # Check the actual APG values on every run: booked POB and raft
        # settings can change without changing the crew/ETD fingerprint.
        field19_changes = []
        field19_issue = None
        if field19_enabled and plan_id_to_update is not None:
            try:
                desired = _creation_field19()
                if existing_plan is None:
                    raise RuntimeError(f"APG plan could not be fetched: {plan_fetch_error}")
                updated_field19, field19_changes = reconcile_field19(existing_plan, desired)
                if field19_changes and _apg_plan_is_filed(existing_plan):
                    field19_issue = "Field 19 differs on a filed/active plan; update it through the approved flight-plan amendment process."
                    field19_changes = []
                elif field19_changes:
                    payload["field19"] = updated_field19
            except Exception as exc:
                field19_issue = f"Field 19 not updated: {exc}"
            if field19_issue:
                warnings_total += 1
                logging.warning("Flight %s: %s", fid, field19_issue)
            elif field19_changes:
                logging.info("Flight %s Field 19 changes: %s", fid, "; ".join(field19_changes))
            else:
                logging.info("Flight %s Field 19 unchanged", fid)

        # ---------- decide: skip / update / create ----------
        # Only skip if nothing changed *and* APG confirms the plan is visible now.
        if visible_now and prev_fp and prev_fp == fp and not field19_changes:
            skipped += 1
            logging.info(f"Skip flight {fid} â€” plan confirmed visible in APG and no changes since last sync")
            _emit_flight_event(**base_evt, result="skipped", reason="no changes since last sync" + ("; Field 19 unchanged" if field19_enabled and not field19_issue else ""), warnings=field19_issue)
            continue

        if plan_id_to_update is not None:
            payload["id"] = int(plan_id_to_update)
            reason_parts = [t for t in [change_reason, _format_changes(prev_core, core)] if t]
            if field19_changes:
                reason_parts.append("Field 19 updated")
                reason_parts.extend(field19_changes)
            if field19_issue:
                reason_parts.append(field19_issue)
            reason_text = "; ".join(reason_parts) or "changed"
            res = _push(payload, event_result="updated", reason_text=reason_text)
            if res is not None:
                log_add = f" Changes: {reason_text}" if reason_text else ""
                logging.info(f"APG plan updated for flight {f.get('id')} ({payload['flight_no']}).{log_add}")
        else:
            payload.pop("id", None)
            try:
                _prepare_creation_fuel(payload)
                if field19_enabled:
                    payload["field19"] = _creation_field19()
                    logging.info("Flight %s Field 19 on creation: %s", fid, payload["field19"])
            except Exception as exc:
                skipped += 1
                logging.warning("Cannot prepare flight %s for creation: %s", fid, exc)
                _emit_flight_event(**base_evt, result="failed", reason=f"Flight creation not prepared: {exc}", warnings=None)
                continue
            creation_reason = "Field 19: " + "; ".join(f"{key}: {value}" for key, value in payload["field19"].items()) if field19_enabled else None
            if replacing_cancelled_plan:
                creation_reason = f"Replaced cancelled APG plan {prev_apg_id}" + (f"; {creation_reason}" if creation_reason else "")
            res = _push(payload, event_result="created", reason_text=creation_reason)
            if res is not None:
                logging.info(f"APG plan created for flight {f.get('id')} ({payload['flight_no']})")

    _save_cache(cache)
    logging.info(f"Done. Created/updated: {created}, skipped: {skipped}, APG warnings: {warnings_total}")

    return {
        "created": created,
        "skipped": skipped,
        "warnings_total": warnings_total,
        "warnings": warnings_total,  # alias for UI
        "window_from_local": window_from_local,
        "window_to_local": window_to_local,
        "window_from_utc": window_from_utc,
        "window_to_utc": window_to_utc,
    }

# ---------------------------
# APG aircraft & crew helpers
# ---------------------------
def apg_get_aircraft_list(bearer: str) -> list[dict]:
    """
    Fetch aircraft from APG and return a list of dicts.
    Tries both /aircraft/list and /data/aircraft/list.
    """
    headers = {
        "Authorization": bearer,
        "X-API-Version": APG_API_VERSION,
        "Content-Type": "application/json",
        "User-Agent": "AirChathams-Bridge/1.0",
    }
    bases = [APG_BASE.rstrip("/")]
    paths = ["/aircraft/list", "/data/aircraft/list"]

    last_err = None
    for base in bases:
        for path in paths:
            url = f"{base}{path}"
            try:
                r = requests.get(url, headers=headers, timeout=30)
                if not r.ok:
                    last_err = f"{url} -> HTTP {r.status_code} {r.text[:300]}"
                    continue
                data = r.json()
                # Common shapes:
                # {"status":{"success":true},"data":[...]}  OR  [...]
                if isinstance(data, dict) and "data" in data:
                    return data.get("data") or []
                if isinstance(data, list):
                    return data
            except Exception as e:
                last_err = f"{url} -> {e}"
                continue
    raise RuntimeError(f"Could not fetch aircraft list from APG. Last error: {last_err}")


def apg_get_crew_list(bearer: str) -> list[dict]:
    """
    /crew/list (usually POST, some tenants allow GET).
    Returns list of crew rows (id, crew_code, ...).
    """
    url = f"{APG_BASE.rstrip('/')}/crew/list"
    headers = {
        "Authorization": bearer,
        "X-API-Version": APG_API_VERSION,
        "Content-Type": "application/json",
        "User-Agent": "AirChathams-Bridge/1.0",
    }
    r = requests.post(url, headers=headers, json={}, timeout=30)
    if not r.ok:
        r = requests.get(url, headers=headers, timeout=30)
        r.raise_for_status()
    else:
        r.raise_for_status()

    data = r.json()
    if isinstance(data, dict) and "data" in data:
        return data["data"] or []
    if isinstance(data, list):
        return data
    raise RuntimeError(f"Unexpected /crew/list response: {data}")


def build_crewcode_to_id(bearer: str) -> dict[str, int]:
    crew = apg_get_crew_list(bearer)
    mapping: dict[str, int] = {}
    for c in crew:
        code = (c.get("crew_code") or "").strip().upper()
        cid = c.get("id")
        if code and cid:
            try:
                mapping[code] = int(cid)
            except Exception:
                pass
    return mapping

def _first(d: dict, *keys: str):
    """Return first present/non-empty value from possible keys."""
    for k in keys:
        if k in d and d[k] not in (None, ""):
            return d[k]
    lower_map = {str(k).lower(): v for k, v in d.items()}
    for k in keys:
        val = lower_map.get(str(k).lower())
        if val not in (None, ""):
            return val
    return None


def _plan_row_dicts(row: dict):
    yield row
    by_lower = {str(k).lower(): v for k, v in row.items()}
    for key in ("route", "plan", "flight", "data"):
        nested = row.get(key)
        if nested is None:
            nested = by_lower.get(key)
        if isinstance(nested, dict):
            yield nested


def _first_any(row: dict, *keys: str):
    for source in _plan_row_dicts(row):
        val = _first(source, *keys)
        if val not in (None, ""):
            return val
    return None


def _canon_eobt_to_utc_min_str(dt_or_str: Optional[Union[str, int, float, datetime]]) -> Optional[str]:
    """
    Canonical UTC minute key 'YYYY-MM-DDTHH:MMZ'.
    - Accepts ISO strings, epoch seconds, or datetime.
    - If naive, assume LOCAL_TZ (APG list often returns local times).
    """
    if dt_or_str is None:
        return None
    try:
        if isinstance(dt_or_str, (int, float)):
            dt = datetime.fromtimestamp(float(dt_or_str), tz=timezone.utc)
        elif isinstance(dt_or_str, str):
            s = dt_or_str.strip()
            if s.endswith("Z"):
                s = s[:-1] + "+00:00"
            try:
                dt = datetime.fromisoformat(s)
            except ValueError:
                return None
        else:
            dt = dt_or_str

        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_get_local_tz())  # <-- assume local NZ for APG list rows
        dt = dt.astimezone(timezone.utc).replace(second=0, microsecond=0)
        return dt.strftime("%Y-%m-%dT%H:%MZ")
    except Exception:
        return None


def _parse_apg_date_value(value) -> Optional[date]:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    s = str(value).strip()
    if not s:
        return None
    if "T" in s:
        key = _canon_eobt_to_utc_min_str(s)
        dt = _utc_min_dt_from_key(key)
        return dt.date() if dt else None
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%m/%d/%Y", "%b %d, %Y", "%B %d, %Y", "%d %b %Y", "%d %B %Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def _parse_apg_time_value(value) -> Optional[tuple[int, int, bool]]:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return (value.hour, value.minute, value.tzinfo is not None)
    if not isinstance(value, str) and hasattr(value, "hour") and hasattr(value, "minute"):
        return (value.hour, value.minute, value.tzinfo is not None)
    s = str(value).strip().upper()
    if not s:
        return None
    is_local = s.endswith("L") or "LOCAL" in s
    s = s.replace("UTC", "").replace("(Z)", "").replace("Z", "").replace("LOCAL", "").rstrip("L").strip()
    m = re.search(r"(\d{1,2})(?::?(\d{2}))?", s)
    if not m:
        return None
    hour = int(m.group(1))
    minute = int(m.group(2) or 0)
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        return None
    return (hour, minute, is_local)


def _apg_plan_eobt_key_from_row(row: dict) -> Optional[str]:
    eobt_raw = _first_any(
        row,
        "eobt", "eobt_utc", "eobtUtc", "eobt_local", "eobtLocal",
        "off_block_time", "off_block_time_utc", "offBlockTime", "offBlockTimeUtc",
        "etd", "etd_utc", "std", "std_utc", "departure_time", "departureTime",
    )
    eobt_key = _canon_eobt_to_utc_min_str(eobt_raw)
    if eobt_key:
        return eobt_key

    date_raw = _first_any(
        row,
        "date_of_flight", "dateOfFlight", "flight_date", "flightDate",
        "dof", "date", "utc_date", "utcDate",
    )
    time_raw = _first_any(
        row,
        "eobt_time_utc", "eobtTimeUtc", "time_utc", "timeUtc",
        "eobt_time", "eobtTime", "time", "utc_time", "utcTime",
    )
    day = _parse_apg_date_value(date_raw)
    parsed_time = _parse_apg_time_value(time_raw)
    if not day or not parsed_time:
        return None
    hour, minute, is_local = parsed_time
    tz = _get_local_tz() if is_local else timezone.utc
    dt = datetime(day.year, day.month, day.day, hour, minute, tzinfo=tz)
    return _canon_eobt_to_utc_min_str(dt)



def _plan_key_from_apg_row(row: dict) -> Optional[tuple[str, str, str, Optional[str]]]:
    """
    Extracts the matching key tuple from an APG plan row:
      (flight_no_norm, ADEP, ADES, EOBT_key)
    """
    flight_no = normalize_flight_no(_first_any(
        row,
        "flight_no", "flightNo", "flight_number", "flightNumber",
        "flight", "callsign", "callSign",
    ) or "")
    adep = (to_icao(_first_any(
        row,
        "adep", "dep", "from", "origin", "departure",
        "departure_aerodrome", "departureAerodrome",
    )) or "").strip().upper()
    ades = (to_icao(_first_any(
        row,
        "ades", "dest", "to", "destination", "arrival",
        "arrival_aerodrome", "arrivalAerodrome",
    )) or "").strip().upper()
    eobt_key = _apg_plan_eobt_key_from_row(row)

    if not flight_no or not adep or not ades or not eobt_key:
        return None
    return (flight_no, adep, ades, eobt_key)


def _plan_key_from_payload(payload: dict) -> Optional[tuple[str, str, str, Optional[str]]]:
    return (
        normalize_flight_no(payload.get("flight_no")),
        (payload.get("adep") or "").strip().upper(),
        (payload.get("ades") or "").strip().upper(),
        _canon_eobt_to_utc_min_str(payload.get("eobt")),
    )


def build_existing_plan_keyset(bearer: str,
                               window_from_utc: datetime,
                               window_to_utc: datetime) -> set[tuple[str, str, str, Optional[str]]]:
    """
    Get a set of plan keys currently in APG and within our window.
    We do NOT care about status; we only dedupe by identity.
    """
    plans = apg_get_plan_list(bearer, page_size=200, after=None)
    existing: set[tuple[str, str, str, Optional[str]]] = set()
    kept = 0

    for p in plans:
        key = _plan_key_from_apg_row(p)
        if not key:
            continue
        # Filter to our time window by decoding EOBT key back to dt
        eobt_key = key[3]
        try:
            dt = datetime.strptime(eobt_key, "%Y-%m-%dT%H:%MZ").replace(tzinfo=timezone.utc) if eobt_key else None
        except Exception:
            dt = None
        if dt and window_from_utc <= dt <= window_to_utc:
            existing.add(key)
            kept += 1

    logging.info(f"APG plan list fetched: {len(plans)} rows (kept {kept} within window)")
    return existing

# --- Adapter for Flask GUI/API (unchanged, but keep for completeness) ---
def run_sync_once_return_summary(
    date_from_utc: Optional[Union[str, datetime]] = None,
    date_to_utc: Optional[Union[str, datetime]] = None,
    future_hours_override: Optional[int] = None,
    event_callback=None,
    window_callback=None,
    progress_callback=None,
) -> dict:
    """
    Calls main() and returns a simple summary dict for the GUI/history.
    Accepts optional UTC overrides (ISO string or datetime) for the window.
    """
    events = []
    logging.info(f"Manual override received: from={date_from_utc} to={date_to_utc}")

    # Compute the same window main() will use, for metadata in error cases
    try:
        dfu = _coerce_utc(date_from_utc)
        dtu = _coerce_utc(date_to_utc)
        if dfu and dtu:
            window_from_utc = dfu
            window_to_utc = dtu
            window_from_local = window_from_utc.astimezone(_get_local_tz())
            window_to_local = window_to_utc.astimezone(_get_local_tz())
        else:
            local_tz = _get_local_tz()
            now_local = datetime.now(local_tz)
            window_from_local = now_local
            future_hours = WINDOW_FUTURE_HOURS if future_hours_override is None else min(max(int(future_hours_override), 1), 336)
            window_to_local   = now_local + timedelta(hours=future_hours)
            window_from_utc = window_from_local.astimezone(timezone.utc)
            window_to_utc   = window_to_local.astimezone(timezone.utc)
    except Exception:
        window_from_local = window_to_local = window_from_utc = window_to_utc = None

    if window_callback:
        window_callback(window_from_local, window_to_local, window_from_utc, window_to_utc)
    callback_token = _SYNC_EVENT_CALLBACK.set(event_callback)
    events_token = _SYNC_EVENT_LIST.set(events)
    progress_token = _SYNC_PROGRESS_CALLBACK.set(progress_callback)
    created = skipped = warnings_total = None
    try:
        import io, re
        buf = io.StringIO()
        handler = logging.StreamHandler(buf)
        root = logging.getLogger()
        root.addHandler(handler)
        try:
            summary = main(
                date_from_utc=date_from_utc,
                date_to_utc=date_to_utc,
                future_hours_override=future_hours_override,
            )
        finally:
            root.removeHandler(handler)

        # If main returned a proper summary, just return it augmented with log tail
        text = buf.getvalue()
        if isinstance(summary, dict):
            summary["ok"] = True
            summary["log_tail"] = text[-4000:]
            summary["flights"] = events
            return summary

        # Fallback: parse counts from log
        m = re.search(r"Created/updated:\s*(\d+),\s*skipped:\s*(\d+),\s*APG warnings:\s*(\d+)", text)
        if m:
            created = int(m.group(1)); skipped = int(m.group(2)); warnings_total = int(m.group(3))
        return {
            "ok": True,
            "created": created,
            "skipped": skipped,
            "warnings": warnings_total,
            "log_tail": text[-4000:],
            "flights": events,
            "window_from_local": window_from_local,
            "window_to_local": window_to_local,
            "window_from_utc": window_from_utc,
            "window_to_utc": window_to_utc,
        }

    except Exception as e:
        import traceback
        error_trace = traceback.format_exc()
        logging.exception("run_sync_once_return_summary failed")
        return {
            "ok": False,
            "error": str(e),
            "log_tail": (buf.getvalue() if "buf" in locals() else "")[-12000:] + "\n" + error_trace[-8000:],
            "flights": events,
            "window_from_local": window_from_local,
            "window_to_local": window_to_local,
            "window_from_utc": window_from_utc,
            "window_to_utc": window_to_utc,
        }
    finally:
        _SYNC_EVENT_CALLBACK.reset(callback_token)
        _SYNC_EVENT_LIST.reset(events_token)
        _SYNC_PROGRESS_CALLBACK.reset(progress_token)

# ---------------------------
# APG: plan get + pax update
# ---------------------------

def apg_plan_get(bearer: str, plan_id: int) -> dict:
    """
    Fetch a single APG plan by id.
    Docs show GET with JSON body, but POST works consistently
    (same pattern as /plan/list and /plan/edit).
    """
    url = f"{APG_BASE.rstrip('/')}/plan/get"
    headers = {
        "Authorization": bearer,
        "X-API-Version": APG_API_VERSION,
        "Content-Type": "application/json",
        "User-Agent": "AirChathams-Bridge/1.0",
    }
    payload = {"id": int(plan_id)}
    r = requests.post(url, headers=headers, json=payload, timeout=30)
    r.raise_for_status()
    data = r.json() or {}
    status = data.get("status", {})
    if not status.get("success", False):
        raise RuntimeError(f"APG plan/get error: {status.get('message', 'unknown')}")
    return data.get("data") or {}

def apg_plan_ofp(bearer: str, plan_id: int) -> dict:
    """
    Fetch APG OFP / fuel summary data for a single plan.
    Used to derive TOW / LDW style figures for the cargo modal.
    """
    url = f"{APG_BASE.rstrip('/')}/plan/ofp"
    headers = {
        "Authorization": bearer,
        "X-API-Version": APG_API_VERSION,
        "Content-Type": "application/json",
        "User-Agent": "AirChathams-Bridge/1.0",
    }
    payload = {"id": int(plan_id)}
    r = requests.post(url, headers=headers, json=payload, timeout=60)
    r.raise_for_status()
    data = r.json() or {}
    status = data.get("status", {})
    if not status.get("success", False):
        raise RuntimeError(f"APG plan/ofp error: {status.get('message', 'unknown')}")
    return data.get("data") or {}


class _APGRouteFormParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.in_route_form = False
        self.form_depth = 0
        self.pairs: list[tuple[str, str]] = []
        self._textarea_name: Optional[str] = None
        self._textarea_text: list[str] = []
        self._select_name: Optional[str] = None
        self._select_options: list[tuple[str, bool, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, Optional[str]]]) -> None:
        tag = tag.lower()
        attr = {k: (v if v is not None else "") for k, v in attrs}
        if tag == "form" and attr.get("id") == "route-form":
            self.in_route_form = True
            self.form_depth = 1
        elif self.in_route_form and tag == "form":
            self.form_depth += 1

        if not self.in_route_form:
            return

        if tag == "input":
            name = attr.get("name")
            if not name:
                return
            input_type = (attr.get("type") or "").lower()
            if input_type in {"checkbox", "radio"} and "checked" not in attr:
                return
            self.pairs.append((name, attr.get("value", "")))
        elif tag == "textarea":
            self._textarea_name = attr.get("name") or None
            self._textarea_text = []
        elif tag == "select":
            self._select_name = attr.get("name") or None
            self._select_options = []
        elif tag == "option" and self._select_name:
            self._select_options.append((attr.get("value", ""), "selected" in attr, ""))

    def handle_data(self, data: str) -> None:
        if self._textarea_name:
            self._textarea_text.append(data)
        if self._select_name and self._select_options:
            value, selected, text = self._select_options[-1]
            self._select_options[-1] = (value, selected, text + data)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if not self.in_route_form:
            return
        if tag == "textarea" and self._textarea_name:
            self.pairs.append((self._textarea_name, "".join(self._textarea_text)))
            self._textarea_name = None
            self._textarea_text = []
        elif tag == "select" and self._select_name:
            selected = [opt for opt in self._select_options if opt[1]]
            if not selected and self._select_options:
                selected = [self._select_options[0]]
            for value, _is_selected, text in selected:
                self.pairs.append((self._select_name, value if value != "" else text.strip()))
            self._select_name = None
            self._select_options = []
        elif tag == "form":
            self.form_depth -= 1
            if self.form_depth <= 0:
                self.in_route_form = False


def _apg_web_base_url() -> str:
    parsed = urlparse(APG_BASE)
    if not parsed.scheme or not parsed.netloc:
        return "https://fly.rocketroute.com"
    return f"{parsed.scheme}://{parsed.netloc}"


def apg_plan_runway_analysis(plan_id: int) -> dict:
    """
    Pull the same APG Runway Analysis JSON used by the APG route page.
    /plan/get exposes selected runways, but the calculated limits are loaded
    by APG's web route page via /route/ajaxrunwayanalysis.
    """
    if not APG_EMAIL or not APG_PASSWORD:
        raise RuntimeError("APG_EMAIL/APG_PASSWORD are required for runway analysis")

    base = _apg_web_base_url()
    session = requests.Session()
    route_id = int(plan_id)
    login_resp = session.post(
        f"{base}/login",
        data={
            "then": f"/route/{route_id}",
            "formData[login]": APG_EMAIL,
            "formData[pwd]": APG_PASSWORD,
            "formData[keep_logged]": "1",
        },
        timeout=60,
        allow_redirects=True,
    )
    login_resp.raise_for_status()
    if "sign-in-form" in (login_resp.text or ""):
        raise RuntimeError("APG web login failed for runway analysis")

    route_resp = login_resp
    if f"/route/{route_id}" not in (route_resp.url or ""):
        route_resp = session.get(f"{base}/route/{route_id}", timeout=60)
        route_resp.raise_for_status()

    parser = _APGRouteFormParser()
    parser.feed(route_resp.text or "")
    form_pairs = parser.pairs
    if not form_pairs:
        raise RuntimeError("APG route form not found for runway analysis")

    form_values = dict(form_pairs)
    rwa_json = form_values.get("formData[rwaData]")
    if not rwa_json:
        raise RuntimeError("APG route form did not include runway-analysis options")

    perf_resp = session.post(
        f"{base}/route/ajaxrunwayanalysis/action/getPerformanceTail",
        data=form_pairs,
        timeout=60,
    )
    perf_resp.raise_for_status()
    perf = perf_resp.json() or {}
    if not perf.get("success"):
        raise RuntimeError(f"APG runway-analysis performance error: {perf.get('message') or perf.get('error') or 'unknown'}")

    perf_data = perf.get("data") or {}
    ra_payload = {
        "rwaOptions": json.loads(rwa_json),
        "performance": {
            "default": perf_data.get("defaultPerformance"),
            "units": ((perf_data.get("performance") or {}).get("units") or {}),
        },
    }
    runways_resp = session.post(
        f"{base}/route/ajaxrunwayanalysis/action/getRunwaysInfo",
        data=form_pairs + [("ra_data", json.dumps(ra_payload))],
        timeout=90,
    )
    runways_resp.raise_for_status()
    runways = runways_resp.json() or {}
    if not runways.get("success"):
        raise RuntimeError(f"APG runway-analysis error: {runways.get('message') or runways.get('error') or 'unknown'}")
    return runways.get("data") or {}


def apg_aircraft_get(bearer: str, aircraft_id: int) -> dict:
    """
    Fetch APG aircraft details, including massAndBalance limits, for a customer aircraft.
    """
    url = f"{APG_BASE.rstrip('/')}/aircraft/get"
    headers = {
        "Authorization": bearer,
        "X-API-Version": APG_API_VERSION,
        "Content-Type": "application/json",
        "User-Agent": "AirChathams-Bridge/1.0",
    }
    payload = {"aircraft_id": int(aircraft_id)}
    r = requests.post(url, headers=headers, json=payload, timeout=60)
    r.raise_for_status()
    data = r.json() or {}
    status = data.get("status", {})
    if not status.get("success", False):
        raise RuntimeError(f"APG aircraft/get error: {status.get('message', 'unknown')}")
    return data.get("data") or {}

def build_pax_payload_for_plan(
    plan: dict,
    pax_ad: int,
    pax_chd: int,
    pax_inf: int,
    bags_kg: float,
) -> dict:
    """
    Build a /plan/edit payload that:
      * preserves existing plan structure
      * updates baggage mass in massAndBalance

    NOTE:
    We NO LONGER add custom keys like PAX_ADT / PAX_CHD / PAX_INF in field19,
    because APG rejects unknown item names.
    """

    pax_ad   = int(pax_ad or 0)
    pax_chd  = int(pax_chd or 0)
    pax_inf  = int(pax_inf or 0)
    bags_kg  = float(bags_kg or 0.0)
    # pax_total = pax_ad + pax_chd + pax_inf  # not used anymore

    payload: dict = {
        "id": int(plan.get("id") or 0),
    }

    # --- field19: keep EXACTLY what APG already has ---
    orig_f19 = plan.get("field19") or {}
    if orig_f19:
        payload["field19"] = dict(orig_f19)

    # --- massAndBalance: only touch the baggage station ---
    mb = plan.get("massAndBalance") or {}
    loading = mb.get("loading") or []
    new_loading = []

    for st in loading:
        st = dict(st)  # shallow copy
        label = (st.get("label") or "").strip().lower()
        if label == "baggage":
            cl = dict(st.get("customLoad") or {})
            cl["mass"] = bags_kg  # total checked baggage in kg
            st["customLoad"] = cl
        new_loading.append(st)

    if new_loading:
        payload["massAndBalance"] = {
            "loading": new_loading,
            "fuelMass": mb.get("fuelMass", 0),
        }

    return payload


def apg_plan_get_details(bearer: str, plan_id: int) -> dict:
    return apg_plan_get(bearer, plan_id)


def update_apg_plan_from_dcs_row(
    bearer: str,
    plan_id: int,
    dcs_flight: dict,
    cargo_loads: list[dict] | None = None,
    cargo_station_label: str | None = None,
    cargo_mass_kg: float | None = None,
    seat_freight_loads: list[dict] | None = None,
    passenger_weights: dict[str, float] | None = None,
    jumpseat_load: float | None = None,
    equipment_loads: dict[str, float] | None = None,
    preview_only: bool = False,
) -> dict:
    """
    Update an APG plan's massAndBalance.loading[] from a single Zenith DCS flight.

    - Pull the current plan via apg_plan_get()
    - Apply DCS passengers -> 'Passenger {Seat}' rows (mass + pob_count)
    - Optionally update 'Baggage' station mass from Passenger.BaggageWeight
    - Optionally update cargo/hold stations from manually allocated baggage+freight
    - Log a detailed DEBUG block BEFORE calling plan/edit so we can see exactly
      what is being sent into APG.

    If preview_only=True:
      -> returns {"payload": <edit_payload>, "debug": <summary>} and DOES NOT
         call apg_plan_edit.

    If preview_only=False:
      -> logs the same debug and then calls apg_plan_edit(), returning the
         raw APG response.
    """
    logger = logging.getLogger(__name__)

    # --- 1) Get current plan from APG ---
    plan = apg_plan_get(bearer, plan_id)

    mb = plan.get("massAndBalance") or {}
    loading = mb.get("loading") or []

    # shallow copies so we don't mutate the original APG response object
    loading = [dict(st) for st in loading]

    # --- 2) Apply DCS passengers onto APG passenger rows ---
    aircraft_reg = _extract_aircraft_reg(dcs_flight, plan)
    apply_dcs_passengers_to_apg_rows(loading, dcs_flight, aircraft_reg=aircraft_reg, passenger_weights=passenger_weights)
    if jumpseat_load is not None:
        stations = [st for st in loading if str(st.get("label") or "").strip().lower() in {"jumpseat", "observer"}]
        if len(stations) != 1:
            raise ValueError("APG plan must contain exactly one Jumpseat station or Observer station")
        stations[0]["items"] = []
        load = stations[0].setdefault("customLoad", {})
        load.update(mass=float(jumpseat_load), pob_count=1 if jumpseat_load > 0 else 0)
        load.setdefault("volume", 0)

    # Seat-bag freight is persisted separately from DCS passengers and added
    # after passenger weights have reset the APG loading stations.
    freight_by_seat: dict[str, float] = {}
    for item in seat_freight_loads or []:
        seat = _normalise_seat_code(item.get("seat") if isinstance(item, dict) else None)
        try:
            mass = float(item.get("mass_kg") or 0.0) if isinstance(item, dict) else 0.0
        except (TypeError, ValueError):
            mass = 0.0
        if seat and mass > 0:
            freight_by_seat[seat] = mass
    if freight_by_seat:
        if _is_atr_row_loading_layout(loading, aircraft_reg):
            freight_by_row: dict[str, float] = {}
            for seat, mass in freight_by_seat.items():
                row_label = _seat_row_label(seat)
                if row_label:
                    freight_by_row[row_label.lower()] = freight_by_row.get(row_label.lower(), 0.0) + mass
            for station in loading:
                label = str(station.get("label") or "").strip().lower()
                if label in freight_by_row:
                    load = station.setdefault("customLoad", {})
                    load["mass"] = float(load.get("mass") or 0.0) + freight_by_row[label]
        else:
            for station in loading:
                label = str(station.get("label") or "").strip()
                if not label.startswith("Passenger "):
                    continue
                seat = _normalise_seat_code(label.split(" ", 1)[1])
                if seat in freight_by_seat:
                    load = station.setdefault("customLoad", {})
                    load["mass"] = float(load.get("mass") or 0.0) + freight_by_seat[seat]

    # --- 3) Optional baggage update from DCS ---
    total_bags_kg = 0.0
    for p in (dcs_flight or {}).get("Passengers") or []:
        if not is_dcs_passenger_boarded_or_flown(p):
            continue
        try:
            total_bags_kg += float(p.get("BaggageWeight") or 0)
        except (TypeError, ValueError):
            pass

    manual_cargo_loads = cargo_loads or []

    if total_bags_kg and not manual_cargo_loads:
        for st in loading:
            label = (st.get("label") or "").strip().lower()
            if label == "baggage":
                cl = st.setdefault("customLoad", {})
                cl["mass"] = total_bags_kg
                cl.setdefault("volume", 0)
                cl.setdefault("pob_count", 0)
                break

    # --- 3b) Optional cargo station updates from manual allocations ---
    if not manual_cargo_loads and cargo_station_label:
        # Backward-compatible path for the temporary single-station UI.
        manual_cargo_loads = [
            {
                "label": cargo_station_label,
                "baggage_kg": float(cargo_mass_kg if cargo_mass_kg is not None else total_bags_kg or 0.0),
                "freight_kg": 0.0,
            }
        ]

    is_atr_row_layout = _is_atr_row_loading_layout(loading, aircraft_reg=aircraft_reg)

    def _is_atr_row_station_label(label: str) -> bool:
        return bool(re.match(r"^Row\s+\d+$", str(label or "").strip(), re.IGNORECASE))

    def _is_cargo_station_label(label: str) -> bool:
        txt = (label or "").strip().lower()
        if not txt:
            return False
        if re.fullmatch(r"zone\s*a", txt) or any(key in txt for key in ("cargo", "hold", "baggage")):
            return True
        return is_atr_row_layout and _is_atr_row_station_label(label)

    cargo_load_map: dict[str, dict[str, float | str]] = {}
    for entry in manual_cargo_loads:
        if not isinstance(entry, dict):
            continue
        label_raw = str(entry.get("label") or "").strip()
        if not label_raw:
            continue
        try:
            baggage_kg = float(entry.get("baggage_kg") or 0.0)
        except (TypeError, ValueError):
            baggage_kg = 0.0
        try:
            freight_kg = float(entry.get("freight_kg") or 0.0)
        except (TypeError, ValueError):
            freight_kg = 0.0

        cargo_load_map[label_raw.lower()] = {
            "label": label_raw,
            "baggage_kg": baggage_kg,
            "freight_kg": freight_kg,
            "total_kg": baggage_kg + freight_kg,
        }

    if cargo_load_map:
        cargo_labels_seen: list[str] = []
        applied_cargo_labels: set[str] = set()

        for st in loading:
            label_raw = (st.get("label") or "").strip()
            if not _is_cargo_station_label(label_raw):
                continue

            cargo_labels_seen.append(label_raw)
            cl = st.setdefault("customLoad", {})
            cl.setdefault("volume", 0)
            cl.setdefault("pob_count", 0)

            mapped = cargo_load_map.get(label_raw.lower())
            if mapped:
                if is_atr_row_layout and _is_atr_row_station_label(label_raw):
                    # ATR row stations already contain passenger weight from DCS.
                    # Manual row freight is additional weight, not a replacement.
                    cl["mass"] = float(cl.get("mass") or 0.0) + float(mapped["total_kg"])
                else:
                    cl["mass"] = float(mapped["total_kg"])
                applied_cargo_labels.add(label_raw.lower())
            else:
                # Clear omitted cargo stations so APG reflects the current manual split.
                if not (is_atr_row_layout and _is_atr_row_station_label(label_raw)):
                    cl["mass"] = 0.0

        missing = sorted(set(cargo_load_map.keys()) - applied_cargo_labels)
        if missing:
            logger.warning(
                "[APG] Some requested cargo stations were not found on plan %s. Missing=%s Available=%s",
                plan_id,
                missing,
                cargo_labels_seen,
            )

    # Equipment uses its own APG stations, separate from cargo holds.
    for label, mass in (equipment_loads or {}).items():
        matches = [st for st in loading if str(st.get("label") or "").strip().casefold() == label.casefold()]
        if not matches and not mass:
            continue
        if len(matches) != 1:
            raise ValueError(f"APG plan must contain exactly one {label} station for the automatic load")
        matches[0]["items"] = []
        load = matches[0].setdefault("customLoad", {})
        load.update(mass=float(mass), pob_count=0)
        load.setdefault("volume", 0)

    # --- 4) Build the minimal plan/edit payload ---
    edit_payload: Dict[str, Any] = {
        "id": int(plan_id),
        "massAndBalance": {
            "loading": loading,
            "fuelMass": mb.get("fuelMass", 0),
        },
    }

    # Draft edits require the aircraft ID; APG accepts a minimal mass-and-balance
    # update without it only after the plan has left draft status.
    if str(plan.get("stage") or plan.get("status") or "").strip().lower() == "draft":
        aircraft_id = plan.get("aircraft_id") or plan.get("aircraftId")
        if not aircraft_id:
            raise ValueError("APG draft plan has no aircraft ID; unable to update its load.")
        edit_payload["aircraft_id"] = aircraft_id

    # --- 5) Build a debug summary so we can see what happened ---

    # 5a) DCS pax summary (with proper names)
    dcs_pax_summary: list[dict] = []
    raw_pax = [
        p for p in ((dcs_flight or {}).get("Passengers") or [])
        if is_dcs_passenger_boarded_or_flown(p)
    ]

    for p in raw_pax:
        seat = (p.get("Seat") or "").strip().upper()

        full_name = " ".join(
            x
            for x in [
                (p.get("NamePrefix") or "").strip(),
                (p.get("GivenName") or "").strip(),
                (p.get("Surname") or "").strip(),
            ]
            if x
        ) or None

        dcs_pax_summary.append(
            {
                "Seat": seat or None,
                "PassengerType": p.get("PassengerType"),
                "BaggageWeight": p.get("BaggageWeight"),
                "Name": full_name,
            }
        )

    # 5b) Build seat->name map for APG pax debug view
    seat_to_name: dict[str, str] = {}
    for p in dcs_pax_summary:
        seat_code = (p.get("Seat") or "").strip().upper()
        pax_name = (p.get("Name") or "").strip()
        if seat_code and pax_name and seat_code not in seat_to_name:
            seat_to_name[seat_code] = pax_name

    # 5c) APG pax rows (after weâ€™ve applied DCS load)
    apg_pax_rows: list[dict] = []
    for st in loading:
        label = (st.get("label") or "").strip()
        if not (label.startswith("Passenger ") or re.match(r"^Row\s+\d+$", label, re.IGNORECASE)):
            continue

        cl = st.get("customLoad") or {}

        if label.startswith("Passenger "):
            seat_code = label.split(" ", 1)[1].strip().upper()
        else:
            seat_code = label.strip()

        apg_pax_rows.append(
            {
                "label": label,
                "mass": cl.get("mass"),
                "pob_count": cl.get("pob_count"),
                "name": seat_to_name.get(seat_code),
            }
        )

    # 5d) TEMP: log a sample raw DCS pax so we can inspect fields
    if raw_pax:
        try:
            logger.info(
                "[APG] Sample DCS passenger raw: %s",
                json.dumps(raw_pax[0], ensure_ascii=False, default=str, indent=2),
            )
        except Exception:
            logger.info(
                "[APG] Sample DCS passenger keys: %s",
                sorted(raw_pax[0].keys()),
            )

    debug_summary = {
        "plan_id": int(plan_id),
        "fuelMass": mb.get("fuelMass"),
        "cargo_loads": list(cargo_load_map.values()) if cargo_load_map else [],
        "dcs_baggage_total_kg": total_bags_kg,
        "apg_pax_rows": apg_pax_rows,
        "dcs_pax": dcs_pax_summary,
    }

    # --- 6) Log payload + summary BEFORE we call plan/edit ---
    try:
        logger.info(
            "[APG] About to plan/edit (preview_only=%s) plan_id=%s\n"
            "Payload (truncated): %s\n"
            "Summary (truncated): %s",
            preview_only,
            plan_id,
            json.dumps(edit_payload, ensure_ascii=False, default=str, indent=2)[:4000],
            json.dumps(debug_summary, ensure_ascii=False, default=str, indent=2)[:4000],
        )
    except Exception as e:
        logger.warning(
            "[APG] Failed to serialise debug payload for logging: %r", e
        )

    # --- 7) Preview-only mode: return payload + summary, no API call ---
    if preview_only:
        return {
            "payload": edit_payload,
            "debug": debug_summary,
        }

    # --- 8) Real call to APG plan/edit ---
    resp = apg_plan_edit(bearer, edit_payload)
    return resp

def apg_get_plan_list(bearer: str, status: Optional[str] = None, page_size: int = 200, after: Optional[str] = None) -> list[dict]:
    """
    POST /api/plan/list

    Handles response shapes:
      - {"status": {...}, "data": {"dataset": "...", "plans": [...]} }
      - {"status": {...}, "data": [...]}
      - [ ... ]  # bare list
    """
    url = f"{APG_BASE.rstrip('/')}/plan/list"
    headers = {
        "Authorization": bearer,
        "X-API-Version": APG_API_VERSION,
        "Content-Type": "application/json",
        "User-Agent": "AirChathams-Bridge/1.0",
    }
    payload: dict[str, Any] = {"page": 1, "page_size": page_size, "is_template": 0}
    if status:
        payload["status"] = status
    if after:
        payload["after"] = after

    out: list[dict] = []

    while True:
        r = requests.post(url, headers=headers, json=payload, timeout=30)
        r.raise_for_status()
        data = r.json()
        if isinstance(data, dict) and isinstance(data.get("status"), dict) and data["status"].get("success") is False:
            raise RuntimeError("APG plan list failed: " + str(data["status"].get("message") or "unknown error"))

        # Normalise to a list of plan dicts
        rows: list[dict] = []
        if isinstance(data, list):
            rows = [p for p in data if isinstance(p, dict)]
        else:
            d = (data or {}).get("data")
            if isinstance(d, list):
                rows = [p for p in d if isinstance(p, dict)]
            elif isinstance(d, dict):
                # New format: {"dataset": "...", "plans": [...]}
                plans = d.get("plans")
                if isinstance(plans, list):
                    rows = [p for p in plans if isinstance(p, dict)]
                else:
                    # Fallback: first list-valued field
                    rows = next((v for v in d.values() if isinstance(v, list)), [])
                    rows = [p for p in rows if isinstance(p, dict)]
            else:
                rows = []

        if rows and out and rows == out[-len(rows):]:
            raise RuntimeError("APG plan list repeated a page; refusing an incomplete plan list")
        out.extend(rows)
        if not rows:
            break
        payload["page"] += 1

    return out

def _utc_min_dt_from_key(key: Optional[str]) -> Optional[datetime]:
    if not key:
        return None
    try:
        return datetime.strptime(key, "%Y-%m-%dT%H:%MZ").replace(tzinfo=timezone.utc)
    except Exception:
        return None


def _dt_in_apg_link_window(
    dt: Optional[datetime],
    window_from_utc: datetime,
    window_to_utc: datetime,
) -> bool:
    if dt is None:
        return False
    pad_hours = int(os.getenv("APG_GANTT_LINK_WINDOW_PAD_HOURS", "36") or "36")
    return (window_from_utc - timedelta(hours=pad_hours)) <= dt <= (window_to_utc + timedelta(hours=pad_hours))


def _row_apg_utc_candidates(row: dict) -> list[datetime]:
    """
    Return likely UTC departure times for APG matching.

    Envision/Gantt rows can move when a flight is delayed, while APG may still
    list the original EOBT. Try estimated/effective time first, then scheduled.
    """
    out: list[datetime] = []
    seen: set[str] = set()
    for field in ("std_utc", "std_dt", "std", "std_nz", "std_sched_nz"):
        raw = row.get(field)
        if not raw:
            continue
        if isinstance(raw, datetime):
            dt = raw
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=_get_local_tz())
            dt = dt.astimezone(timezone.utc).replace(second=0, microsecond=0)
        else:
            key = _canon_eobt_to_utc_min_str(raw)
            dt = _utc_min_dt_from_key(key)
        if not dt:
            continue
        marker = dt.strftime("%Y-%m-%dT%H:%MZ")
        if marker in seen:
            continue
        seen.add(marker)
        out.append(dt)
    return out


def _row_apg_local_clock_candidates(row: dict) -> list[tuple[int, date]]:
    out: list[tuple[int, date]] = []
    seen: set[tuple[int, date]] = set()
    for dt in _row_apg_utc_candidates(row):
        local_dt = dt.astimezone(_get_local_tz())
        item = (local_dt.hour * 60 + local_dt.minute, local_dt.date())
        if item in seen:
            continue
        seen.add(item)
        out.append(item)
    return out


def _local_clock_delta_min(a: int, b: int) -> int:
    raw = abs(a - b)
    return min(raw, (24 * 60) - raw)


def _find_apg_plan_id_for_row(
    row: dict,
    existing_index: dict[tuple[str, str, str, Optional[str]], Optional[int]],
    existing_candidates_by3: dict[tuple[str, str, str], list[tuple[datetime, Optional[int]]]],
) -> Optional[int]:
    """
    Given one DCS row and the APG presence indexes, return the matching plan_id (or None).

    Primary key is (flight_no_norm, ADEP, ADES, EOBT_key). If the EOBT has
    drifted due to a delay, fall back to the closest APG plan on the same
    flight/route inside APG_GANTT_LINK_TIME_TOLERANCE_MIN.
    """
    # Flight number -> APG-normalised
    raw_flight = (row.get("flight") or row.get("Flight") or "").strip()
    flight_no = normalize_flight_no(raw_flight)
    if not flight_no:
        return None

    # ADEP (ICAO)
    adep_icao = to_icao(row.get("dep") or row.get("Dep"))
    if not adep_icao:
        return None

    # ADES (ICAO)
    dest_raw = (
        row.get("dest") or row.get("Dest") or
        row.get("ades") or row.get("arr") or row.get("Arr")
    )
    ades_icao = to_icao(dest_raw)
    if not ades_icao:
        return None

    # EOBT key from STD in UTC
    std_utc = _std_to_utc_from_row(row)
    if not std_utc:
        return None
    eobt_key = _canon_eobt_to_utc_min_str(std_utc)
    if not eobt_key:
        return None

    key = (flight_no, adep_icao, ades_icao, eobt_key)

    # Exact match
    pid = existing_index.get(key)
    if pid is not None:
        return pid

    candidates = existing_candidates_by3.get((key[0], key[1], key[2])) or []
    if not candidates:
        return None

    row_times = _row_apg_utc_candidates(row)
    if not row_times:
        return candidates[0][1] if len(candidates) == 1 else None

    tolerance_min = int(os.getenv("APG_GANTT_LINK_TIME_TOLERANCE_MIN", "360") or "360")
    scored: list[tuple[float, Optional[int]]] = []
    for plan_dt, candidate_pid in candidates:
        if candidate_pid is None:
            continue
        closest = min(abs((plan_dt - row_dt).total_seconds()) / 60 for row_dt in row_times)
        scored.append((closest, candidate_pid))
    if not scored:
        return None

    scored.sort(key=lambda item: item[0])
    best_delta, best_pid = scored[0]
    if best_delta > tolerance_min:
        return None

    # If two different APG plans are equally close, avoid linking the wrong one.
    if len(scored) > 1 and scored[1][0] == best_delta and scored[1][1] != best_pid:
        return None

    return best_pid


def _find_apg_plan_id_by_local_clock(
    row: dict,
    candidates: list[tuple[datetime, Optional[int]]],
) -> Optional[int]:
    row_local_candidates = _row_apg_local_clock_candidates(row)
    if not row_local_candidates:
        return None

    tolerance_min = int(os.getenv("APG_GANTT_LINK_LOCAL_CLOCK_TOLERANCE_MIN", "75") or "75")
    # A flight may move substantially within its operating day, but a plan on an
    # adjacent local date is a different sector even when flight number/route and
    # wall-clock time are identical.
    max_date_diff_days = 0
    scored: list[tuple[int, int, Optional[int]]] = []
    local_tz = _get_local_tz()
    for plan_dt, candidate_pid in candidates:
        if candidate_pid is None:
            continue
        plan_local = plan_dt.astimezone(local_tz)
        plan_minute = plan_local.hour * 60 + plan_local.minute
        best_for_plan: Optional[tuple[int, int]] = None
        for row_minute, row_date in row_local_candidates:
            clock_delta = _local_clock_delta_min(plan_minute, row_minute)
            date_delta = abs((plan_local.date() - row_date).days)
            if date_delta > max_date_diff_days:
                continue
            score = (clock_delta, date_delta)
            if best_for_plan is None or score < best_for_plan:
                best_for_plan = score
        if best_for_plan is None:
            continue
        clock_delta, date_delta = best_for_plan
        if clock_delta <= tolerance_min:
            scored.append((clock_delta, date_delta, candidate_pid))

    if not scored:
        return None

    scored.sort(key=lambda item: (item[0], item[1]))
    best_clock_delta, best_date_delta, best_pid = scored[0]
    if len(scored) > 1:
        second_clock_delta, second_date_delta, second_pid = scored[1]
        if (
            second_clock_delta == best_clock_delta
            and second_date_delta == best_date_delta
            and second_pid != best_pid
        ):
            return None

    return best_pid


def _saved_plan_matches_row(row: dict, saved_plan_id: int, plan: dict) -> bool:
    """Verify a saved plan's identity, route and operating date."""
    if not isinstance(plan, dict) or _plan_id_from_row(plan) != saved_plan_id:
        return False
    plan_key = _plan_key_from_apg_row(plan)
    flight = normalize_flight_no((row.get("flight") or row.get("Flight") or "").strip())
    dep = to_icao(row.get("dep") or row.get("Dep"))
    dest = to_icao(row.get("dest") or row.get("Dest") or row.get("ades") or row.get("arr") or row.get("Arr"))
    if not plan_key or not flight or not dep or not dest or plan_key[:3] != (flight, dep, dest):
        return False
    plan_time = _utc_min_dt_from_key(plan_key[3])
    return bool(plan_time and _find_apg_plan_id_by_local_clock(row, [(plan_time, saved_plan_id)]) == saved_plan_id)


def _saved_closed_plan_matches_row(row: dict, saved_plan_id: int, plan: dict) -> bool:
    """Verify a saved closed plan before displaying its link on the board."""
    return (isinstance(plan, dict) and str(plan.get("stage") or "").lower() == "closed"
            and _saved_plan_matches_row(row, saved_plan_id, plan))


def attach_apg_presence_to_rows(
    rows: list[dict],
    window_from_utc: datetime,
    window_to_utc: datetime,
) -> None:
    """
    For each row in 'rows', add:
      - row["apg_plan_id"]  -> int | None
      - row["apg_has_plan"] -> bool

    Uses the same APG presence logic as the Envisionâ†’APG sync.
    """
    # 1) Login to APG
    apg_auth = apg_login(APG_EMAIL, APG_PASSWORD)
    apg_bearer = apg_auth["authorization"]

    # 2) Build presence index in the same window you show on the page
    plan_status_by_id: dict[int, str] = {}
    existing_index = build_existing_plan_index(
        apg_bearer,
        window_from_utc=window_from_utc,
        window_to_utc=window_to_utc,
        plan_status_by_id=plan_status_by_id,
    )

    try:
        # Avoid a second unfiltered scan of historical plans on each refresh.
        if os.getenv("APG_GANTT_RECON_WIDEN", "0").lower() in ("1", "true", "yes"):
            plans_all = apg_get_plan_list(apg_bearer, page_size=200, after=None)
            for p in plans_all:
                key = _plan_key_from_apg_row(p)
                pid = _plan_id_from_row(p)
                if not (key and pid):
                    continue
                try:
                    dt = datetime.strptime(key[3], "%Y-%m-%dT%H:%MZ").replace(tzinfo=timezone.utc) if key[3] else None
                except Exception:
                    dt = None
                if not _dt_in_apg_link_window(dt, window_from_utc, window_to_utc):
                    continue
                if existing_index.get(key) is None:
                    existing_index[key] = pid
    except Exception as e:
        logging.warning("APG presence widen failed: %s", e)

    # Extra index for delayed flights: same flight/route, scored by time distance.
    existing_candidates_by3: dict[tuple[str, str, str], list[tuple[datetime, Optional[int]]]] = {}
    for k, v in existing_index.items():
        plan_dt = _utc_min_dt_from_key(k[3]) if k else None
        if k and plan_dt:
            existing_candidates_by3.setdefault((k[0], k[1], k[2]), []).append((plan_dt, v))
    for candidates in existing_candidates_by3.values():
        candidates.sort(key=lambda item: item[0])

    state_plan_by_fid: dict[str, int] = {}
    manual_plan_by_fid: dict[str, int] = {}
    state_owners_by_plan: dict[int, set[str]] = {}
    try:
        from app.models import SyncFlightState, ManualApgFlightLink
        for state in SyncFlightState.query.filter(SyncFlightState.apg_id.isnot(None)).all():
            if state.envision_flight_id and state.apg_id:
                state_plan_by_fid[str(state.envision_flight_id)] = int(state.apg_id)
                state_owners_by_plan.setdefault(int(state.apg_id), set()).add(str(state.envision_flight_id))
        for link in ManualApgFlightLink.query.all():
            manual_plan_by_fid[str(link.envision_flight_id)] = int(link.apg_plan_id)
    except Exception:
        state_plan_by_fid = {}
    # 3) Attach APG plan ids
    closed_plan_cache: dict[int, Optional[dict]] = {}
    for r in rows:
        fid = r.get("envision_flight_id")
        plan_id = manual_plan_by_fid.get(str(fid)) if fid not in (None, "") else None
        saved_plan_id = state_plan_by_fid.get(str(fid)) if fid not in (None, "") else None
        # The active-status list excludes closed plans. Look up only the saved
        # ID, and require an unambiguous owner and matching flight/route/time.
        # Do this before fuzzy matching so a different active sector cannot win.
        if (plan_id is None and saved_plan_id is not None
                and saved_plan_id not in existing_index.values()
                and state_owners_by_plan.get(saved_plan_id) == {str(fid)}
                and all(other_fid == str(fid) or other_pid != saved_plan_id
                        for other_fid, other_pid in manual_plan_by_fid.items())):
            if saved_plan_id not in closed_plan_cache:
                try:
                    closed_plan_cache[saved_plan_id] = apg_plan_get_details(apg_bearer, saved_plan_id)
                except Exception:
                    logging.warning("Could not verify saved APG plan %s", saved_plan_id, exc_info=True)
                    closed_plan_cache[saved_plan_id] = None
            closed_plan = closed_plan_cache[saved_plan_id]
            if _saved_closed_plan_matches_row(r, saved_plan_id, closed_plan):
                plan_id = saved_plan_id
                plan_status_by_id[plan_id] = str(closed_plan.get("status") or closed_plan.get("stage") or "")
            elif (isinstance(closed_plan, dict)
                  and str(closed_plan.get("status") or "").lower() in {"draft", "active"}
                  and str(closed_plan.get("stage") or "").lower() not in {"cancelled", "canceled", "closed"}
                  and _saved_plan_matches_row(r, saved_plan_id, closed_plan)
                  and _find_apg_plan_id_for_row(r, existing_index, existing_candidates_by3) is None):
                # Newly created plans may not yet appear in the cached list.
                # Verify the persisted ID directly; never replace another match.
                plan_id = saved_plan_id
                plan_status_by_id[plan_id] = str(closed_plan.get("status") or "")
        if plan_id is None:
            plan_id = _find_apg_plan_id_for_row(r, existing_index, existing_candidates_by3)
        if plan_id is None:
            raw_flight = (r.get("flight") or r.get("Flight") or "").strip()
            flight_no = normalize_flight_no(raw_flight)
            adep_icao = to_icao(r.get("dep") or r.get("Dep"))
            dest_raw = r.get("dest") or r.get("Dest") or r.get("ades") or r.get("arr") or r.get("Arr")
            ades_icao = to_icao(dest_raw)
            if flight_no and adep_icao and ades_icao:
                candidates = existing_candidates_by3.get((flight_no, adep_icao, ades_icao)) or []
                plan_id = _find_apg_plan_id_by_local_clock(r, candidates)
        if plan_id is None:
            fid = r.get("envision_flight_id")
            if fid not in (None, ""):
                saved_plan_id = state_plan_by_fid.get(str(fid))
                if saved_plan_id is not None:
                    raw_flight = (r.get("flight") or r.get("Flight") or "").strip()
                    flight_no = normalize_flight_no(raw_flight)
                    adep_icao = to_icao(r.get("dep") or r.get("Dep"))
                    dest_raw = r.get("dest") or r.get("Dest") or r.get("ades") or r.get("arr") or r.get("Arr")
                    ades_icao = to_icao(dest_raw)
                    route_candidates = existing_candidates_by3.get((flight_no, adep_icao, ades_icao)) or []
                    saved_candidates = [
                        candidate for candidate in route_candidates
                        if candidate[1] == saved_plan_id
                    ]
                    # Never revive a persisted link unless the plan still belongs
                    # to this route and the same NZ-local operating date.
                    if _find_apg_plan_id_by_local_clock(r, saved_candidates) == saved_plan_id:
                        plan_id = saved_plan_id
        r["apg_plan_id"] = plan_id
        r["apg_has_plan"] = bool(plan_id)
        r["apg_plan_status"] = plan_status_by_id.get(int(plan_id)) if plan_id is not None else None

def _std_to_utc_from_row(row: dict) -> Optional[datetime]:
    """
    Extract STD from the row and convert to UTC.

    Looks for keys in this order: std_dt, std_utc, std.
    Accepts datetime or ISO string "YYYY-MM-DD HH:MM[:SS]".
    """
    raw = row.get("std_dt") or row.get("std_utc") or row.get("std")
    if not raw:
        return None

    if isinstance(raw, datetime):
        dt = raw
    else:
        try:
            # You can tweak if your format is different
            dt = datetime.fromisoformat(str(raw))
        except ValueError:
            return None

    if dt.tzinfo is None:
        # Treat naive as NZ local
        dt = dt.replace(tzinfo=_get_local_tz())

    return dt.astimezone(timezone.utc)

# === Standard passenger weights (kg) =========================================
PAX_STD_WEIGHTS_KG = {
    # Adults
    "AD":     86.0,
    "ADT":    86.0,
    "ADULT":  86.0,
    "A":      86.0,
    "T":      96.0,

    # Children
    "CHD":    46.0,
    "CHILD":  46.0,
    "C":      46.0,
    "UM":     46.0,  # unaccompanied minor
    "CNN":    46.0,
    "UMN":    46.0,
    "UMNR":   46.0,

    # Infants
    "INF":    15.0,
    "INFANT": 15.0,
}


def normalise_pax_type(pax_type: str | None) -> str:
    """
    Normalise DCS passenger type values into a stable weight/classification key.
    """
    raw = (pax_type or "").strip().upper()
    if not raw:
        return ""

    token = re.split(r"[^A-Z]+", raw, maxsplit=1)[0]
    aliases = {
        "A": "AD",
        "AD": "AD",
        "ADT": "AD",
        "ADULT": "AD",
        "T": "T",
        "C": "CHD",
        "CHD": "CHD",
        "CHILD": "CHD",
        "CNN": "CHD",
        "UM": "UMNR",
        "UMN": "UMNR",
        "UMNR": "UMNR",
        "IN": "INF",
        "INF": "INF",
        "INFANT": "INF",
    }
    return aliases.get(token, token)


def _lookup_pax_weight_kg(pax_type: str) -> float:
    """
    Map DCS PassengerType -> standard weight.
    If the type is unknown, fall back to adult weight.
    """
    key = normalise_pax_type(pax_type)
    if key in PAX_STD_WEIGHTS_KG:
        return float(PAX_STD_WEIGHTS_KG[key])
    # Fallback = adult
    return float(PAX_STD_WEIGHTS_KG["AD"])


def _normalise_seat_code(raw_seat: str | None) -> str | None:
    """
    Normalise a DCS seat string into something like '2B', '10A', etc.

    Examples:
      '2B'      -> '2B'
      '02b '    -> '2B'
      ' 10A'    -> '10A'
      '10-A'    -> '10A'
      '3/ C'    -> '3C'

    If the value can't be parsed into <row><letters>, return None.
    """
    if not raw_seat:
        return None

    # Clean up common separators/spaces
    s = str(raw_seat).strip().upper()
    s = s.replace("-", "").replace("/", "").replace(" ", "")
    if not s:
        return None

    # Expect digits + letters, e.g. 10A or 3C
    m = re.match(r"^(\d+)([A-Z]+)$", s)
    if not m:
        return None

    row = str(int(m.group(1)))  # drop leading zeros ('02' -> '2')
    col = m.group(2)
    return row + col


def _get_pax_seat_from_dcs(p: dict) -> str | None:
    """
    Try the various DCS seat fields and normalise:
    - Seat
    - SeatNumber
    - SeatNo
    """
    raw = (
        p.get("Seat")
        or p.get("SeatNumber")
        or p.get("SeatNo")
        or ""
    )
    return _normalise_seat_code(raw)


def _seat_row_label(seat_code: str | None) -> str | None:
    if not seat_code:
        return None
    m = re.match(r"^(\d+)[A-Z]+$", str(seat_code).strip().upper())
    if not m:
        return None
    return f"Row {int(m.group(1))}"


def _normalise_aircraft_reg(value: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(value or "").upper())


def _extract_aircraft_reg(*sources: Any) -> str:
    keys = (
        "flightRegistrationDescription",
        "aircraftRegistration",
        "registration",
        "reg",
        "tail",
        "aircraft",
        "aircraftRego",
        "aircraftReg",
    )

    def walk(obj: Any, depth: int = 0) -> str:
        if depth > 3:
            return ""
        if isinstance(obj, dict):
            for key in keys:
                value = obj.get(key)
                if isinstance(value, str) and value.strip():
                    return value.strip()
                if isinstance(value, dict):
                    nested = walk(value, depth + 1)
                    if nested:
                        return nested
            for key, value in obj.items():
                key_l = str(key).lower()
                if any(token in key_l for token in ("registration", "tail", "rego")) or key_l in {"aircraft", "aircraftdescription"}:
                    if isinstance(value, str) and value.strip():
                        return value.strip()
                if isinstance(value, dict):
                    nested = walk(value, depth + 1)
                    if nested:
                        return nested
        return ""

    for source in sources:
        found = walk(source)
        if found:
            return found
    return ""


def _is_atr_row_loading_layout(loading: list[dict], aircraft_reg: str | None = None) -> bool:
    reg = _normalise_aircraft_reg(aircraft_reg)
    is_mco_or_mcu = reg.endswith("MCO") or reg.endswith("MCU") or reg in {"MCO", "MCU"}
    has_row_stations = any(
        re.match(r"^Row\s+\d+$", str(st.get("label") or "").strip(), re.IGNORECASE)
        for st in loading
    )
    has_passenger_seat_stations = any(
        str(st.get("label") or "").strip().startswith("Passenger ")
        for st in loading
    )
    return has_row_stations and (is_mco_or_mcu or not has_passenger_seat_stations)


def is_dcs_passenger_boarded_or_flown(p: dict) -> bool:
    """
    Include passengers represented in the operational seating configuration.

    Note:
      Function name is kept for compatibility with existing callers.
      Semantics now match ops requirement:
      - checked-in passengers ARE included
      - issued/ticketed passengers ARE included because their allocated seats
        form part of the expected APG load
      - booked-only, no-show and cancelled passengers are excluded
    """
    if not isinstance(p, dict):
        return False

    # Explicit booleans from API payloads (strongest signals).
    if p.get("Flown") is True or p.get("flown") is True:
        return True
    if p.get("Boarded") is True or p.get("boarded") is True:
        return True
    if p.get("CheckedIn") is True or p.get("checkedIn") is True:
        return True

    # Combine common textual/code status fields.
    raw = (
        p.get("DCSStatus")
        or p.get("DcsStatus")
        or p.get("Status")
        or p.get("status")
        or p.get("CheckInStatus")
        or p.get("checkInStatus")
        or p.get("BoardingStatus")
        or p.get("boardingStatus")
        or p.get("IataStatus")
        or p.get("StatusCode")
        or p.get("IataPaxStatus")
        or ""
    )
    s = str(raw).strip().upper()

    # No status signal -> treat as booked (exclude in exclude-booked mode).
    if not s:
        return False

    # Positive (included) states.
    if "FLOWN" in s or s == "FLWN":
        return True
    if "BOARD" in s or s in {"BD", "BRD"}:
        return True
    if "CHECK" in s or s in {"CI", "CKI", "CKIN"}:
        return True
    if "ISSUED" in s or "TICKET" in s:
        return True

    # Explicitly non-carried/non-confirmed states.
    if "BOOK" in s or "NO SHOW" in s or "NOSHOW" in s or "CANCEL" in s or s in {"R", "BKD"}:
        return False

    # Unknown status defaults to excluded to avoid including booked-like pax.
    return False


ADULT_MASS_KG = 86.0
CHILD_MASS_KG = 46.0
INFANT_MASS_KG = 15.0  # standard infant weight; lap infants get added to adult


def _dcs_passenger_ssr_text(passenger: dict) -> str:
    values: list[str] = []
    raw = passenger.get("Ssrs") or passenger.get("SSRs") or passenger.get("SSR") or []
    if isinstance(raw, dict):
        raw = [raw]
    if isinstance(raw, list):
        for item in raw:
            if isinstance(item, dict):
                values.extend(str(item.get(key) or "") for key in ("Code", "FreeText"))
            else:
                values.append(str(item or ""))
    else:
        values.append(str(raw or ""))
    return " ".join(values).strip().upper()


def _dcs_passenger_weight_type(passenger: dict) -> str:
    """Use DCS SSR classification when PassengerType is incorrectly AD."""
    ptype = normalise_pax_type(passenger.get("PassengerType")) or "AD"
    if ptype != "AD":
        return ptype
    ssr_text = _dcs_passenger_ssr_text(passenger)
    if re.search(r"\bUM(?:N|NR)?\b", ssr_text):
        return "UMNR"
    if re.search(r"\bCHLD\b", ssr_text):
        return "CHD"
    return ptype


def _passenger_name_tokens(passenger: dict) -> set[str]:
    raw = " ".join(
        str(passenger.get(key) or "")
        for key in ("GivenName", "Surname", "Name")
    ).upper()
    ignored = {"INF", "INFT", "INFANT", "MISS", "MASTER", "MSTR"}
    return {
        token for token in re.findall(r"[A-Z0-9]+", raw)
        if len(token) > 1 and token not in ignored
    }


def _lap_infant_parent_seat(infant: dict, adults: list[dict]) -> str | None:
    parents = [
        adult for adult in adults
        if _get_pax_seat_from_dcs(adult)
        and re.search(r"\bINFT?\b|\bINFANT\b", _dcs_passenger_ssr_text(adult))
    ]
    if not parents:
        return None

    infant_pnr = str(infant.get("BookingReferenceID") or infant.get("PNR") or "").strip().upper()
    infant_tokens = _passenger_name_tokens(infant)
    scored: list[tuple[int, str]] = []
    for parent in parents:
        seat = _get_pax_seat_from_dcs(parent)
        if not seat:
            continue
        parent_pnr = str(parent.get("BookingReferenceID") or parent.get("PNR") or "").strip().upper()
        ssr_text = _dcs_passenger_ssr_text(parent)
        name_matches = sum(1 for token in infant_tokens if token in ssr_text)
        score = (10 if infant_pnr and infant_pnr == parent_pnr else 0) + name_matches
        scored.append((score, seat))
    if not scored:
        return None
    scored.sort(key=lambda item: (-item[0], item[1]))
    if scored[0][0] > 0 or len(scored) == 1:
        return scored[0][1]
    return None


def apply_dcs_passengers_to_apg_rows(
    loading: list[dict],
    dcs_flight: dict,
    aircraft_reg: str | None = None,
    log_loads: bool = True,
    passenger_weights: dict[str, float] | None = None,
) -> None:
    """
    Take a Zenith DCS flight (with .Passengers list) and overwrite the APG
    'Passenger {Seat}' rows in `loading` so that they exactly match the DCS
    seat map.

    Behaviour:
      - Adults:  ADULT_MASS_KG (86 kg)
      - Children: CHILD_MASS_KG (46 kg)
      - Infants with their own seat: INFANT_MASS_KG (15 kg)
      - Lap infants (INF with NO seat): distributed across adult seats as
        +15 kg per lap infant.

    Extra diagnostics:
      - Logs the computed seat â†’ mass / pob_count before applying to APG.
      - Optional per-seat mass cap via env var APG_MAX_SINGLE_SEAT_MASS_KG
        (if set > 0).
    """
    logger = logging.getLogger(__name__)
    if not log_loads:
        logger = logging.getLogger(f"{__name__}.seat_load_projection")
        logger.disabled = True

    raw_pax_list = (dcs_flight or {}).get("Passengers") or []
    pax_list = [p for p in raw_pax_list if is_dcs_passenger_boarded_or_flown(p)]

    def configured_weight(passenger_type: str, fallback: float) -> float:
        try:
            value = float((passenger_weights or {}).get(passenger_type, fallback))
            return value if 1 <= value <= 300 else fallback
        except (TypeError, ValueError):
            return fallback

    # --- Classify passengers from DCS ---
    seated_adults: list[tuple[str, float]] = []
    seated_children: list[tuple[str, float]] = []
    seated_infants: list[tuple[str, float]] = []
    lap_infants: list[dict] = []         # infants without seat
    included_adults: list[dict] = []

    for p in pax_list:
        ptype = _dcs_passenger_weight_type(p)
        seat_code = _get_pax_seat_from_dcs(p)

        if ptype in {"AD", "T"}:
            if seat_code:
                seated_adults.append((seat_code, configured_weight(ptype, ADULT_MASS_KG)))
                included_adults.append(p)
            # adult without seat is ignored for seat rows
        elif ptype in {"CHD", "UMNR"}:
            if seat_code:
                seated_children.append((seat_code, configured_weight(ptype, CHILD_MASS_KG)))
        elif ptype == "INF":
            if seat_code:
                # Infant with its own seat â€“ treat as 15 kg in that seat
                seated_infants.append((seat_code, configured_weight("INF", INFANT_MASS_KG)))
            else:
                # Lap infant â€“ add 15 kg to an adult later
                lap_infants.append(p)
        else:
            # Unknown type â†’ treat as adult
            if seat_code:
                seated_adults.append((seat_code, configured_weight("AD", ADULT_MASS_KG)))

    # --- Build initial seat â†’ mass map for adults/children/infants-in-seat ---
    seat_to_load: dict[str, dict[str, float]] = {}

    # Adults
    for seat, mass in seated_adults:
        seat_to_load[seat] = {
            "mass": mass,
            "pob_count": 1.0,
        }

    # Children
    for seat, mass in seated_children:
        seat_to_load[seat] = {
            "mass": mass,
            "pob_count": 1.0,
        }

    # An infant may have a seat of their own or share an adult's DCS seat.
    for seat, mass in seated_infants:
        load = seat_to_load.setdefault(seat, {"mass": 0.0, "pob_count": 0.0})
        load["mass"] += mass
        load["pob_count"] += 1.0

    # --- Distribute lap infants across adult seats (86 + 15) ---
    total_lap_infants = len(lap_infants)  # keep original for logging
    unmatched_lap_infants = 0
    for infant in lap_infants:
        parent_seat = _lap_infant_parent_seat(infant, included_adults)
        load = seat_to_load.get(parent_seat or "")
        if load:
            load["mass"] = float(load.get("mass", 0.0)) + configured_weight("INF", INFANT_MASS_KG)
            load["pob_count"] = float(load.get("pob_count", 0.0)) + 1.0
        else:
            unmatched_lap_infants += 1

    if unmatched_lap_infants > 0 and seated_adults:
        # Sort seats so assignment is stable (e.g. 1A, 1B, 2A...)
        sorted_adult_seats = sorted({seat for seat, _mass in seated_adults})

        # One lap infant per adult until we run out of infants or adults,
        # then round-robin if more infants than adults.
        idx = 0
        while unmatched_lap_infants > 0 and sorted_adult_seats:
            seat = sorted_adult_seats[idx]
            load = seat_to_load.get(seat)
            if load:
                load["mass"] = float(load.get("mass", 0.0)) + configured_weight("INF", INFANT_MASS_KG)
                load["pob_count"] = float(load.get("pob_count", 0.0)) + 1.0

            unmatched_lap_infants -= 1
            idx += 1
            if idx >= len(sorted_adult_seats):
                idx = 0

    # --- Optional safety cap per seat (env-driven) ---
    try:
        max_single_seat_mass = float(os.getenv("APG_MAX_SINGLE_SEAT_MASS_KG", "0") or 0)
    except ValueError:
        max_single_seat_mass = 0.0

    # --- Debug log the computed loads BEFORE applying to APG rows ---
    for seat in sorted(seat_to_load.keys()):
        load = seat_to_load[seat]
        m = float(load.get("mass", 0.0))
        pob = float(load.get("pob_count", 0.0))

        # Apply cap if configured
        if max_single_seat_mass > 0 and m > max_single_seat_mass:
            logger.warning(
                "[APG] Seat %s mass %.1f kg exceeds cap %.1f kg â€“ clamping.",
                seat, m, max_single_seat_mass,
            )
            m = max_single_seat_mass
            load["mass"] = m

        logger.info(
            "[APG] Computed load for seat %s â†’ mass=%.1f kg, pob=%.1f (total_lap_infants=%d)",
            seat, m, pob, total_lap_infants,
        )

    if _is_atr_row_loading_layout(loading, aircraft_reg):
        row_to_load: dict[str, dict[str, float]] = {}
        for seat, load in seat_to_load.items():
            row_label = _seat_row_label(seat)
            if not row_label:
                continue
            row_load = row_to_load.setdefault(row_label, {"mass": 0.0, "pob_count": 0.0})
            row_load["mass"] += float(load.get("mass", 0.0))
            row_load["pob_count"] += float(load.get("pob_count", 0.0))

        for row_label in sorted(row_to_load.keys(), key=lambda value: int(value.split(" ", 1)[1])):
            load = row_to_load[row_label]
            logger.info(
                "[APG] ATR row load for %s -> mass=%.1f kg, pob=%.1f",
                row_label,
                float(load.get("mass", 0.0)),
                float(load.get("pob_count", 0.0)),
            )

        for st in loading:
            label = (st.get("label") or "").strip()
            if not re.match(r"^Row\s+\d+$", label, re.IGNORECASE):
                continue

            row_match = re.search(r"\d+", label)
            if not row_match:
                continue
            canonical_label = f"Row {int(row_match.group(0))}"
            cl = st.setdefault("customLoad", {})
            info = row_to_load.get(canonical_label)
            if info:
                cl["mass"] = float(info["mass"])
                cl["pob_count"] = float(info["pob_count"])
            else:
                cl["mass"] = 0.0
                cl["pob_count"] = 0.0
            cl.setdefault("volume", 0.0)
        return

    # --- Push seat loads onto APG passenger rows ---
    for st in loading:
        label = (st.get("label") or "").strip()
        if not label.startswith("Passenger "):
            continue

        cl = st.setdefault("customLoad", {})

        try:
            seat_code = label.split(" ", 1)[1].strip().upper()
        except IndexError:
            seat_code = ""

        info = seat_to_load.get(seat_code)

        if info:
            cl["mass"] = float(info["mass"])
            cl["pob_count"] = float(info["pob_count"])
        else:
            # No DCS pax in that seat
            cl["mass"] = 0.0
            cl["pob_count"] = 0.0

        # Make sure volume is at least present
        cl.setdefault("volume", 0.0)


def calculate_dcs_passenger_seat_loads(dcs_flight: dict) -> dict[str, float]:
    """Return the exact per-seat masses that the APG update function produces."""
    station_seats = {
        seat
        for passenger in ((dcs_flight or {}).get("Passengers") or [])
        if isinstance(passenger, dict)
        for seat in [_get_pax_seat_from_dcs(passenger)]
        if seat
    }
    loading = [
        {
            "label": f"Passenger {seat}",
            "customLoad": {"mass": 0.0, "pob_count": 0.0, "volume": 0.0},
        }
        for seat in sorted(station_seats)
    ]
    apply_dcs_passengers_to_apg_rows(loading, dcs_flight, log_loads=False)
    return {
        row["label"].split(" ", 1)[1]: float((row.get("customLoad") or {}).get("mass") or 0.0)
        for row in loading
        if float((row.get("customLoad") or {}).get("mass") or 0.0) > 0
    }


def update_apg_plan_from_dcs_flight(
    bearer: str,
    plan_id: int,
    dcs_flight: dict,
) -> dict:
    """
    Update an APG plan's weightAndBalance from a single DCS flight:

      * Per-seat passenger loads:
          - For each APG 'Passenger XX' row, set mass + pob_count based on
            DCS Passengers[] and PAX_STD_WEIGHTS_KG.

      * Baggage:
          - Optionally update the 'Baggage' station mass by summing
            Passenger.BaggageWeight from DCS.

      * We do NOT touch any other massAndBalance fields (e.g. field19) to avoid
        APG rejecting unknown custom keys.
    """
    # 1) Get current plan details from APG
    plan = apg_plan_get(bearer, plan_id)

    mb = plan.get("massAndBalance") or {}
    loading = mb.get("loading") or []

    # Make a shallow copy of each station dict so we don't accidentally mutate
    # some shared object. For nested dicts, we mutate in-place (APG is fine).
    loading = [dict(st) for st in loading]

    # 2) Apply DCS passengers â†’ passenger seat rows
    aircraft_reg = _extract_aircraft_reg(dcs_flight, plan)
    apply_dcs_passengers_to_apg_rows(loading, dcs_flight, aircraft_reg=aircraft_reg)

    # 3) Optional: update baggage mass from DCS
    total_bags_kg = 0.0
    for p in (dcs_flight or {}).get("Passengers") or []:
        if not is_dcs_passenger_boarded_or_flown(p):
            continue
        try:
            total_bags_kg += float(p.get("BaggageWeight") or 0)
        except (TypeError, ValueError):
            # If any weird values come through, just skip them
            pass

    if total_bags_kg:
        for st in loading:
            label = (st.get("label") or "").strip().lower()
            if label == "baggage":
                cl = st.setdefault("customLoad", {})
                cl["mass"] = total_bags_kg
                # keep volume/pob if present, or default them
                cl.setdefault("volume", 0)
                cl.setdefault("pob_count", 0)
                break

    # 4) Build minimal edit payload (only the bits APG needs)
    edit_payload = {
        "id": int(plan_id),
        "massAndBalance": {
            "loading": loading,
            "fuelMass": mb.get("fuelMass", 0),
        },
    }

    # Optional debug logging â€“ controlled via env var
    if os.getenv("APG_DEBUG_PAYLOAD", "0").lower() in ("1", "true", "yes"):
        try:
            logging.info(
                "[APG] per-seat plan/edit payload:\n%s",
                json.dumps(edit_payload, ensure_ascii=False, default=str, indent=2)[:4000],
            )
        except Exception:
            logging.info("[APG] per-seat plan/edit payload (repr): %r", edit_payload)

    # 5) Push to APG
    return apg_plan_edit(bearer, edit_payload)

########## Envision Flight Uodate Helpers (for reference) ##########
def envision_get_flight_times(token: str, flight_id: int | str) -> dict:
    """
    GET /v1/Flights/{flightId}

    Returns a single flight record, including:
      - flightStatusId
      - departureEstimate / departureActual / departureTakeOff
      - arrivalEstimate / arrivalLanded / arrivalActual
      - plannedFlightTime, calculatedTakeOffTime, etc.
    """
    headers = {"Authorization": f"Bearer {token}"}
    url = f"{ENVISION_BASE}/Flights/{flight_id}"
    r = requests.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    data = r.json() or {}

    if not isinstance(data, dict):
        raise RuntimeError(
            f"Unexpected /Flights/{{id}} response for {flight_id}: {data}"
        )

    return data

def envision_update_flight_times(token: str, flight_id: int | str, update: dict) -> dict:
    """
    PUT /v1/Flights/{flightId}

    Sends a Flights.Requests.FlightUpdateRequest payload, e.g.:

      {
        "id": 12345,
        "departureEstimate": "...",
        "departureActual": "...",
        "departureTakeOff": "...",
        "arrivalEstimate": "...",
        "arrivalLanded": "...",
        "arrivalActual": "..."
      }
    """
    tenant = os.getenv("ENVISION_TENANT")

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    if tenant:
        headers["X-Tenant-Id"] = tenant

    url = f"{ENVISION_BASE}/Flights/{flight_id}"
    r = requests.put(url, headers=headers, json=update, timeout=30)

    try:
        r.raise_for_status()
    except requests.HTTPError as exc:
        body = r.text or ""
        logging.error(
            "[ENVISION] Flights/%s update failed: HTTP %s, body=%s",
            flight_id, r.status_code, body[:2000],
        )
        raise

    ctype = r.headers.get("Content-Type", "")
    if "application/json" in ctype:
        return r.json()
    return {"raw": r.text}


def _envision_headers(token: str) -> dict:
    tenant = os.getenv("ENVISION_TENANT")
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    if tenant:
        headers["X-Tenant-Id"] = tenant
    return headers


def _envision_request(
    token: str,
    method: str,
    path: str,
    payload: Optional[dict] = None,
    timeout: int = 30,
) -> dict:
    headers = _envision_headers(token)
    url = f"{ENVISION_BASE.rstrip('/')}/{path.lstrip('/')}"
    resp = requests.request(method.upper(), url, headers=headers, json=payload, timeout=timeout)
    try:
        resp.raise_for_status()
    except requests.HTTPError as exc:
        body = (resp.text or "").strip()
        logging.error(
            "[ENVISION] %s %s failed: HTTP %s body=%s payload=%s",
            method.upper(),
            path,
            resp.status_code,
            body[:2000],
            json.dumps(payload or {}, default=str)[:2000],
        )
        message = f"{exc}"
        if body:
            message = f"{message} | body={body[:2000]}"
        if payload:
            message = f"{message} | payload={json.dumps(payload, default=str)[:2000]}"
        raise RuntimeError(message) from exc

    if not resp.content:
        return {"ok": True, "status_code": resp.status_code}

    ctype = resp.headers.get("Content-Type", "")
    if "application/json" in ctype:
        js = resp.json()
        if isinstance(js, dict):
            return js
        return {"ok": True, "status_code": resp.status_code, "result": js}
    return {"ok": True, "status_code": resp.status_code, "raw": resp.text}


def envision_change_registration(token: str, flight_id: int | str, payload: dict) -> dict:
    # Envision exposes ChangeRegistration as a PUT action. POST returns 405.
    return _envision_request(token, "PUT", f"Flights/{flight_id}/ChangeRegistration", payload)


def envision_change_type(token: str, flight_id: int | str, payload: dict) -> dict:
    return _envision_request(token, "PUT", f"Flights/{flight_id}/ChangeType", payload)


def envision_cancel_flight(token: str, flight_id: int | str, payload: dict) -> dict:
    last_error = None
    last_status = None

    def _status_from_exc(exc: Exception) -> int | None:
        resp = getattr(exc, "response", None)
        if resp is not None and getattr(resp, "status_code", None):
            return int(resp.status_code)
        text = str(exc)
        match = re.search(r"\b(\d{3})\b", text)
        if match:
            try:
                return int(match.group(1))
            except ValueError:
                return None
        return None

    for method in ("POST", "PUT", "DELETE"):
        try:
            return _envision_request(token, method, f"Flights/{flight_id}/Cancel", payload)
        except Exception as exc:
            last_error = exc
            status = _status_from_exc(exc)
            last_status = status
            if status != 405:
                raise
            logging.warning(
                "Envision cancel flight rejected %s for flight %s with 405; trying next verb.",
                method,
                flight_id,
            )
    if last_error:
        if last_status == 405:
            raise RuntimeError(
                f"Envision cancel endpoint rejected POST/PUT/DELETE for flight {flight_id} with 405."
            ) from last_error
        raise last_error
    raise RuntimeError(f"Unable to cancel Envision flight {flight_id}.")


def envision_divert_flight(token: str, flight_id: int | str, payload: dict) -> dict:
    return _envision_request(token, "POST", f"Flights/{flight_id}/Divert", payload)


def envision_get_delay(token: str, flight_id: int | str, delay_id: int | str) -> dict:
    return _envision_request(token, "GET", f"Flights/{flight_id}/Delays/{delay_id}", None)


def envision_put_delay(token: str, flight_id: int | str, delay_id: int | str, payload: dict) -> dict:
    return _envision_request(token, "PUT", f"Flights/{flight_id}/Delays/{delay_id}", payload)


def envision_delete_delay(token: str, flight_id: int | str, delay_id: int | str) -> dict:
    return _envision_request(token, "DELETE", f"Flights/{flight_id}/Delays/{delay_id}", None)


def envision_post_delay(
    token: str,
    flight_id: int | str,
    payload: dict,
    delay_id: Optional[int | str] = None,
) -> dict:
    path = f"Flights/{flight_id}/Delays/{delay_id}" if delay_id is not None else f"Flights/{flight_id}/Delays"
    return _envision_request(token, "POST", path, payload)


def envision_get_flight_notes(token: str, flight_id: int | str, crew_view: bool = False) -> list[dict]:
    headers = _envision_headers(token)
    url = f"{ENVISION_BASE.rstrip('/')}/Flights/{flight_id}/Notes"
    params = {"crewView": str(bool(crew_view)).lower()}
    resp = requests.get(url, headers=headers, params=params, timeout=30)
    resp.raise_for_status()
    data = resp.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected notes payload for flight {flight_id}: {data!r}")
    return data


def envision_get_crew_position_setups(token: str) -> list[dict]:
    """
    GET /v1/Crews/Positions/Setups
    """
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    url = f"{ENVISION_BASE.rstrip('/')}/Crews/Positions/Setups"
    resp = requests.get(url, headers=headers, timeout=30)
    resp.raise_for_status()
    data = resp.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected /Crews/Positions/Setups response: {data!r}")
    return data


def envision_get_crew_position_setup_items(token: str) -> list[dict]:
    """
    GET /v1/Crews/Positions/Setups/Items
    """
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    url = f"{ENVISION_BASE.rstrip('/')}/Crews/Positions/Setups/Items"
    resp = requests.get(url, headers=headers, timeout=30)
    resp.raise_for_status()
    data = resp.json() or []
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected /Crews/Positions/Setups/Items response: {data!r}")
    return data


def envision_post_flight_note(token: str, flight_id: int | str, payload: dict) -> dict:
    return _envision_request(token, "POST", f"Flights/{flight_id}/Notes", payload)


def envision_put_flight_note(token: str, flight_id: int | str, note_id: int | str, payload: dict) -> dict:
    return _envision_request(token, "PUT", f"Flights/{flight_id}/Notes/{note_id}", payload)


def envision_get_flight_passengers(token: str, flight_id: int | str) -> dict:
    """GET /v1/Flights/{flightId}/Passengers"""
    headers = _envision_headers(token)
    url = f"{ENVISION_BASE.rstrip('/')}/Flights/{flight_id}/Passengers"
    resp = requests.get(url, headers=headers, timeout=30)
    resp.raise_for_status()
    data = resp.json() or {}
    if not isinstance(data, dict):
        raise RuntimeError(f"Unexpected flight passengers payload for flight {flight_id}: {data!r}")
    return data


def envision_put_flight_passengers(token: str, flight_id: int | str, payload: dict) -> dict:
    """PUT /v1/Flights/{flightId}/Passengers"""
    return _envision_request(token, "PUT", f"Flights/{flight_id}/Passengers", payload)

###Im Not Sure what this does###
def fetch_flights_for_day(token: str, local_day: date):
    """
    Backwards-compatible wrapper used by views.py.

    Fetches all Envision flights for a single local day [00:00, 24:00).
    """
    if isinstance(local_day, datetime):
        # In case someone passes a datetime; normalise to date
        local_day = local_day.date()

    start = datetime.combine(local_day, time.min)
    end   = start + timedelta(days=1)

    # Reuse the existing paging logic
    return envision_get_flights(token, start, end)

def envision_get_delays(token: str, flight_id: int) -> list[dict]:
    """
    Call Envision /v1/Flights/{flightId}/Delays and return the list.
    """
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    url = f"{ENVISION_BASE}/Flights/{flight_id}/Delays"
    resp = requests.get(url, headers=headers, timeout=30)
    resp.raise_for_status()
    data = resp.json() or []

    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected delays payload for flight {flight_id}: {data!r}")

    return data

def envision_put_delays(token: str, flight_id: int, delays: list[dict]) -> list[dict]:
    """
    Try to write delays for a flight.

    NOTE: Envision currently returns 405 for PUT on /Flights/{id}/Delays.
    After checking the API docs / Allow header you may need to change the
    HTTP method or URL here.
    """
    url = f"{ENVISION_BASE.rstrip('/')}/Flights/{flight_id}/Delays"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }

    normalized: list[dict] = []
    for d in delays:
        try:
            mins = int(d.get("delayMinutes") or 0)
        except (TypeError, ValueError):
            mins = 0
        if mins <= 0:
            continue

        code_raw = (d.get("delayCode") or "").strip()
        code_id_raw = d.get("delayCodeId")
        code_id = None
        try:
            code_id = int(code_id_raw) if code_id_raw not in (None, "") else None
        except (TypeError, ValueError):
            code_id = None

        remarks = (
            str(
                d.get("remarks")
                or d.get("remark")
                or d.get("comment")
                or ""
            ).strip()
        )

        delay_id = None
        delay_id_raw = d.get("id")
        try:
            delay_id = int(delay_id_raw) if delay_id_raw not in (None, "") else None
        except (TypeError, ValueError):
            delay_id = None

        normalized.append({
            "id": delay_id,
            "flightId": flight_id,
            "delayMinutes": mins,
            "isArrival": bool(d.get("isArrival", False)),
            "remarks": remarks,
            "delayCode": code_raw,
            "delayCodeId": code_id,
        })

    existing = envision_get_delays(token, flight_id) or []
    existing_dep_ids = {
        int(d.get("id"))
        for d in existing
        if d.get("id") is not None and not bool(d.get("isArrival", False))
    }
    incoming_dep_ids = {
        int(n["id"])
        for n in normalized
        if n.get("id") is not None and not bool(n.get("isArrival", False))
    }
    delete_ids = sorted(existing_dep_ids - incoming_dep_ids)

    def _try_post(payload_obj: dict):
        resp = requests.post(url, headers=headers, json=payload_obj, timeout=30)
        if resp.status_code >= 400:
            allow = resp.headers.get("Allow")
            body = (resp.text or "")[:800]
            raise RuntimeError(
                f"HTTP {resp.status_code} for {url}; Allow={allow!r}; body={body}"
            )
        if not resp.content:
            return {}
        ctype = resp.headers.get("Content-Type", "")
        if "application/json" in ctype:
            js = resp.json()
            return js if isinstance(js, dict) else {"result": js}
        return {"raw": resp.text}

    results: list[dict] = []
    errors: list[str] = []

    for delay_id in delete_ids:
        try:
            envision_delete_delay(token, flight_id, delay_id)
        except Exception as exc:
            errors.append(f"delete:{delay_id} -> {exc}")

    # Update existing by PUT (DelayUpdateRequest), create new by POST (DelayCreateRequest).
    for i, n in enumerate(normalized, start=1):
        try:
            if n.get("delayCodeId") is None:
                raise RuntimeError("delayCodeId is required")

            if n.get("id") is not None and int(n["id"]) in existing_dep_ids:
                # DelayUpdateRequest schema:
                # { id, flightId, delayCodeId, delayMinutes, remarks }
                put_payload = {
                    "id": int(n["id"]),
                    "flightId": int(flight_id),
                    "delayCodeId": int(n["delayCodeId"]),
                    "delayMinutes": int(n["delayMinutes"]),
                    "remarks": n.get("remarks", ""),
                }
                resp_item = envision_put_delay(token, flight_id, int(n["id"]), put_payload)
                results.append(resp_item if isinstance(resp_item, dict) else put_payload)
            else:
                # DelayCreateRequest schema:
                # { flightId, isArrival, delayCodeId, delayMinutes, remarks }
                post_payload = {
                    "flightId": int(flight_id),
                    "isArrival": bool(n.get("isArrival", False)),
                    "delayCodeId": int(n["delayCodeId"]),
                    "delayMinutes": int(n["delayMinutes"]),
                    "remarks": n.get("remarks", ""),
                }
                resp_item = _try_post(post_payload)
                results.append(resp_item if isinstance(resp_item, dict) else post_payload)
        except Exception as exc:
            errors.append(
                f"item#{i} ({n.get('delayCode') or n.get('delayCodeId')}, {n.get('delayMinutes')}m): {exc}"
            )

    if errors:
        logging.error(
            "envision_put_delays failed for flight %s: %s",
            flight_id,
            " || ".join(errors),
        )
        raise RuntimeError(
            "Delay update rejected by Envision after payload retries. "
            + " || ".join(errors)
        )

    refreshed = envision_get_delays(token, flight_id) or []
    dep_only = [d for d in refreshed if not bool(d.get("isArrival", False))]
    return dep_only

def apg_upload_manifest_pdf(bearer: str, plan_id: int, pdf_bytes: bytes, filename: str) -> dict:
    """
    Upload a PDF to APG and attach it to a specific plan (route_id).
    Returns the JSON response.
    """
    url = f"{APG_BASE}/data/user/document/upload"

    # Start from normal APG headers, but REMOVE Content-Type so
    # requests can set multipart/form-data with boundary correctly.
    headers = apg_headers(bearer).copy()
    headers.pop("Content-Type", None)   # <-- key line

    payload = {"route_id": str(plan_id)}

    data = {"json": json.dumps(payload)}
    files = {
        "attachment[]": (filename, pdf_bytes, "application/pdf"),
    }

    current_app.logger.info(
        "[APG] Uploading manifest PDF to %s for route_id=%s",
        url,
        payload["route_id"],
    )

    resp = requests.post(url, headers=headers, data=data, files=files, timeout=60)
    current_app.logger.info("[APG] Manifest upload status=%s", resp.status_code)
    current_app.logger.info(
        "[APG] Manifest upload raw body: %s",
        resp.text[:200].replace("\n", " "),
    )

    # If APG insists on sending 200 + text error, be defensive:
    try:
        js = resp.json()
    except ValueError:
        # Not JSON â€“ log and raise a clear error
        raise RuntimeError(f"APG manifest upload non-JSON response: {resp.text[:200]}")

    status = js.get("status", {})
    if not status.get("success"):
        raise RuntimeError(f"APG manifest upload failed: {status.get('message')}")

    return js



if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Envision â†’ APG sync")
    parser.add_argument("--once", action="store_true", help="Run a single sync pass and exit")
    parser.add_argument("--watch", action="store_true", help="Run forever, syncing on a schedule")
    args = parser.parse_args()

    if args.watch:
        #watch_loop()
    #else:
        main()

