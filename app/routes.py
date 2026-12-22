from .jumpseat import passenger_identity, load_identity, matching_indexes
import os
import csv
import io
import json
import uuid
import smtplib
import html
from email.message import EmailMessage
from flask import Blueprint, request, abort, send_file, make_response, current_app, jsonify, Response, render_template, session, url_for
from datetime import datetime, timezone, timedelta, date
from . import db, _normalise_sync_result
import requests
from sqlalchemy import func
from zoneinfo import ZoneInfo
from .models import SyncRun, SyncFlightLog, SyncFlightState, ManualApgFlightLink, ManualDcsFlightLink, AppConfig, ManifestUploadState, CharterManifest, EnvisionOtpFlightCache, FlightFreightAllocation, FlightCargoAllocation, EmailSettings, AppUser, PowerBiApiKey, HotelFavourite
from .kmh_auth import get_kmh_session
from .helpers_manifest import _seat_sort_key, _format_ssrs, _calc_age, _parse_dcs_dob, generate_manifest_pdf_from_html, generate_pdf_modern
from .charter_wallet import apple_wallet_pass, google_wallet_link, make_wallet_token, parse_wallet_token
from itsdangerous import URLSafeTimedSerializer

from .sync.envision_apg_sync import (
    run_sync_once_return_summary,
    apg_login,
    is_dcs_passenger_boarded_or_flown,
    apg_get_plan_list,
    _first_any,
    _apg_plan_eobt_key_from_row,
    _apg_plan_eet,
    IATA_TO_ICAO,
    APG_EMAIL,
    APG_PASSWORD,
    update_apg_plan_from_dcs_row,
    apg_plan_get,
    apg_plan_ofp,
    apg_plan_runway_analysis,
    apg_aircraft_get,
    envision_update_flight_times,
    envision_get_flight_times,
    envision_get_flights,
    envision_authenticate,
    envision_put_delays,
    envision_change_registration,
    envision_cancel_flight,
    envision_divert_flight,
    envision_get_delay,
    envision_put_delay,
    envision_post_delay,
    envision_delete_delay,
    apg_upload_manifest_pdf,
    PAX_STD_WEIGHTS_KG,
    fetch_envision_crew_for_apg,
    envision_get_flight_crew,
    build_pic_pilot_position_sets,
    envision_get_flight_crew_item,
    envision_update_flight_crew,
    envision_set_flight_crew_pilot_flying,
    envision_update_flight_crew_recencies,
    envision_get_crew_position_setups,
    envision_get_crew_position_setup_items,
    envision_get_line_registrations,
    envision_get_flight_notes,
    envision_post_flight_note,
    envision_put_flight_note,
    envision_get_flight_types,
    envision_get_flight_note_types,
    envision_get_cancel_codes,
    envision_get_crew_positions,
    envision_get_places,
    envision_get_employees,
    envision_get_employee_qualifications,
    envision_get_employee_skills,
    envision_create_flight,
    envision_create_flight_crew,
    envision_change_type,
    envision_get_flight_passengers,
    envision_put_flight_passengers,
    envision_get_defects_for_powerbi,
    normalise_pax_type,
    get_envision_environment,
    set_envision_environment,
    ENVISION_BASE

)
import logging
import re
import time as _time
from concurrent.futures import ThreadPoolExecutor, as_completed
from .zenith_client import fetch_dcs_for_flight
from .envision_otp_client import (
    DEFAULT_OTP_DATE_FROM,
    DEFAULT_OTP_DATE_TO,
    EnvisionAuthError,
    EnvisionDateError,
    EnvisionFlightsFetchError,
    build_envision_otp_client,
    parse_chunk_days,
    parse_page_size,
    validate_date_range,
)
from .otp_cache import get_cached_otp_rows, otp_assignment_history, parse_otp_cache_date, upsert_otp_cache_rows

api_bp = Blueprint("api", __name__)

_CREW_BRIEFING_RAW_CACHE: dict[int, dict] = {}
_POWERBI_REPORTING_ENDPOINTS = {
    "api.api_envision_otp_flights_cached",
    "api.api_envision_defects_powerbi",
}


def _clear_live_gantt_cache() -> None:
    try:
        from .views import clear_gantt_flight_cache
        clear_gantt_flight_cache()
    except Exception:
        current_app.logger.exception("Failed to clear live Gantt flight cache")


def _manual_link_user():
    from .views import _current_apg_user, _can_access
    user = _current_apg_user()
    return user if user and (user.is_admin or _can_access("operations", user)) else None


def _charter_brief_user():
    """Return the signed-in user allowed to work on a charter brief."""
    from .views import _current_apg_user
    return _current_apg_user()


_NZ_AIRPORT_TOWNS = {
    "AKL": "Auckland", "BHE": "Blenheim", "CHC": "Christchurch", "CHT": "Chatham Islands",
    "DUD": "Dunedin", "GIS": "Gisborne", "HLZ": "Hamilton", "HKK": "Hokitika",
    "IVC": "Invercargill", "KKE": "Kerikeri", "NPE": "Napier", "NPL": "New Plymouth",
    "NSN": "Nelson", "OAM": "Oamaru", "PMR": "Palmerston North", "PPQ": "Paraparaumu",
    "ROT": "Rotorua", "TEU": "Te Anau", "TIU": "Timaru", "TRG": "Tauranga",
    "TUO": "Taupo", "WAG": "Whanganui", "WKA": "Wanaka", "WLG": "Wellington",
    "WHK": "Whakatane", "WRE": "Whangarei", "WSZ": "Westport", "ZQN": "Queenstown",
}


def _google_place_is_in_nz(place: dict) -> bool:
    for component in place.get("addressComponents") or []:
        if "country" in (component.get("types") or []):
            return str(component.get("shortText") or "").upper() == "NZ"
    return str(place.get("formattedAddress") or "").casefold().endswith("new zealand")


def _hotel_favourite_payload(favourite: HotelFavourite) -> dict:
    return {
        "id": favourite.id,
        "name": favourite.name,
        "google_place_id": favourite.google_place_id or "",
        "address": favourite.address or "",
        "phone": favourite.phone or "",
        "website": favourite.website or "",
    }


@api_bp.post("/charter/hotels/search")
def api_charter_hotel_search():
    """Search Google Places from the server, keeping the Google key private."""
    if not _charter_brief_user():
        return jsonify(ok=False, error="Sign in is required."), 401
    data = request.get_json(silent=True) or {}
    query = str(data.get("query") or "").strip()
    location = str(data.get("location") or "").strip()
    nz_only = data.get("nz_only") is not False
    if len(query) < 3:
        return jsonify(ok=False, error="Enter at least three characters to search."), 400
    key = str(current_app.config.get("GOOGLE_PLACES_API_KEY") or "").strip()
    if not key:
        return jsonify(ok=False, error="Hotel search has not been configured yet."), 503
    location_name = _NZ_AIRPORT_TOWNS.get(location.upper(), location)
    search_text = " ".join(part for part in (query, location_name, "New Zealand" if nz_only else "") if part)
    try:
        response = requests.post(
            "https://places.googleapis.com/v1/places:searchText",
            headers={
                "Content-Type": "application/json",
                "X-Goog-Api-Key": key,
                "X-Goog-FieldMask": "places.id,places.displayName,places.formattedAddress,places.addressComponents,places.internationalPhoneNumber,places.websiteUri",
            },
            json={"textQuery": search_text, "pageSize": 10, **({"regionCode": "NZ"} if nz_only else {})},
            timeout=10,
        )
        if not response.ok:
            current_app.logger.warning("Google Places hotel search failed with status %s", response.status_code)
            return jsonify(ok=False, error="Hotel search is unavailable. Please try again or enter the details manually."), 502
        places = response.json().get("places", [])
    except requests.RequestException:
        current_app.logger.exception("Google Places hotel search failed")
        return jsonify(ok=False, error="Hotel search is unavailable. Please try again or enter the details manually."), 502
    if nz_only:
        places = [place for place in places if isinstance(place, dict) and _google_place_is_in_nz(place)]
    results = [{
        "google_place_id": str(place.get("id") or ""),
        "name": str((place.get("displayName") or {}).get("text") or ""),
        "address": str(place.get("formattedAddress") or ""),
        "phone": str(place.get("internationalPhoneNumber") or ""),
        "website": str(place.get("websiteUri") or ""),
    } for place in places if isinstance(place, dict) and place.get("displayName")]
    return jsonify(ok=True, hotels=results)


@api_bp.route("/charter/hotel-favourites", methods=["GET", "POST"])
def api_charter_hotel_favourites():
    user = _charter_brief_user()
    if not user:
        return jsonify(ok=False, error="Sign in is required."), 401
    if request.method == "GET":
        favourites = HotelFavourite.query.order_by(HotelFavourite.name).all()
        return jsonify(ok=True, favourites=[_hotel_favourite_payload(item) for item in favourites])
    data = request.get_json(silent=True) or {}
    name = str(data.get("name") or "").strip()
    place_id = str(data.get("google_place_id") or "").strip() or None
    if not name:
        return jsonify(ok=False, error="A hotel name is required."), 400
    favourite = HotelFavourite.query.filter_by(google_place_id=place_id).first() if place_id else None
    if favourite is None:
        favourite = HotelFavourite(name=name, google_place_id=place_id, created_by_user_id=user.id)
        db.session.add(favourite)
    favourite.name = name
    favourite.address = str(data.get("address") or "").strip() or None
    favourite.phone = str(data.get("phone") or "").strip() or None
    favourite.website = str(data.get("website") or "").strip() or None
    db.session.commit()
    return jsonify(ok=True, favourite=_hotel_favourite_payload(favourite))


@api_bp.delete("/charter/hotel-favourites/<int:favourite_id>")
def api_charter_hotel_favourite_delete(favourite_id: int):
    if not _charter_brief_user():
        return jsonify(ok=False, error="Sign in is required."), 401
    favourite = db.session.get(HotelFavourite, favourite_id)
    if not favourite:
        return jsonify(ok=False, error="Hotel favourite was not found."), 404
    db.session.delete(favourite)
    db.session.commit()
    return jsonify(ok=True)


def _manual_link_plan_options() -> list[dict]:
    auth = apg_login(APG_EMAIL, APG_PASSWORD)
    plans = apg_get_plan_list(auth["authorization"], page_size=200, after=None) or []
    options = []
    for plan in plans:
        if not isinstance(plan, dict):
            continue
        plan_id = plan.get("id") or plan.get("plan_id") or plan.get("planId") or plan.get("route_id")
        try:
            plan_id = int(plan_id)
        except (TypeError, ValueError):
            continue
        flight = _first_any(plan, "flight_no", "flightNo", "flight_number", "flightNumber", "callsign", "callSign", "flight") or "Unknown flight"
        dep = _first_any(plan, "adep", "dep", "from", "origin", "departure", "departure_airport", "departure_aerodrome", "departureAerodrome") or "---"
        ades = _first_any(plan, "ades", "dest", "to", "destination", "arrival", "arrival_airport", "arrival_aerodrome", "arrivalAerodrome") or "---"
        etd = _first_any(plan, "eobt", "eobt_utc", "eobtUtc", "etd", "departure_time", "departureTime", "date") or ""
        reg = _first_any(plan, "registration", "aircraft_registration", "aircraftRegistration", "reg") or ""
        etd_key = _apg_plan_eobt_key_from_row(plan)
        def local_time(value):
            if not value:
                return None
            try:
                parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=ZoneInfo("Pacific/Auckland"))
                return parsed.astimezone(ZoneInfo("Pacific/Auckland"))
            except (ValueError, TypeError):
                return None
        etd_nz = local_time(etd_key or etd)
        eta_nz = local_time(_first_any(plan, "eta", "eta_utc", "etaUtc", "arrival_time", "arrivalTime", "estimated_arrival", "estimatedArrival"))
        eta_estimated = False
        if eta_nz is None and etd_nz is not None:
            eet = _apg_plan_eet(plan)
            if eet is not None and eet > 0:
                eta_nz = (etd_nz.astimezone(timezone.utc) + timedelta(minutes=eet)).astimezone(ZoneInfo("Pacific/Auckland"))
                eta_estimated = True
        options.append({"id": plan_id, "flight": str(flight), "dep": str(dep), "ades": str(ades), "etd": str(etd), "reg": str(reg),
                        "dep_iata": next((iata for iata, icao in IATA_TO_ICAO.items() if icao == str(dep).upper()), str(dep)),
                        "etd_local": etd_nz.isoformat() if etd_nz else None,
                        "eta_local": eta_nz.isoformat() if eta_nz else None,
                        "eta_estimated": eta_estimated})
    return sorted(options, key=lambda item: (item["etd"], item["flight"], item["id"]), reverse=True)


@api_bp.route("/dcs/manual-apg-link/<string:envision_flight_id>", methods=["GET", "PUT", "DELETE"])
def api_dcs_manual_apg_link(envision_flight_id: str):
    user = _manual_link_user()
    if not user:
        return jsonify(ok=False, error="Operations permission is required to manage manual flight links."), 403
    flight_id = str(envision_flight_id or "").strip()
    if not flight_id:
        return jsonify(ok=False, error="A valid Envision flight is required."), 400
    if request.method == "GET":
        try:
            return jsonify(ok=True, plans=_manual_link_plan_options())
        except Exception as exc:
            current_app.logger.exception("Unable to load APG plans for manual link")
            return jsonify(ok=False, error=f"Unable to load APG flights: {exc}"), 502
    existing = ManualApgFlightLink.query.filter_by(envision_flight_id=flight_id).first()
    if request.method == "DELETE":
        if existing:
            db.session.delete(existing)
            db.session.commit()
        _clear_live_gantt_cache()
        return jsonify(ok=True)
    try:
        plan_id = int((request.get_json(silent=True) or {}).get("apg_plan_id"))
    except (TypeError, ValueError):
        return jsonify(ok=False, error="Choose an APG flight to link."), 400
    try:
        valid_plan_ids = {item["id"] for item in _manual_link_plan_options()}
    except Exception as exc:
        current_app.logger.exception("Unable to validate APG plan for manual link")
        return jsonify(ok=False, error=f"Unable to validate APG flight: {exc}"), 502
    if plan_id not in valid_plan_ids:
        return jsonify(ok=False, error="The selected APG flight is no longer available."), 400
    duplicate = ManualApgFlightLink.query.filter_by(apg_plan_id=plan_id).first()
    if duplicate and duplicate.envision_flight_id != flight_id:
        return jsonify(ok=False, error="That APG flight is already manually linked to another flight."), 409
    if existing is None:
        existing = ManualApgFlightLink(envision_flight_id=flight_id)
        db.session.add(existing)
    existing.apg_plan_id = plan_id
    existing.linked_by_user_id = user.id
    db.session.commit()
    _clear_live_gantt_cache()
    return jsonify(ok=True, apg_plan_id=plan_id)


@api_bp.route("/dcs/manual-dcs-link/<string:envision_flight_id>", methods=["GET", "PUT", "DELETE"])
def api_dcs_manual_dcs_link(envision_flight_id: str):
    user = _manual_link_user()
    if not user:
        return jsonify(ok=False, error="Operations permission is required to manage manual flight links."), 403
    flight_id = str(envision_flight_id or "").strip()
    dep = str(request.args.get("dep") or "").strip().upper()
    day = str(request.args.get("date") or "").strip()
    designator = str(request.args.get("designator") or "").strip().upper()
    flight_number = str(request.args.get("flight_number") or "").strip()
    existing = ManualDcsFlightLink.query.filter_by(envision_flight_id=flight_id).first()
    if request.method == "DELETE":
        if existing:
            db.session.delete(existing)
            db.session.commit()
        _clear_live_gantt_cache()
        return jsonify(ok=True)
    if not all((flight_id, dep, day, designator, flight_number)):
        return jsonify(ok=False, error="Flight details are incomplete for a DCS search."), 400
    try:
        dcs = fetch_dcs_for_flight(dep, day, designator, flight_number, only_status=False)
        candidates = (dcs or {}).get("Flights", []) if isinstance(dcs, dict) else (dcs or [])
    except Exception as exc:
        current_app.logger.exception("Unable to load DCS flights for manual link")
        return jsonify(ok=False, error=f"Unable to load DCS flights: {exc}"), 502
    candidates = [candidate for candidate in candidates if isinstance(candidate, dict)]
    if request.method == "GET":
        return jsonify(ok=True, flights=[{"index": i, "origin": str(item.get("Origin") or "---"), "destination": str(item.get("Destination") or item.get("ArrivalAirport") or "---"), "flight": str(item.get("FlightNumber") or item.get("Flight") or flight_number), "passengers": len(item.get("Passengers") or [])} for i, item in enumerate(candidates)])
    try:
        index = int((request.get_json(silent=True) or {}).get("index"))
        selected = candidates[index]
    except (TypeError, ValueError, IndexError):
        return jsonify(ok=False, error="Choose a valid DCS flight."), 400
    if existing is None:
        existing = ManualDcsFlightLink(envision_flight_id=flight_id, dcs_flight_json="{}")
        db.session.add(existing)
    existing.dcs_flight_json = json.dumps(selected)
    existing.linked_by_user_id = user.id
    db.session.commit()
    _clear_live_gantt_cache()
    return jsonify(ok=True)


@api_bp.before_app_request
def _apply_session_envision_environment():
    try:
        chosen = session.get("envision_env")
        if chosen:
            set_envision_environment(str(chosen))
    except Exception:
        current_app.logger.exception("Failed to apply session Envision environment")


@api_bp.before_request
def _require_authenticated_operations_api():
    """Keep operational data APIs behind the same role controls as their UI."""
    # The standalone KMH calendar has its own Envision session. Each of these
    # endpoints validates that session with _kmh_require_token.
    if request.endpoint in {
        "api.api_kmh_lookups", "api.api_kmh_flights",
        "api.api_kmh_flight_action", "api.api_kmh_export",
    }:
        return None

    # Power BI cannot use the interactive APG browser session. Its reporting
    # endpoint is protected by an administrator-managed, revocable API key.
    if request.endpoint in _POWERBI_REPORTING_ENDPOINTS:
        supplied_key = request.headers.get("X-API-Key") or ""
        supplied_hash = PowerBiApiKey.hash_secret(supplied_key) if supplied_key else ""
        valid_key = PowerBiApiKey.query.filter_by(key_hash=supplied_hash, revoked_at=None).first() if supplied_hash else None
        if not valid_key:
            return jsonify(ok=False, error="A valid X-API-Key is required."), 401
        return None

    # A passenger's signed self-check-in URL is intentionally public; every
    # other operations endpoint requires an APG account.
    if request.path.startswith("/api/dcs/charter-self-checkin/"):
        return None

    from .views import _current_apg_user, _can_access, _user_permissions

    user = _current_apg_user()
    if not user:
        return jsonify(ok=False, error="Sign in is required."), 401
    if user.is_admin:
        return None

    path = request.path
    required = "crew_briefing" if "/envision/crew_briefing" in path else (
        "charter_checkin" if "/dcs/charter" in path else None
    )
    if required and not _can_access(required, user):
        return jsonify(ok=False, error="You do not have permission for this operation."), 403
    if not required and not _user_permissions(user):
        return jsonify(ok=False, error="You do not have permission for this operation."), 403

# APG (RocketRoute / FlightPlan API)
APG_BASE = os.getenv("APG_BASE", "https://fly.rocketroute.com/api")
APG_APP_KEY = os.getenv("APG_APP_KEY", "")             # Provisioned by APG
APG_API_VERSION = os.getenv("APG_API_VERSION", "1.18") # Must be sent on each call
APG_EMAIL = os.getenv("APG_EMAIL", "")                 # API user email (from APG)
APG_PASSWORD = os.getenv("APG_PASSWORD", "")           # API user password (from APG)
NZ_TZ  = ZoneInfo("Pacific/Auckland")
UTC_TZ = ZoneInfo("UTC")
KMH_REGISTRATION = "ZK-KMH"
KMH_SKILL_KEYWORD = "206"
KMH_NOTE_TYPE_FALLBACK_CODES = {"OPS", "OPERATIONS", "GENERAL", "NOTE"}
KMH_NZ_TZ = ZoneInfo("Pacific/Auckland")
KMH_ALLOWED_ROUTE_PAIRS = {
    ("CHT", "PIT"),
    ("PIT", "CHT"),
    ("CHT", "CHT"),
    ("PIT", "PIT"),
}
KMH_FLIGHT_NUMBER_RE = re.compile(r"^3C\d+$", re.IGNORECASE)
KMH_PLANNING_STATUS_RE = re.compile(r"\bPLANN", re.IGNORECASE)
KMH_SESSION_ID_KEY = "kmh_session_id"


def _parse_iso_date(value: str | None) -> date | None:
    try:
        return date.fromisoformat(str(value)) if value else None
    except ValueError:
        return None


def _parse_local_datetime(day_str: str, time_str: str) -> datetime:
    day = date.fromisoformat(day_str)
    parts = str(time_str or "").split(":")
    if len(parts) < 2:
        raise ValueError("Time must be HH:MM")
    return datetime(day.year, day.month, day.day, int(parts[0]), int(parts[1]), tzinfo=KMH_NZ_TZ)


def _kmh_session_token() -> str | None:
    session_id = str(
        request.headers.get("X-KMH-Session-Id")
        or request.cookies.get(KMH_SESSION_ID_KEY)
        or session.get(KMH_SESSION_ID_KEY)
        or ""
    ).strip()
    record = get_kmh_session(session_id)
    if not record:
        return None
    return str(record.get("token") or "").strip() or None


def _kmh_clear_flask_session() -> None:
    session.pop(KMH_SESSION_ID_KEY, None)
    session.pop("kmh_envision_username", None)


def _kmh_login_redirect_url(reason: str = "expired") -> str:
    return url_for("ui.ops_kmh_login", next=url_for("ui.ops_kmh_calendar"), reason=reason)


def _kmh_session_response(message: str, status_code: int = 401, *, expired: bool = False):
    payload = {
        "ok": False,
        "error": message,
        "redirect_url": _kmh_login_redirect_url("expired" if expired else "login"),
    }
    if expired:
        payload["session_expired"] = True
        _kmh_clear_flask_session()
    resp = make_response(jsonify(payload), status_code)
    if expired:
        resp.delete_cookie(KMH_SESSION_ID_KEY, path=request.script_root or "/")
    return resp


def _kmh_is_unauthorized_error(exc: Exception) -> bool:
    response = getattr(exc, "response", None)
    return isinstance(exc, requests.HTTPError) and getattr(response, "status_code", None) == 401


def _kmh_require_token():
    token = _kmh_session_token()
    if token:
        return token, None
    return None, _kmh_session_response("Your Envision session expired. Sign in again to continue.", expired=True)


def _kmh_handle_error(exc: Exception, log_message: str):
    if _kmh_is_unauthorized_error(exc):
        current_app.logger.warning("%s: Envision returned 401; clearing KMH session", log_message)
        return _kmh_session_response("Your Envision session expired. Sign in again to continue.", expired=True)
    current_app.logger.exception(log_message)
    return jsonify(ok=False, error=str(exc)), 502


def _display_employee_name(row: dict) -> str:
    first = str(row.get("firstName") or "").strip()
    last = str(row.get("surname") or "").strip()
    if first or last:
        return f"{first} {last}".strip()
    return str(row.get("shortDisplayName") or row.get("employeeUsername") or row.get("employeeNo") or "").strip()


def _normalise_reg(value: str | None) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(value or "").upper())


def _is_kmh_flight(row: dict) -> bool:
    wanted = _normalise_reg(KMH_REGISTRATION)
    candidates = {
        _normalise_reg(row.get("flightRegistrationDescription")),
        _normalise_reg(row.get("aircraftRegistration")),
        _normalise_reg(row.get("registration")),
        _normalise_reg(row.get("flightLineDescription")),
        _normalise_reg(row.get("aircraftDescription")),
    }
    return wanted in candidates


def _employee_skill_names(row: dict) -> set[str]:
    names: set[str] = set()
    desc = str(row.get("description") or "").strip()
    if desc:
        names.add(desc)
    return names


def _is_valid_kmh_skill(name: str) -> bool:
    upper = str(name or "").upper()
    return KMH_SKILL_KEYWORD in upper


def _resolve_kmh_registration(token: str) -> dict:
    regs = envision_get_line_registrations(token)
    match = next((r for r in regs if str(r.get("registration") or "").strip().upper() == KMH_REGISTRATION), None)
    if not match:
        raise RuntimeError(f"{KMH_REGISTRATION} was not found in Envision line registrations.")
    return match


def _resolve_place_id(token: str, code: str) -> tuple[int, str]:
    wanted = str(code or "").strip().upper()
    if not wanted:
        raise RuntimeError("Aerodrome code is required.")
    for row in envision_get_places(token):
        candidates = {
            str(row.get("place") or "").strip().upper(),
            str(row.get("iataCode") or "").strip().upper(),
            str(row.get("icaoCode") or "").strip().upper(),
        }
        if wanted in candidates and row.get("id") not in (None, ""):
            label = str(row.get("iataCode") or row.get("icaoCode") or row.get("place") or wanted).strip().upper()
            return int(row["id"]), label
    raise RuntimeError(f"Place '{wanted}' was not found in Envision.")


def _resolve_note_type_id(token: str) -> int:
    note_types = envision_get_flight_note_types(token)

    def _truthy_flag(value) -> bool:
        if isinstance(value, bool):
            return value
        text = str(value or "").strip().upper()
        return text in {"1", "TRUE", "YES", "Y"}

    for row in note_types:
        code = str(row.get("noteTypeCode") or row.get("code") or "").strip().upper()
        desc = str(row.get("description") or "").strip().upper()
        if code in KMH_NOTE_TYPE_FALLBACK_CODES or desc in KMH_NOTE_TYPE_FALLBACK_CODES:
            return int(row["id"])
    for row in note_types:
        if not _truthy_flag(row.get("crewView")) and row.get("id") not in (None, ""):
            return int(row["id"])
    raise RuntimeError("No non-crew Envision flight note type is available.")


def _resolve_captain_position_id(token: str) -> int:
    captains = sorted(
        [p for p in envision_get_crew_positions(token) if p.get("isCaptain") and p.get("id") not in (None, "")],
        key=lambda p: (int(p.get("displayOrder") or 9999), int(p.get("id") or 0)),
    )
    if not captains:
        raise RuntimeError("No captain crew position is configured in Envision.")
    return int(captains[0]["id"])


def _kmh_pilot_options(token: str) -> list[dict]:
    employees = envision_get_employees(token)
    skills = envision_get_employee_skills(token)
    skills_by_employee: dict[int, set[str]] = {}
    for row in skills:
        emp_id = int(row.get("employeeId") or 0)
        if emp_id <= 0:
            continue
        skills_by_employee.setdefault(emp_id, set()).update(_employee_skill_names(row))
    pilots: list[dict] = []
    for emp in employees:
        emp_id = int(emp.get("id") or 0)
        if emp_id <= 0:
            continue
        active_skills = skills_by_employee.get(emp_id) or set()
        if not active_skills:
            continue
        if not any(_is_valid_kmh_skill(s) for s in active_skills):
            continue
        pilots.append({
            "employee_id": emp_id,
            "employee_no": str(emp.get("employeeNo") or "").strip().upper(),
            "name": _display_employee_name(emp),
            "skills": sorted(s for s in active_skills if _is_valid_kmh_skill(s)),
        })
    pilots.sort(key=lambda row: ((row.get("name") or "").upper(), row.get("employee_no") or ""))
    return pilots


def _kmh_range_bounds(date_from: date, date_to: date) -> tuple[datetime, datetime]:
    start_nz = datetime.combine(date_from, datetime.min.time(), tzinfo=KMH_NZ_TZ)
    end_nz = datetime.combine(date_to + timedelta(days=1), datetime.min.time(), tzinfo=KMH_NZ_TZ)
    return start_nz.astimezone(timezone.utc), end_nz.astimezone(timezone.utc)


def _serialize_kmh_flight(row: dict, note_text: str, pilot_name: str) -> dict:
    dep_est = row.get("departureEstimate") or row.get("departureScheduled")
    arr_est = row.get("arrivalEstimate") or row.get("arrivalScheduled")

    def _to_local_text(raw: str | None) -> tuple[str | None, str | None]:
        if not raw:
            return None, None
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        local_dt = dt.astimezone(KMH_NZ_TZ)
        return local_dt.date().isoformat(), local_dt.strftime("%H:%M")

    flight_date, etd = _to_local_text(dep_est)
    _arr_date, eta = _to_local_text(arr_est)
    return {
        "id": row.get("id"),
        "flight_number": row.get("flightNumberDescription") or row.get("flightNumber") or "",
        "dep": row.get("departurePlaceDescription") or row.get("departurePlaceId") or "",
        "arr": row.get("arrivalPlaceDescription") or row.get("arrivalPlaceId") or "",
        "registration": row.get("flightRegistrationDescription") or row.get("aircraftRegistration") or "",
        "flight_date": flight_date,
        "etd": etd,
        "eta": eta,
        "note": note_text,
        "expected_passengers": None,
        "expected_cargo_kg": None,
        "pilot": pilot_name,
        "status": row.get("flightStatusDescription") or row.get("flightStatusId") or "",
        "flight_type": row.get("flightTypeDescription") or row.get("flightTypeId") or "",
        "flight_type_id": row.get("flightTypeId"),
        "envision_flight_id": row.get("id"),
    }


def _parse_kmh_expected_fields(note_text: str | None) -> dict:
    text = str(note_text or "")
    passengers = None
    cargo_kg = None
    body_lines: list[str] = []
    for raw_line in text.splitlines():
        line = str(raw_line or "").strip()
        if not line:
            continue
        if re.match(r"(?i)^Expected\s+Passengers?\s*:", line):
            continue
        if re.match(r"(?i)^Expected\s+Cargo\s*:", line):
            continue
        body_lines.append(line)

    m = re.search(r"(?im)^\s*Expected\s+Passengers?\s*:\s*(\d+)\s*$", text)
    if m:
        try:
            passengers = int(m.group(1))
        except ValueError:
            passengers = None

    m = re.search(r"(?im)^\s*Expected\s+Cargo\s*:\s*([0-9]+(?:\.[0-9]+)?)\s*kg?\s*$", text)
    if m:
        try:
            cargo_kg = float(m.group(1))
        except ValueError:
            cargo_kg = None

    return {
        "expected_passengers": passengers,
        "expected_cargo_kg": cargo_kg,
        "note_body": "\n".join(body_lines).strip(),
    }


def _compose_kmh_note(note_text: str | None, expected_passengers: int | None, expected_cargo_kg: float | None) -> str:
    parts: list[str] = []
    base_note = str(note_text or "").strip()
    if base_note:
        parts.append(base_note)
    meta: list[str] = []
    if expected_passengers not in (None, ""):
        meta.append(f"Expected Passengers: {int(expected_passengers)}")
    if expected_cargo_kg not in (None, ""):
        cargo_val = float(expected_cargo_kg)
        cargo_txt = f"{cargo_val:g}"
        meta.append(f"Expected Cargo: {cargo_txt} kg")
    if meta:
        parts.append("\n".join(meta))
    return "\n".join(parts).strip()


def _is_kmh_planning_status(value: str | None) -> bool:
    return bool(KMH_PLANNING_STATUS_RE.search(str(value or "")))


def _crew_position_id(row: dict) -> int:
    try:
        return int(row.get("position_id") or row.get("crewPositionId") or row.get("positionId") or 0)
    except (TypeError, ValueError):
        return 0


def _is_pic_position_label(value: str | None) -> bool:
    return str(value or "").strip().upper() in {"PIC", "CPT", "CAPTAIN"}


def _crew_summary_for_calendar(
    crew: list[dict],
    pic_pos_ids: set[int] | None = None,
    pilot_pos_ids: set[int] | None = None,
) -> tuple[str, str]:
    pic_pos_ids = pic_pos_ids or set()
    pilot_pos_ids = pilot_pos_ids or set()
    pilot = next(
        (
            c for c in crew
            if c.get("employee_id") and (_crew_position_id(c) in pic_pos_ids or _is_pic_position_label(c.get("position")))
        ),
        None,
    )
    if not pilot:
        pilot = next((c for c in crew if c.get("employee_id") and c.get("is_pilot_flying")), None)
    if not pilot:
        pilot = next(
            (
                c for c in crew
                if c.get("employee_id") and (_crew_position_id(c) in pilot_pos_ids or c.get("is_pilot"))
            ),
            None,
        )
    crew_code = str((pilot or {}).get("employee_no") or "").strip()
    crew_name = str((pilot or {}).get("name") or "").strip()
    return crew_name, crew_code


def _fetch_kmh_note_text(token: str, flight_id: int) -> str:
    merged: list[str] = []
    seen: set[str] = set()
    for crew_view in (False, True):
        try:
            notes = envision_get_flight_notes(token, flight_id, crew_view=crew_view) or []
        except Exception:
            notes = []
        for note in notes:
            text = str(note.get("text") or "").strip()
            if not text:
                continue
            note_key = str(note.get("id") or text)
            if note_key in seen:
                continue
            seen.add(note_key)
            merged.append(text)
    return " | ".join(merged)


def _friendly_kmh_create_error(exc: Exception) -> str:
    message = str(exc or "").strip()
    if "body=" not in message:
        return message
    raw_body = message.split("body=", 1)[1].strip()
    try:
        payload, _ = json.JSONDecoder().raw_decode(raw_body)
    except Exception:
        return message
    messages = payload.get("messages") or []
    if not isinstance(messages, list):
        return message
    for item in messages:
        text = str(item or "").strip()
        if "Flights overlaps with existing flights" in text:
            return (
                "This flight overlaps an existing Envision flight for ZK-KMH. "
                "Adjust the time, or if the overlap is intentional it needs to be created with confirmation."
            )
    return "; ".join(str(item).strip() for item in messages if str(item).strip()) or message


def _kmh_envision_error_payload(exc: Exception) -> dict:
    message = str(exc or "").strip()
    if "body=" not in message:
        return {}
    raw_body = message.split("body=", 1)[1].strip()
    try:
        payload, _ = json.JSONDecoder().raw_decode(raw_body)
    except Exception:
        return {}
    return payload if isinstance(payload, dict) else {}


def _kmh_requires_confirmation(exc: Exception) -> bool:
    payload = _kmh_envision_error_payload(exc)
    return str(payload.get("typeDescription") or "").strip().upper() == "REQUIRES_CONFIRMATION"


def _kmh_captain_position_id_for_setup(setup_context: dict | None, pic_pos_ids: set[int], fallback_position_id: int) -> int:
    setup_items = list((setup_context or {}).get("items") or [])
    setup_pic_items = []
    for item in setup_items:
        try:
            pos_id = int(item.get("crewPositionId") or 0)
        except (TypeError, ValueError):
            continue
        if pos_id in pic_pos_ids:
            setup_pic_items.append(item)
    if not setup_pic_items:
        return fallback_position_id
    setup_pic_items.sort(key=lambda item: (int(item.get("displayOrder") or 0), int(item.get("id") or 0)))
    return int(setup_pic_items[0].get("crewPositionId") or fallback_position_id)


def _kmh_flight_context_ids(flight_times: dict) -> tuple[int, int, int]:
    return (
        int(flight_times.get("flightTypeId") or flight_times.get("journeyTypeId") or flight_times.get("typeId") or 0),
        int(flight_times.get("flightModelId") or flight_times.get("modelId") or 0),
        int(flight_times.get("flightRegistrationId") or flight_times.get("registrationId") or 0),
    )


def _kmh_pic_position_for_type(token: str, flight_type_id: int, model_id: int, reg_id: int) -> tuple[int | None, dict]:
    pic_pos_ids, _pilot_pos_ids = build_pic_pilot_position_sets(token)
    setup, setup_ctx = _resolve_kmh_crew_setup_context(token, flight_type_id, model_id, reg_id)
    diag = {
        "flightTypeId": flight_type_id,
        "modelId": model_id,
        "regId": reg_id,
        "setupId": int((setup_ctx or {}).get("setupId") or 0) or None,
        "setup": setup,
        "picPositionIds": sorted(pic_pos_ids),
    }
    if not setup_ctx:
        diag["reason"] = "no_matching_crew_setup"
        return None, diag
    position_id = _kmh_captain_position_id_for_setup(setup_ctx, pic_pos_ids, 0)
    if position_id <= 0:
        diag["reason"] = "no_pic_position_in_setup"
        return None, diag
    diag["crewPositionId"] = position_id
    return position_id, diag


def _kmh_default_crew_capable_flight_type(token: str, model_id: int, reg_id: int) -> dict | None:
    preferred_type_id = 15
    try:
        preferred_type_id = int(os.getenv("KMH_DEFAULT_FLIGHT_TYPE_ID", "15") or 15)
    except (TypeError, ValueError):
        preferred_type_id = 15
    candidates = []
    for row in (envision_get_flight_types(token) or []):
        if row.get("id") in (None, ""):
            continue
        type_id = int(row.get("id"))
        position_id, diag = _kmh_pic_position_for_type(token, type_id, model_id, reg_id)
        if not position_id:
            continue
        desc = str(row.get("description") or row.get("flightType") or row.get("flightTypeCode") or row.get("id")).strip()
        code = str(row.get("flightTypeCode") or "").strip()
        candidates.append({
            "id": type_id,
            "description": desc,
            "code": code,
            "new_journey_default": bool(row.get("newJourneyDefault")),
            "kmh_pic_position_id": position_id,
            "crew_setup": diag,
        })
    if not candidates:
        return None
    candidates.sort(key=lambda row: (
        int(row.get("id") or 0) != preferred_type_id,
        str(row.get("description") or "").strip().upper() != "CHARTER",
        "PASSENGER" not in str(row.get("description") or "").upper(),
        not bool(row.get("new_journey_default")),
        str(row.get("description") or "").upper(),
        int(row.get("id") or 0),
    ))
    return candidates[0]


def _kmh_crew_update_payload(flight_id: int, crew_id: int, employee_id: int) -> dict:
    return {
        "id": int(crew_id),
        "flightId": int(flight_id),
        "employeeId": int(employee_id),
    }


def _kmh_crew_create_payload(flight_id: int, crew_position_id: int, employee_id: int) -> dict:
    return {
        "flightId": int(flight_id),
        "crewPositionId": int(crew_position_id),
        "employeeId": int(employee_id),
    }


def _get_kmh_editable_note(token: str, flight_id: int) -> dict | None:
    try:
        notes = envision_get_flight_notes(token, flight_id, crew_view=False) or []
    except Exception:
        notes = []
    if not isinstance(notes, list) or not notes:
        return None
    metadata_note = next(
        (
            note for note in notes
            if re.search(r"(?im)^\s*Expected\s+(Passengers?|Cargo)\s*:", str(note.get("text") or ""))
        ),
        None,
    )
    return metadata_note or notes[0]


def _assign_kmh_pilot_to_existing_or_new_slot(token: str, flight_id: int, pilot_employee_id: int) -> int | None:
    captain_position_id = _resolve_captain_position_id(token)
    pic_pos_ids, pilot_pos_ids = build_pic_pilot_position_sets(token)
    crew_rows = envision_get_flight_crew(token, flight_id) or []
    flight_times = envision_get_flight_times(token, flight_id) or {}
    flight_type_id, model_id, reg_id = _kmh_flight_context_ids(flight_times)
    try:
        _, setup_ctx = _resolve_kmh_crew_setup_context(
            token,
            flight_type_id,
            model_id,
            reg_id,
        )
    except Exception:
        setup_ctx = None
    captain_position_id = _kmh_captain_position_id_for_setup(setup_ctx, pic_pos_ids, captain_position_id)

    preferred_open_row = None
    fallback_open_row = None
    for row in crew_rows:
        try:
            row_id = int(row.get("id") or 0)
            pos_id = int(row.get("crewPositionId") or row.get("positionId") or 0)
            employee_id = int(row.get("employeeId") or 0)
        except (TypeError, ValueError):
            continue
        if row_id <= 0 or employee_id > 0:
            continue
        if pos_id == captain_position_id or pos_id in pic_pos_ids:
            preferred_open_row = row
            break
        if pos_id in pilot_pos_ids:
            fallback_open_row = fallback_open_row or row

    target_row = preferred_open_row or fallback_open_row
    crew_id = None
    if target_row:
        crew_id = int(target_row.get("id") or 0)
        payload = _kmh_crew_update_payload(flight_id, crew_id, pilot_employee_id)
        envision_update_flight_crew(token, flight_id, crew_id, payload)
    else:
        if not setup_ctx:
            raise RuntimeError(
                "Cannot create KMH crew because this flight type has no crew setup "
                f"for model={model_id}, registration={reg_id}, flightType={flight_type_id}. "
                "Use a KMH flight type with a CPT/PIC setup, such as Charter."
            )
        payload = _kmh_crew_create_payload(flight_id, captain_position_id, pilot_employee_id)
        crew_row = envision_create_flight_crew(token, flight_id, payload)
        if crew_row.get("id") not in (None, ""):
            crew_id = int(crew_row["id"])

    if crew_id:
        for row in crew_rows:
            try:
                row_id = int(row.get("id") or 0)
                pos_id = int(row.get("crewPositionId") or row.get("positionId") or 0)
            except (TypeError, ValueError):
                continue
            if row_id <= 0 or pos_id not in pilot_pos_ids:
                continue
            envision_set_flight_crew_pilot_flying(token, flight_id, row_id, row_id == crew_id)
        envision_set_flight_crew_pilot_flying(token, flight_id, crew_id, True)
    return crew_id


def _change_kmh_pilot_for_existing_flight(token: str, flight_id: int, pilot_employee_id: int) -> int | None:
    captain_position_id = _resolve_captain_position_id(token)
    pic_pos_ids, pilot_pos_ids = build_pic_pilot_position_sets(token)
    crew_rows = envision_get_flight_crew(token, flight_id) or []
    flight_times = envision_get_flight_times(token, flight_id) or {}
    try:
        flight_type_id, model_id, reg_id = _kmh_flight_context_ids(flight_times)
        _, setup_ctx = _resolve_kmh_crew_setup_context(
            token,
            flight_type_id,
            model_id,
            reg_id,
        )
    except Exception:
        setup_ctx = None
    captain_position_id = _kmh_captain_position_id_for_setup(setup_ctx, pic_pos_ids, captain_position_id)

    pilot_rows = []
    for row in crew_rows:
        try:
            row_id = int(row.get("id") or 0)
            pos_id = int(row.get("crewPositionId") or row.get("positionId") or 0)
            employee_id = int(row.get("employeeId") or 0)
        except (TypeError, ValueError):
            continue
        if row_id <= 0 or pos_id not in pilot_pos_ids:
            continue
        pilot_rows.append((row, pos_id, employee_id))

    target_row = None
    for row, pos_id, employee_id in pilot_rows:
        if (pos_id == captain_position_id or pos_id in pic_pos_ids) and employee_id <= 0:
            target_row = row
            break
    if target_row is None:
        for row, pos_id, _employee_id in pilot_rows:
            if pos_id == captain_position_id or pos_id in pic_pos_ids:
                target_row = row
                break
    if target_row is None:
        target_row = next((row for row, _pos_id, _employee_id in pilot_rows if bool(row.get("isPilotFlying"))), None)
    if target_row is None:
        target_row = next((row for row, _pos_id, employee_id in pilot_rows if employee_id <= 0), None)

    if target_row:
        crew_id = int(target_row.get("id") or 0)
        payload = _kmh_crew_update_payload(flight_id, crew_id, pilot_employee_id)
        envision_update_flight_crew(token, flight_id, crew_id, payload)
        for row in crew_rows:
            try:
                row_id = int(row.get("id") or 0)
                row_pos_id = int(row.get("crewPositionId") or row.get("positionId") or 0)
            except (TypeError, ValueError):
                continue
            if row_id <= 0 or row_pos_id not in pilot_pos_ids:
                continue
            envision_set_flight_crew_pilot_flying(token, flight_id, row_id, row_id == crew_id)
        envision_set_flight_crew_pilot_flying(token, flight_id, crew_id, True)
        return crew_id

    if not crew_rows:
        return _assign_kmh_pilot_to_existing_or_new_slot(token, flight_id, pilot_employee_id)
    return None


@api_bp.get("/kmh/lookups")
def api_kmh_lookups():
    try:
        token, auth_resp = _kmh_require_token()
        if auth_resp:
            return auth_resp
        pilots = _kmh_pilot_options(token)
        kmh_reg = _resolve_kmh_registration(token)
        kmh_model_id = int(kmh_reg.get("modelId") or 0)
        kmh_reg_id = int(kmh_reg.get("id") or 0)
        pic_pos_ids, _pilot_pos_ids = build_pic_pilot_position_sets(token)
        setups = envision_get_crew_position_setups(token) or []
        setup_items = envision_get_crew_position_setup_items(token) or []

        def _type_pic_position_id(type_id: int) -> int | None:
            matching = [
                s for s in setups
                if int(s.get("journeyTypeId") or 0) == int(type_id)
                and int(s.get("modelId") or 0) == kmh_model_id
            ]
            chosen = (
                next((s for s in matching if int(s.get("regId") or 0) == kmh_reg_id and kmh_reg_id > 0), None)
                or next((s for s in matching if int(s.get("regId") or 0) == 0), None)
            )
            setup_id = int((chosen or {}).get("id") or 0)
            if setup_id <= 0:
                return None
            candidates = [
                int(item.get("crewPositionId") or 0)
                for item in setup_items
                if int(item.get("crewPositionSetupId") or 0) == setup_id
                and int(item.get("crewPositionId") or 0) in pic_pos_ids
            ]
            return candidates[0] if candidates else None

        flight_types = [
            {
                "id": int(row.get("id")),
                "description": str(row.get("description") or row.get("flightType") or row.get("flightTypeCode") or row.get("id")),
                "code": str(row.get("flightTypeCode") or ""),
                "new_journey_default": bool(row.get("newJourneyDefault")),
                "kmh_pic_position_id": _type_pic_position_id(int(row.get("id"))),
            }
            for row in (envision_get_flight_types(token) or [])
            if row.get("id") not in (None, "")
        ]
        flight_types = [row for row in flight_types if row.get("kmh_pic_position_id")]
        cancel_codes = [
            {
                "id": int(row.get("id")),
                "code": str(row.get("code") or row.get("cancelCode") or row.get("cancelCodeCode") or "").strip().upper(),
                "description": str(row.get("description") or row.get("name") or row.get("remarks") or "").strip(),
            }
            for row in (envision_get_cancel_codes(token) or [])
            if row.get("id") not in (None, "")
        ]
        flight_types.sort(key=lambda row: (not row["new_journey_default"], row["description"].upper()))
        cancel_codes.sort(key=lambda row: ((row.get("code") or row.get("description") or "").upper(), row["id"]))
        return jsonify(ok=True, pilots=pilots, flight_types=flight_types, cancel_codes=cancel_codes, registration=KMH_REGISTRATION)
    except Exception as e:
        return _kmh_handle_error(e, "api_kmh_lookups failed")


@api_bp.route("/kmh/flights", methods=["GET", "POST"])
def api_kmh_flights():
    if request.method == "GET":
        date_from = _parse_iso_date(request.args.get("date_from")) or date.today().replace(day=1)
        date_to = _parse_iso_date(request.args.get("date_to")) or (date_from + timedelta(days=41))
        try:
            token, auth_resp = _kmh_require_token()
            if auth_resp:
                return auth_resp
            start_utc, end_utc = _kmh_range_bounds(date_from, date_to)
            flights = envision_get_flights(token, start_utc, end_utc) or []
            kmh_rows = [row for row in flights if _is_kmh_flight(row)]
            items: list[dict] = []
            pic_pos_ids, pilot_pos_ids = build_pic_pilot_position_sets(token)
            for row in kmh_rows:
                fid = row.get("id")
                if not fid:
                    continue
                try:
                    crew = fetch_envision_crew_for_apg(int(fid), include_available_employees=False)
                except Exception:
                    crew = []
                note_text = _fetch_kmh_note_text(token, int(fid))
                pilot_row = next(
                    (
                        c for c in crew
                        if c.get("employee_id") and (_crew_position_id(c) in pic_pos_ids or _is_pic_position_label(c.get("position")))
                    ),
                    None,
                )
                if not pilot_row:
                    pilot_row = next((c for c in crew if c.get("employee_id") and c.get("is_pilot_flying")), None)
                if not pilot_row:
                    pilot_row = next(
                        (
                            c for c in crew
                            if c.get("employee_id") and (_crew_position_id(c) in pilot_pos_ids or c.get("is_pilot"))
                        ),
                        None,
                    )
                pilot_name, crew_code = _crew_summary_for_calendar(crew, pic_pos_ids, pilot_pos_ids)
                item = _serialize_kmh_flight(row, note_text, pilot_name)
                item.update(_parse_kmh_expected_fields(note_text))
                item["note_display"] = item.get("note_body") or note_text
                item["crew_code"] = crew_code
                item["pilot_employee_id"] = int((pilot_row or {}).get("employee_id") or 0)
                item["crew"] = [
                    {
                        "position": c.get("position"),
                        "name": c.get("name"),
                        "employee_no": c.get("employee_no"),
                        "is_operating": c.get("is_operating"),
                        "is_pilot_flying": c.get("is_pilot_flying"),
                        "employee_id": c.get("employee_id"),
                    }
                    for c in crew
                ]
                items.append(item)
            items.sort(key=lambda row: ((row.get("flight_date") or ""), (row.get("etd") or ""), str(row.get("flight_number") or "")))
            return jsonify(ok=True, flights=items)
        except Exception as e:
            return _kmh_handle_error(e, "api_kmh_flights GET failed")

    data = request.get_json(force=True) or {}
    try:
        dep_code = str(data.get("dep") or "").strip().upper()
        arr_code = str(data.get("arr") or "").strip().upper()
        flight_day = str(data.get("flight_date") or "").strip()
        etd_local = str(data.get("etd") or "").strip()
        eta_local = str(data.get("eta") or "").strip()
        note_text = str(data.get("note") or "").strip()
        expected_passengers_raw = data.get("expected_passengers")
        expected_cargo_kg_raw = data.get("expected_cargo_kg")
        pilot_employee_id = int(data.get("pilot_employee_id") or 0)
        flight_type_id = int(data.get("flight_type_id") or 0)
        flight_number = str(data.get("flight_number") or "").strip().upper()
        if not (dep_code and arr_code and flight_day and etd_local and eta_local and pilot_employee_id and flight_type_id):
            return jsonify(ok=False, error="dep, arr, flight_date, etd, eta, pilot_employee_id and flight_type_id are required"), 400
        if (dep_code, arr_code) not in KMH_ALLOWED_ROUTE_PAIRS:
            return jsonify(ok=False, error="Route must be CHT-PIT, PIT-CHT, CHT-CHT, or PIT-PIT."), 400
        if not KMH_FLIGHT_NUMBER_RE.fullmatch(flight_number):
            return jsonify(ok=False, error="Flight number must be in the format 3C followed by digits, e.g. 3C1."), 400
        etd_dt = _parse_local_datetime(flight_day, etd_local)
        eta_dt = _parse_local_datetime(flight_day, eta_local)
        if eta_dt <= etd_dt:
            eta_dt += timedelta(days=1)
    except (TypeError, ValueError) as e:
        return jsonify(ok=False, error=f"Invalid request: {e}"), 400

    try:
        token, auth_resp = _kmh_require_token()
        if auth_resp:
            return auth_resp
        pilot = next((row for row in _kmh_pilot_options(token) if int(row.get("employee_id") or 0) == pilot_employee_id), None)
        if not pilot:
            return jsonify(ok=False, error="Selected pilot is not a valid 206 (CPT) employee."), 400
        kmh_reg = _resolve_kmh_registration(token)
        pic_position_id, pic_diag = _kmh_pic_position_for_type(
            token,
            flight_type_id,
            int(kmh_reg.get("modelId") or 0),
            int(kmh_reg.get("id") or 0),
        )
        if not pic_position_id:
            return jsonify(
                ok=False,
                error=(
                    "Selected flight type cannot have KMH crew assigned because Envision has no CPT/PIC crew setup "
                    "for ZK-KMH. Use a flight type such as Charter."
                ),
                crew_setup=pic_diag,
            ), 400
        dep_place_id, dep_label = _resolve_place_id(token, dep_code)
        arr_place_id, arr_label = _resolve_place_id(token, arr_code)
        try:
            expected_passengers = int(expected_passengers_raw) if expected_passengers_raw not in (None, "") else None
        except (TypeError, ValueError):
            return jsonify(ok=False, error="Expected passenger count must be a whole number."), 400
        try:
            expected_cargo_kg = float(expected_cargo_kg_raw) if expected_cargo_kg_raw not in (None, "") else None
        except (TypeError, ValueError):
            return jsonify(ok=False, error="Expected cargo must be a number."), 400
        note_text = _compose_kmh_note(note_text, expected_passengers, expected_cargo_kg)
        create_payload = {
            "ignoreValidations": False,
            "flightDate": etd_dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "departurePlaceId": dep_place_id,
            "arrivalPlaceId": arr_place_id,
            "scheduledTimeDeparture": etd_dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "scheduledTimeArrival": eta_dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "flightTypeId": flight_type_id,
            "modelId": int(kmh_reg.get("modelId") or 0),
            "registrationId": int(kmh_reg.get("id") or 0),
            "flightNumber": flight_number or None,
        }
        try:
            created = envision_create_flight(token, create_payload)
        except Exception as create_exc:
            error_payload = _kmh_envision_error_payload(create_exc)
            messages = error_payload.get("messages") or []
            place_mismatch = (
                isinstance(messages, list) and len(messages) > 0
                and all("place mismatch with previous flight" in str(item).lower() for item in messages)
            )
            if place_mismatch and data.get("confirm_place_mismatch") is not True:
                return jsonify(ok=False, confirmation_required=True,
                               error="; ".join(str(item) for item in messages)), 409
            if not place_mismatch and not _kmh_requires_confirmation(create_exc):
                raise
            create_payload["ignoreValidations"] = True
            created = envision_create_flight(token, create_payload)
        flight_id = int(created.get("id") or 0)
        if flight_id <= 0:
            raise RuntimeError(f"Unexpected Envision create response: {created!r}")

        warnings: list[str] = []
        crew_id = None
        try:
            crew_id = _assign_kmh_pilot_to_existing_or_new_slot(token, flight_id, pilot_employee_id)
        except Exception as crew_exc:
            current_app.logger.exception("KMH pilot assignment failed for flight %s", flight_id)
            warnings.append(
                "Flight was created in Envision, but pilot assignment failed. "
                "The flight may need crew to be assigned manually in Envision."
            )

        note_id = None
        if note_text:
            try:
                note_resp = envision_post_flight_note(token, flight_id, {
                    "flightId": flight_id,
                    "noteTypeId": _resolve_note_type_id(token),
                    "text": note_text,
                    "isImportant": False,
                })
                note_id = note_resp.get("id")
            except Exception:
                current_app.logger.exception("KMH note save failed for flight %s", flight_id)
                warnings.append(
                    "Flight was created, but the note could not be saved to Envision."
                )

        return jsonify(
            ok=True,
            flight_id=flight_id,
            crew_id=crew_id,
            note_id=note_id,
            registration=KMH_REGISTRATION,
            dep=dep_label,
            arr=arr_label,
            pilot=pilot.get("name"),
            expected_passengers=expected_passengers,
            expected_cargo_kg=expected_cargo_kg,
            warnings=warnings,
        )
    except Exception as e:
        if _kmh_is_unauthorized_error(e):
            return _kmh_handle_error(e, "api_kmh_flights POST failed")
        current_app.logger.exception("api_kmh_flights POST failed")
        return jsonify(ok=False, error=_friendly_kmh_create_error(e)), 502


@api_bp.patch("/kmh/flights/<int:flight_id>")
def api_kmh_flight_action(flight_id: int):
    data = request.get_json(force=True) or {}
    action = str(data.get("action") or "").strip().lower()
    if action not in {"reschedule", "cancel", "change_pilot", "update_details", "change_type"}:
        return jsonify(ok=False, error="action must be 'reschedule', 'cancel', 'change_pilot', 'update_details', or 'change_type'"), 400

    try:
        token, auth_resp = _kmh_require_token()
        if auth_resp:
            return auth_resp
        base = envision_get_flight_times(token, flight_id)
        status_text = str(base.get("flightStatusDescription") or base.get("flightStatus") or base.get("flightStatusId") or "").strip()
        if not _is_kmh_planning_status(status_text):
            return jsonify(ok=False, error=f"Flight is '{status_text or 'unknown'}'. Only planning flights can be edited or cancelled."), 400

        if action == "change_pilot":
            pilot_employee_id = int(data.get("pilot_employee_id") or 0)
            if pilot_employee_id <= 0:
                return jsonify(ok=False, error="pilot_employee_id is required to change the pilot"), 400
            pilot = next((row for row in _kmh_pilot_options(token) if int(row.get("employee_id") or 0) == pilot_employee_id), None)
            if not pilot:
                return jsonify(ok=False, error="Selected pilot is not a valid 206 (CPT) employee."), 400
            repair = None
            try:
                crew_id = _change_kmh_pilot_for_existing_flight(token, flight_id, pilot_employee_id)
            except RuntimeError as exc:
                message = str(exc)
                if "has no crew setup" not in message:
                    raise
                current_type_id, model_id, reg_id = _kmh_flight_context_ids(base)
                crew_rows = envision_get_flight_crew(token, flight_id) or []
                if crew_rows:
                    return jsonify(ok=False, error=message), 400
                repair_type = _kmh_default_crew_capable_flight_type(token, model_id, reg_id)
                if not repair_type:
                    return jsonify(ok=False, error=message), 400
                change_body = {
                    "flightId": flight_id,
                    "typeId": int(repair_type["id"]),
                    "crewPositions": [],
                }
                change_result = envision_change_type(token, flight_id, change_body)
                repair = {
                    "from_type_id": current_type_id,
                    "to_type_id": int(repair_type["id"]),
                    "to_type": repair_type.get("description"),
                    "change_type_result": change_result,
                }
                crew_id = _assign_kmh_pilot_to_existing_or_new_slot(token, flight_id, pilot_employee_id)
            if not crew_id:
                return jsonify(
                    ok=False,
                    error=(
                        "No existing pilot crew row was found on this flight, so no crew slot was created. "
                        "Refresh the calendar and check the raw crew for this flight."
                    ),
                ), 400
            return jsonify(ok=True, action="change_pilot", flight_id=flight_id, crew_id=crew_id, pilot=pilot.get("name"), repair=repair)

        if action == "change_type":
            try:
                new_type_id = int(data.get("flight_type_id") or data.get("type_id") or 0)
            except (TypeError, ValueError):
                new_type_id = 0
            if new_type_id <= 0:
                return jsonify(ok=False, error="flight_type_id is required to change the flight type"), 400
            current_type_id, model_id, reg_id = _kmh_flight_context_ids(base)
            position_id, type_diag = _kmh_pic_position_for_type(token, new_type_id, model_id, reg_id)
            if not position_id:
                return jsonify(
                    ok=False,
                    error=(
                        "Selected flight type cannot have KMH crew assigned because Envision has no CPT/PIC crew setup "
                        "for ZK-KMH."
                    ),
                    crew_setup=type_diag,
                ), 400
            type_row = next(
                (row for row in (envision_get_flight_types(token) or []) if int(row.get("id") or 0) == new_type_id),
                {},
            )
            type_label = str(
                type_row.get("description")
                or type_row.get("flightType")
                or type_row.get("flightTypeCode")
                or new_type_id
            )
            if current_type_id == new_type_id:
                return jsonify(
                    ok=True,
                    action="change_type",
                    flight_id=flight_id,
                    flight_type_id=new_type_id,
                    flight_type=type_label,
                    unchanged=True,
                )

            kept, crew_diag = _preserve_change_type_crew_positions(token, flight_id, new_type_id)
            body = {
                "flightId": flight_id,
                "typeId": new_type_id,
                "crewPositions": kept,
            }
            result = envision_change_type(token, flight_id, body)
            return jsonify(
                ok=True,
                action="change_type",
                flight_id=flight_id,
                from_type_id=current_type_id,
                flight_type_id=new_type_id,
                flight_type=type_label,
                result=result,
                crew=crew_diag,
            )

        if action == "update_details":
            note_text = str(data.get("note") or "").strip()
            expected_passengers_raw = data.get("expected_passengers")
            expected_cargo_kg_raw = data.get("expected_cargo_kg")
            try:
                expected_passengers = int(expected_passengers_raw) if expected_passengers_raw not in (None, "") else None
            except (TypeError, ValueError):
                return jsonify(ok=False, error="Expected passenger count must be a whole number."), 400
            try:
                expected_cargo_kg = float(expected_cargo_kg_raw) if expected_cargo_kg_raw not in (None, "") else None
            except (TypeError, ValueError):
                return jsonify(ok=False, error="Expected cargo must be a number."), 400

            composed_note = _compose_kmh_note(note_text, expected_passengers, expected_cargo_kg)
            existing_note = _get_kmh_editable_note(token, flight_id)
            if existing_note and existing_note.get("id") not in (None, ""):
                note_id = int(existing_note.get("id"))
                note_type_id = int(existing_note.get("noteTypeId") or _resolve_note_type_id(token))
                result = envision_put_flight_note(token, flight_id, note_id, {
                    "id": note_id,
                    "flightId": flight_id,
                    "noteTypeId": note_type_id,
                    "text": composed_note,
                    "isImportant": bool(existing_note.get("isImportant", False)),
                })
                mode = "put"
            elif composed_note:
                result = envision_post_flight_note(token, flight_id, {
                    "flightId": flight_id,
                    "noteTypeId": _resolve_note_type_id(token),
                    "text": composed_note,
                    "isImportant": False,
                })
                mode = "post"
            else:
                result = None
                mode = "none"
            return jsonify(
                ok=True,
                action="update_details",
                flight_id=flight_id,
                note=result,
                mode=mode,
                note_text=note_text,
                expected_passengers=expected_passengers,
                expected_cargo_kg=expected_cargo_kg,
            )

        if action == "reschedule":
            flight_day = str(data.get("flight_date") or "").strip()
            etd_local = str(data.get("etd") or "").strip()
            eta_local = str(data.get("eta") or "").strip()
            if not (flight_day and etd_local and eta_local):
                return jsonify(ok=False, error="flight_date, etd and eta are required to reschedule"), 400
            etd_dt = _parse_local_datetime(flight_day, etd_local)
            eta_dt = _parse_local_datetime(flight_day, eta_local)
            if eta_dt <= etd_dt:
                eta_dt += timedelta(days=1)
            update_body = {
                "id": int(base.get("id") or flight_id),
                "flightStatusId": base.get("flightStatusId") or 0,
                "departureEstimate": etd_dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
                "arrivalEstimate": eta_dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
                "departureActual": base.get("departureActual"),
                "departureTakeOff": base.get("departureTakeOff"),
                "arrivalLanded": base.get("arrivalLanded"),
                "arrivalActual": base.get("arrivalActual"),
                "plannedFlightTime": base.get("plannedFlightTime") or 0,
                "calculatedTakeOffTime": base.get("calculatedTakeOffTime"),
            }
            envision_update_flight_times(token, flight_id, update_body)
            return jsonify(
                ok=True,
                action="reschedule",
                flight_id=flight_id,
                flight_date=flight_day,
                etd=etd_dt.strftime("%H:%M"),
                eta=eta_dt.astimezone(KMH_NZ_TZ).strftime("%H:%M"),
            )

        cancel_code_id = int(data.get("cancel_code_id") or data.get("cancelCodeId") or 0)
        remarks = str(data.get("remarks") or "").strip()
        if cancel_code_id <= 0:
            return jsonify(ok=False, error="Cancellation code is required"), 400
        if not remarks:
            return jsonify(ok=False, error="Cancellation reason is required"), 400
        body = {
            "flightId": flight_id,
            "cancelCodeId": cancel_code_id,
            "remarks": remarks,
        }
        result = envision_cancel_flight(token, flight_id, body)
        return jsonify(ok=True, action="cancel", flight_id=flight_id, result=result)
    except Exception as e:
        return _kmh_handle_error(e, f"api_kmh_flight_action failed for {flight_id}")


@api_bp.get("/kmh/export")
def api_kmh_export():
    date_from = _parse_iso_date(request.args.get("date_from")) or date.today().replace(day=1)
    date_to = _parse_iso_date(request.args.get("date_to")) or (date_from + timedelta(days=41))
    try:
        token, auth_resp = _kmh_require_token()
        if auth_resp:
            return auth_resp
        start_utc, end_utc = _kmh_range_bounds(date_from, date_to)
        flights = envision_get_flights(token, start_utc, end_utc) or []
        rows = [row for row in flights if _is_kmh_flight(row)]
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(["Flight Date", "Flight", "From", "To", "ETD", "ETA", "Pilot", "Expected Passengers", "Expected Cargo Kg", "Note", "Envision Flight ID"])
        for row in rows:
            fid = row.get("id")
            if not fid:
                continue
            try:
                crew = fetch_envision_crew_for_apg(int(fid), include_available_employees=False)
            except Exception:
                crew = []
            note_text = _fetch_kmh_note_text(token, int(fid))
            pilot_name, crew_code = _crew_summary_for_calendar(crew)
            payload = _serialize_kmh_flight(row, note_text, pilot_name)
            payload.update(_parse_kmh_expected_fields(note_text))
            note_display = payload.get("note_body") or note_text
            writer.writerow([
                payload.get("flight_date") or "",
                payload.get("flight_number") or "",
                payload.get("dep") or "",
                payload.get("arr") or "",
                payload.get("etd") or "",
                payload.get("eta") or "",
                payload.get("pilot") or "",
                "" if payload.get("expected_passengers") is None else payload.get("expected_passengers"),
                "" if payload.get("expected_cargo_kg") is None else payload.get("expected_cargo_kg"),
                note_display or "",
                payload.get("envision_flight_id") or "",
            ])
        resp = make_response(output.getvalue().encode("utf-8-sig"))
        resp.headers["Content-Type"] = "text/csv; charset=utf-8"
        resp.headers["Content-Disposition"] = f'attachment; filename="kmh_flights_{date_from.isoformat()}_{date_to.isoformat()}.csv"'
        return resp
    except Exception as e:
        return _kmh_handle_error(e, "api_kmh_export failed")

# ---- Manual run ----
@api_bp.post("/sync/run")
def api_sync_run_once():
    """Start a manual sync in the background and return its run ID."""
    import threading
    from . import _run_lock
    data = request.get_json(silent=True) or {}
    date_from_utc = data.get("date_from_utc") or request.form.get("date_from_utc") or request.args.get("date_from_utc")
    date_to_utc = data.get("date_to_utc") or request.form.get("date_to_utc") or request.args.get("date_to_utc")
    if not _run_lock.acquire(blocking=False):
        return jsonify(ok=False, error="Another sync is already running. Open its run details to see live progress."), 409
    try:
        app = current_app._get_current_object()
        run = SyncRun(started_at=datetime.utcnow(), run_type="manual", initiated_by=request.args.get("by") or "web")
        db.session.add(run)
        db.session.commit()
        run_id = run.id

        def work():
            with app.app_context():
                try:
                    from .sync_reporting import record_flight, record_window, record_progress
                    result = run_sync_once_return_summary(
                        date_from_utc=date_from_utc, date_to_utc=date_to_utc,
                        event_callback=lambda ev: record_flight(run_id, ev),
                        window_callback=lambda *window: record_window(run_id, *window),
                        progress_callback=lambda message: record_progress(run_id, message),
                    ) or {}
                    outcome = _normalise_sync_result(result)
                    run = db.session.get(SyncRun, run_id)
                    if run is None:
                        raise RuntimeError("Sync run record no longer exists")
                    run.finished_at = datetime.utcnow()
                    run.ok = outcome["ok"]
                    run.created = outcome["created"]
                    run.skipped = outcome["skipped"]
                    run.warnings = outcome["warnings"]
                    run.error = outcome["error"]
                    run.log_tail = outcome["log_tail"] or run.log_tail
                    run.window_from_local = result.get("window_from_local")
                    run.window_to_local = result.get("window_to_local")
                    run.window_from_utc = result.get("window_from_utc")
                    run.window_to_utc = result.get("window_to_utc")
                    db.session.commit()
                except Exception as exc:
                    app.logger.exception("Manual sync run crashed")
                    try:
                        db.session.rollback()
                        run = db.session.get(SyncRun, run_id)
                        if run:
                            run.finished_at = datetime.utcnow()
                            run.ok = False
                            run.error = f"Sync crashed: {exc}"
                            run.log_tail = ((run.log_tail or "") + "\n" + run.error)[-12000:]
                            db.session.commit()
                    except Exception:
                        app.logger.exception("Could not record manual sync failure")
                finally:
                    _run_lock.release()

        threading.Thread(target=work, name=f"manual-sync-{run_id}", daemon=True).start()
        return jsonify(id=run_id, ok=True, running=True, detail_url=url_for("ui.sync_run_detail", rid=run_id)), 202
    except Exception:
        _run_lock.release()
        raise

# ---- List runs ----
@api_bp.get("/sync/runs")
def api_sync_runs():
    rows = SyncRun.query.order_by(SyncRun.id.desc()).limit(200).all()
    def fmt(dt): return dt.strftime("%d-%m-%y %H:%M") if dt else None
    return [{
        "id": r.id,
        "started_at": fmt(r.started_at),
        "finished_at": fmt(r.finished_at),
        "ok": r.ok,
        "created": r.created,
        "skipped": r.skipped,
        "warnings": r.warnings,
        "run_type": r.run_type,
        "initiated_by": r.initiated_by,
        "window_from_local": fmt(r.window_from_local),
        "window_to_local": fmt(r.window_to_local),
    } for r in rows]

@api_bp.get("/sync/runs/<int:rid>")
def api_sync_run_detail(rid):
    r = SyncRun.query.get_or_404(rid)
    def fmt(dt): return dt.strftime("%d-%m-%y %H:%M") if dt else None
    return {
        "id": r.id,
        "ok": r.ok,
        "created": r.created,
        "skipped": r.skipped,
        "warnings": r.warnings,
        "started_at": fmt(r.started_at),
        "finished_at": fmt(r.finished_at),
        "run_type": r.run_type,
        "initiated_by": r.initiated_by,
        "error": r.error,
        "log_tail": r.log_tail,
        "window_from_local": fmt(r.window_from_local),
        "window_to_local": fmt(r.window_to_local),
        "window_from_utc": fmt(r.window_from_utc),
        "window_to_utc": fmt(r.window_to_utc),
    }

@api_bp.get("/sync/runs/<int:rid>/flights")
def api_sync_run_flights(rid):
    rows = SyncFlightLog.query.filter_by(sync_run_id=rid).order_by(SyncFlightLog.id.asc()).all()
    def fmt(dt): return dt.strftime("%d-%m-%y %H:%M") if dt else None
    return [{
        "id": x.id,
        "envision_flight_id": x.envision_flight_id,
        "flight_no": x.flight_no,
        "adep": x.adep, "ades": x.ades,
        "eobt": fmt(x.eobt),
        "reg": x.reg, "aircraft_id": x.aircraft_id,
        "pic_name": x.pic_name, "pic_empno": x.pic_empno, "apg_pic_id": x.apg_pic_id,
        "fo_name": x.fo_name, "fo_empno": x.fo_empno, "apg_fo_id": x.apg_fo_id,
        "cc_names": x.cc_names, "cc_empnos": x.cc_empnos, "apg_cc_ids": x.apg_cc_ids,
        "result": x.result, "reason": x.reason,
        "warnings": x.warnings,
    } for x in rows]

# ---- Scheduler settings ----
@api_bp.get("/schedule")
def api_get_schedule():
    cfg = AppConfig.query.get(1)
    if not cfg:
        cfg = AppConfig(id=1, auto_enabled=False, interval_sec=300)
        db.session.add(cfg); db.session.commit()
    return {
        "auto_enabled": cfg.auto_enabled,
        "interval_sec": cfg.interval_sec,
        "last_auto_started": cfg.last_auto_started.isoformat() if cfg.last_auto_started else None,
        "last_auto_finished": cfg.last_auto_finished.isoformat() if cfg.last_auto_finished else None,
    }

@api_bp.post("/schedule")
def api_set_schedule():
    from . import _scheduler  # created in app.__init__
    data = request.get_json(silent=True) or {}
    auto_enabled = bool(data.get("auto_enabled", False))
    interval_sec = int(data.get("interval_sec", 300))
    if interval_sec < 60:
        interval_sec = 60  # minimum 1 minute to be safe

    cfg = AppConfig.query.get(1) or AppConfig(id=1)
    cfg.auto_enabled = auto_enabled
    cfg.interval_sec = interval_sec
    db.session.add(cfg); db.session.commit()

    # Reschedule job
    try:
        if _scheduler.get_job("sync_auto_job"):
            _scheduler.reschedule_job("sync_auto_job", trigger="interval", seconds=interval_sec)
        else:
            _scheduler.add_job(_run_sync_job_auto, "interval", seconds=interval_sec, id="sync_auto_job", replace_existing=True)
    except Exception:
        logging.exception("Failed to (re)schedule auto job")

    return {"ok": True, "auto_enabled": cfg.auto_enabled, "interval_sec": cfg.interval_sec}


def _list_from_envision_payload(payload):
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for k in ("flights", "items", "data"):
            v = payload.get(k)
            if isinstance(v, list):
                return v
            if isinstance(v, dict):
                for kk in ("flights", "items"):
                    vv = v.get(kk)
                    if isinstance(vv, list):
                        return vv
    return []


def _parse_envision_dt_utc(value):
    if not value:
        return None
    try:
        s = str(value).strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _split_flight_designator_and_number(fnum: str) -> tuple[str, str]:
    txt = str(fnum or "").strip().upper().replace(" ", "")
    # Supports designators like "3C" (digit+letter), not only letters.
    m = re.match(r"^(.+?)(\d+)$", txt)
    if m:
        return m.group(1), m.group(2)
    return "", txt


def _is_dcs_passenger_flown(p: dict) -> bool:
    raw = (
        p.get("DCSStatus")
        or p.get("DcsStatus")
        or p.get("Status")
        or p.get("status")
        or p.get("IataStatus")
        or p.get("StatusCode")
        or ""
    )
    s = str(raw).strip().upper()
    if not s:
        return False
    if "FLOWN" in s:
        return True
    return s in {"F", "FLW", "FLWN"}


def _is_dcs_passenger_operational(p: dict) -> bool:
    raw = (
        p.get("DCSStatus")
        or p.get("DcsStatus")
        or p.get("Status")
        or p.get("status")
        or p.get("IataStatus")
        or p.get("StatusCode")
        or ""
    )
    s = str(raw).strip().upper()
    if not s:
        return False
    if "FLOWN" in s or "BOARD" in s or "CHECK" in s:
        return True
    return s in {"F", "FLW", "FLWN", "BD", "BRD", "BOARDED", "CI", "CKI", "CKIN", "CHECKED"}


def _count_passengers_for_envision(passengers: list[dict], flown_only: bool = False) -> dict:
    return _count_passengers_for_envision_by_mode(passengers, mode="flown" if flown_only else "all")


def _count_passengers_for_envision_by_mode(passengers: list[dict], mode: str = "all") -> dict:
    adult = child = infant = male = female = 0
    for p in passengers if isinstance(passengers, list) else []:
        if mode == "flown" and not _is_dcs_passenger_flown(p):
            continue
        if mode == "operational" and not _is_dcs_passenger_operational(p):
            continue
        ptype = normalise_pax_type(p.get("PassengerType"))
        if ptype == "INF":
            infant += 1
        elif ptype in {"CH", "CHD", "UMNR"}:
            child += 1
        else:
            adult += 1

        g = str(p.get("Gender") or "").strip().upper()
        if g.startswith("M"):
            male += 1
        elif g.startswith("F"):
            female += 1

    total = adult + child + infant
    return {
        "total": total,
        "adult": adult,
        "male": male,
        "female": female,
        "child": child,
        "infant": infant,
    }


def _choose_best_dcs_flight_for_passenger_sync(dcs_payload: dict) -> dict | None:
    flights = dcs_payload.get("Flights") if isinstance(dcs_payload, dict) else []
    if not isinstance(flights, list) or not flights:
        return None
    scored = []
    for fl in flights:
      pax = (fl or {}).get("Passengers") or []
      expected = _count_passengers_for_envision_by_mode(pax, mode="all")
      operational = _count_passengers_for_envision_by_mode(pax, mode="operational")
      scored.append((expected.get("total", 0), operational.get("total", 0), fl))
    scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return scored[0][2] if scored else None


def _build_envision_pax_payload(flight_id: int, expected_counts: dict, existing_actuals: dict) -> dict:
    payload = {
        "flightId": int(flight_id),
        "expected": int(expected_counts.get("total", 0)),
        "adult": int(existing_actuals.get("adult", 0)),
        "male": int(existing_actuals.get("male", 0)),
        "female": int(existing_actuals.get("female", 0)),
        "child": int(existing_actuals.get("child", 0)),
        "infant": int(existing_actuals.get("infant", 0)),
        "expectedAdult": int(expected_counts.get("adult", 0)),
        "expectedMale": int(expected_counts.get("male", 0)),
        "expectedFemale": int(expected_counts.get("female", 0)),
        "expectedChild": int(expected_counts.get("child", 0)),
        "expectedInfant": int(expected_counts.get("infant", 0)),
    }
    return payload


def _enable_passenger_sync_log_focus():
    """
    Silence noisy non-passenger loggers so debug output is focused on pax sync.
    """
    quiet = [
        "werkzeug",
        "apscheduler",
        "zenith_client",
        "dcs_api_client",
        "dcs_sync",
        "urllib3",
        "requests",
    ]
    old_levels = {}
    for name in quiet:
        lg = logging.getLogger(name)
        old_levels[name] = lg.level
        lg.setLevel(logging.CRITICAL)

    root_logger = logging.getLogger()
    old_root = root_logger.level
    root_logger.setLevel(logging.CRITICAL)

    app_logger = current_app.logger
    old_app = app_logger.level
    app_logger.setLevel(logging.CRITICAL)

    def _restore():
        for name, lvl in old_levels.items():
            logging.getLogger(name).setLevel(lvl)
        root_logger.setLevel(old_root)
        app_logger.setLevel(old_app)

    return _restore


def _manifest_upload_doc_id(resp: dict | None) -> str | None:
    if not isinstance(resp, dict):
        return None
    data = resp.get("data")
    if isinstance(data, dict):
        if data.get("doc_id") not in (None, ""):
            return str(data.get("doc_id"))
        docs = data.get("docs")
        if isinstance(docs, list) and docs:
            first = docs[0] or {}
            if isinstance(first, dict) and first.get("doc_id") not in (None, ""):
                return str(first.get("doc_id"))
    return None


def _peek_manifest_upload_version(plan_id: int) -> int:
    state = ManifestUploadState.query.filter_by(apg_plan_id=int(plan_id)).first()
    current = int(state.upload_count or 0) if state else 0
    return current + 1


def _record_manifest_upload_success(plan_id: int, doc_id: str | None = None) -> int:
    state = ManifestUploadState.query.filter_by(apg_plan_id=int(plan_id)).first()
    now = datetime.utcnow()
    if state is None:
        state = ManifestUploadState(
            apg_plan_id=int(plan_id),
            upload_count=1,
            last_doc_id=doc_id,
            created_at=now,
            updated_at=now,
        )
        db.session.add(state)
    else:
        state.upload_count = int(state.upload_count or 0) + 1
        state.last_doc_id = doc_id
        state.updated_at = now
    db.session.commit()
    return int(state.upload_count or 0)


CHARTER_MANIFEST_COLUMNS = [
    "Seat",
    "Title",
    "GivenName",
    "Surname",
    "Email",
    "PhoneNumber",
    "PassengerType",
    "Gender",
]


def _require_openpyxl():
    try:
        from openpyxl import Workbook, load_workbook
    except ImportError as exc:
        raise RuntimeError("openpyxl is required for Excel manifest import/export. Run: pip install openpyxl") from exc
    return Workbook, load_workbook


def _normalise_charter_status(value: str | None) -> str:
    s = str(value or "").strip().upper()
    if not s:
        return "Booked"
    if "FLOWN" in s:
        return "Flown"
    if "BOARD" in s or s in {"BD", "BRD"}:
        return "Boarded"
    if "CHECK" in s or s in {"CKIN", "CKI", "CI"}:
        return "Checked In"
    if s in {"NO SHOW", "NOSHOW", "NS"} or "NO SHOW" in s:
        return "No Show"
    if "BOOK" in s or s in {"BK", "BKG"}:
        return "Booked"
    return "Booked"


def _charter_ssrs_from_row(row: dict) -> list[dict]:
    raw_ssrs = row.get("Ssrs")
    ssr_text = str(row.get("SSR") or "").strip()
    if not ssr_text and isinstance(raw_ssrs, list):
        return [
            {
                "Code": str(item.get("Code") or "OTHS").strip().upper() or "OTHS",
                "FreeText": str(item.get("FreeText") or "").strip(),
            }
            for item in raw_ssrs
            if isinstance(item, dict)
        ]

    if not ssr_text:
        ssr_text = str(raw_ssrs or "").strip()
    ssrs = []
    if ssr_text:
        for part in [p.strip() for p in ssr_text.split(",") if p.strip()]:
            m = re.match(r"^([A-Z0-9]{2,5})(?:\s*\((.*)\))?$", part, re.IGNORECASE)
            if m:
                ssrs.append({"Code": m.group(1).upper(), "FreeText": (m.group(2) or "").strip()})
            else:
                ssrs.append({"Code": "OTHS", "FreeText": part})
    return ssrs


def _charter_number(value, default: float = 0.0) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return default


CHARTER_DEFAULT_PASSENGER_WEIGHTS = {"AD": 86.0, "T": 96.0, "CHD": 46.0, "INF": 15.0, "UMNR": 46.0}


def _charter_passenger_weights() -> dict[str, float]:
    """Return validated configured passenger weights, with safe operational defaults."""
    weights = dict(CHARTER_DEFAULT_PASSENGER_WEIGHTS)
    try:
        cfg = db.session.get(AppConfig, 1)
        stored = json.loads(str(cfg.charter_passenger_weights_json or "{}")) if cfg else {}
        if isinstance(stored, dict):
            for passenger_type in weights:
                value = _charter_number(stored.get(passenger_type), weights[passenger_type])
                if 1 <= value <= 300:
                    weights[passenger_type] = value
    except Exception:
        current_app.logger.warning("Unable to read configured charter passenger weights", exc_info=True)
    return weights


def _charter_weights_admin() -> bool:
    user_id = session.get("apg_user_id")
    user = db.session.get(AppUser, user_id) if user_id else None
    return bool(user and user.is_active and user.is_admin)


@api_bp.route("/dcs/charter-passenger-weights", methods=["GET", "PUT"])
def api_charter_passenger_weights():
    if request.method == "GET":
        return jsonify(ok=True, weights=_charter_passenger_weights())
    if not _charter_weights_admin():
        return jsonify(ok=False, error="Administrator access is required"), 403
    data = request.get_json(silent=True) or {}
    submitted = data.get("weights") if isinstance(data.get("weights"), dict) else data
    weights = {}
    for passenger_type, default in CHARTER_DEFAULT_PASSENGER_WEIGHTS.items():
        try:
            value = float(submitted.get(passenger_type, default))
        except (TypeError, ValueError):
            return jsonify(ok=False, error=f"{passenger_type} weight must be a number"), 400
        if not 1 <= value <= 300:
            return jsonify(ok=False, error=f"{passenger_type} weight must be between 1 and 300 kg"), 400
        weights[passenger_type] = value
    cfg = db.session.get(AppConfig, 1) or AppConfig(id=1)
    cfg.charter_passenger_weights_json = json.dumps(weights, separators=(",", ":"))
    db.session.add(cfg)
    db.session.commit()
    return jsonify(ok=True, weights=weights)


@api_bp.post("/dcs/charter-self-checkin/send-due-invites")
def api_charter_send_due_self_checkin_invites():
    if not _charter_weights_admin():
        return jsonify(ok=False, error="Administrator access is required"), 403
    try:
        sent = send_due_charter_self_checkin_invites()
    except Exception:
        current_app.logger.exception("Unable to run the charter self-check-in invitation check")
        return jsonify(ok=False, error="Unable to run the pre-check-in email check"), 500
    return jsonify(ok=True, sent=sent, message=f"Sent {sent} due pre-check-in email{'s' if sent != 1 else ''}.")


def _charter_pax_from_row(row: dict, default_dep: str = "", default_ades: str = "") -> dict | None:
    given = str(row.get("GivenName") or row.get("FirstName") or "").strip()
    surname = str(row.get("Surname") or row.get("LastName") or "").strip()
    title = str(row.get("Title") or row.get("NamePrefix") or "").strip()
    if not (given or surname):
        return None

    ssrs = _charter_ssrs_from_row(row)
    status = _normalise_charter_status(row.get("Status"))

    passenger_type = str(row.get("PassengerType") or "AD").strip().upper() or "AD"
    passenger_weight = _charter_passenger_weights().get(passenger_type, CHARTER_DEFAULT_PASSENGER_WEIGHTS["AD"])
    return {
        "Seat": str(row.get("Seat") or "").strip().upper(),
        "NamePrefix": title,
        "GivenName": given,
        "Surname": surname,
        "__manifest_origin": str(row.get("Origin") or default_dep or "").strip().upper(),
        "__manifest_dest": str(row.get("Destination") or default_ades or "").strip().upper(),
        "PassengerType": passenger_type,
        "PassengerWeight": passenger_weight,
        "Gender": str(row.get("Gender") or "").strip().upper(),
        "BaggageWeight": _charter_number(row.get("BaggageWeight")),
        "BaggagePieces": max(0, int(_charter_number(row.get("BaggagePieces"), 0))),
        "BookingReferenceID": str(row.get("BookingReferenceID") or "").strip(),
        "Email": str(row.get("Email") or "").strip().lower(),
        "PhoneNumber": str(row.get("PhoneNumber") or row.get("MobilePhoneNumber") or "").strip(),
        "FlightDeparture": str(row.get("FlightDeparture") or "").strip(),
        "AircraftRegistration": str(row.get("AircraftRegistration") or "").strip().upper(),
        "AircraftType": str(row.get("AircraftType") or "").strip(),
        "BagToWeigh": bool(row.get("BagToWeigh")),
        "DangerousGoodsDeclared": None if row.get("DangerousGoodsDeclared") is None else bool(row.get("DangerousGoodsDeclared")),
        "DangerousGoodsConfirmedAt": str(row.get("DangerousGoodsConfirmedAt") or "").strip() or None,
        "SelfCheckinInviteSentAt": str(row.get("SelfCheckinInviteSentAt") or "").strip() or None,
        "SelfCheckinCompletedAt": str(row.get("SelfCheckinCompletedAt") or "").strip() or None,
        "PassengerId": str(row.get("PassengerId") or row.get("passenger_id") or uuid.uuid4().hex).strip(),
        "Status": status,
        "Boarded": status.upper() in {"BOARDED", "FLOWN"},
        "Flown": status.upper() == "FLOWN",
        "CheckedInAt": str(row.get("CheckedInAt") or "").strip() or None,
        "BoardedAt": str(row.get("BoardedAt") or "").strip() or None,
        "Comments": str(row.get("Comments") or row.get("AgentComments") or "").strip(),
        "Ssrs": ssrs,
        "__manual_manifest": True,
    }


def _serialize_charter_manifest(manifest: CharterManifest | None) -> list[dict]:
    if not manifest:
        return []
    try:
        data = json.loads(manifest.pax_json or "[]")
    except Exception:
        data = []
    if not isinstance(data, list):
        return []
    # Older saved manifests pre-date per-passenger updates. Give each row a
    # persistent identifier so check-in actions do not overwrite other agents'
    # work on the same flight.
    changed = False
    for passenger in data:
        if isinstance(passenger, dict) and not passenger.get("PassengerId"):
            passenger["PassengerId"] = uuid.uuid4().hex
            changed = True
    if changed:
        manifest.pax_json = json.dumps(data)
        manifest.updated_at = datetime.utcnow()
        db.session.add(manifest)
        db.session.commit()
    return data


def _upsert_charter_manifest(
    flight_id: str,
    passengers: list[dict],
    *,
    flight_no: str = "",
    dep: str = "",
    ades: str = "",
    gate: str = "",
    filename: str | None = None,
) -> CharterManifest:
    manifest = CharterManifest.query.filter_by(envision_flight_id=str(flight_id)).first()
    now = datetime.utcnow()
    if not manifest:
        manifest = CharterManifest(
            envision_flight_id=str(flight_id),
            created_at=now,
            updated_at=now,
        )
    manifest.flight_no = flight_no or manifest.flight_no
    manifest.dep = dep or manifest.dep
    manifest.ades = ades or manifest.ades
    if gate:
        manifest.gate = gate.strip().upper()
    manifest.pax_json = json.dumps(passengers)
    manifest.uploaded_filename = filename or manifest.uploaded_filename
    manifest.updated_at = now
    db.session.add(manifest)
    db.session.commit()
    return manifest


def _charter_closure_recipients() -> list[str]:
    try:
        settings = db.session.get(EmailSettings, 1)
        if settings:
            if not settings.charter_closure_emails_enabled:
                return []
            configured = str(settings.flight_operations_email or "").strip()
            if configured:
                return [address.strip() for address in configured.split(",") if address.strip()]
    except Exception:
        # The settings table may not be available until the migration has been applied.
        db.session.rollback()
    return [address.strip() for address in os.getenv("FLIGHT_OPERATIONS_EMAIL", "").split(",") if address.strip()]


def _email_env(*names: str, default: str = "") -> str:
    """Read either APG's SMTP variables or the shared LMS mail variables."""
    for name in names:
        value = os.getenv(name, "").strip()
        if value:
            return value
    return default


def _charter_email_sender() -> str:
    try:
        settings = db.session.get(EmailSettings, 1)
        if settings and settings.from_email:
            return str(settings.from_email).strip()
    except Exception:
        db.session.rollback()
    return _email_env("SMTP_FROM", "MAIL_FROM", "MAIL_DEFAULT_SENDER", default="info@accharters.co.nz")


def _send_email_via_graph(sender: str, recipients: list[str], subject: str, body: str, *, html_body: str | None = None, cc_recipients: list[str] | None = None) -> bool:
    """Use the LMS Microsoft Graph setup when it is present; return False when unavailable."""
    tenant_id = _email_env("GRAPH_TENANT_ID", "MS_TENANT_ID")
    client_id = _email_env("GRAPH_CLIENT_ID", "MS_CLIENT_ID")
    client_secret = _email_env("GRAPH_CLIENT_SECRET", "MS_CLIENT_SECRET")
    # Graph's /users/{id}/sendMail endpoint must address an actual Exchange
    # mailbox in the tenant.  The user-selected From address may be an external
    # branded SMTP identity (for example info@accharters.co.nz), which produces
    # a misleading 404 if used as the Graph mailbox path.  Prefer the configured
    # Graph mailbox; it is the identity Graph is authorised to send as.
    mailbox = _email_env("GRAPH_MAILBOX_UPN", "TEAMS_ORGANIZER_UPN") or sender
    if not all((tenant_id, client_id, client_secret, mailbox)):
        return False

    try:
        token_response = requests.post(
            f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
            data={
                "client_id": client_id,
                "client_secret": client_secret,
                "scope": "https://graph.microsoft.com/.default",
                "grant_type": "client_credentials",
            },
            timeout=30,
        )
        token_response.raise_for_status()
        access_token = token_response.json()["access_token"]
        message = {
            "subject": subject,
            "body": {"contentType": "HTML" if html_body else "Text", "content": html_body or body},
            "toRecipients": [{"emailAddress": {"address": address}} for address in recipients],
        }
        if cc_recipients:
            message["ccRecipients"] = [{"emailAddress": {"address": address}} for address in cc_recipients]
        # Keep normal operational delivery on the authorised Graph mailbox.
        # A custom From is only attempted after Exchange has been configured to
        # permit this app to Send As that branded identity.
        if _email_env("GRAPH_ALLOW_CUSTOM_FROM", default="false").lower() in {"1", "true", "yes"} and sender and sender.strip().lower() != mailbox.strip().lower():
            message["from"] = {"emailAddress": {"address": sender.strip()}}
        response = requests.post(
            f"https://graph.microsoft.com/v1.0/users/{mailbox}/sendMail",
            headers={"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"},
            json={"message": message, "saveToSentItems": True},
            timeout=60,
        )
        response.raise_for_status()
        return True
    except requests.HTTPError as exc:
        status_code = getattr(exc.response, "status_code", None)
        if status_code in {401, 403, 404}:
            current_app.logger.warning("Microsoft Graph mail delivery failed with status %s; falling back to SMTP.", status_code)
            return False
        raise RuntimeError(f"Unable to send Flight Operations email through Microsoft Graph: {exc}") from exc
    except (KeyError, requests.RequestException) as exc:
        current_app.logger.warning("Microsoft Graph mail delivery unavailable; falling back to SMTP: %s", exc)
        return False


def _send_charter_flight_closure_email(manifest: CharterManifest, closed_at: datetime) -> None:
    """Send the close-out manifest before the flight is marked closed."""
    recipients = _charter_closure_recipients()
    smtp_host = _email_env("SMTP_HOST", "MAIL_SERVER", default="send.xtra.co.nz")
    sender = _charter_email_sender()
    graph_available = bool(
        _email_env("GRAPH_TENANT_ID", "MS_TENANT_ID")
        and _email_env("GRAPH_CLIENT_ID", "MS_CLIENT_ID")
        and _email_env("GRAPH_CLIENT_SECRET", "MS_CLIENT_SECRET")
    )
    missing = []
    if not recipients:
        missing.append("FLIGHT_OPERATIONS_EMAIL")
    if not sender:
        missing.append("SMTP_FROM (or MAIL_FROM)")
    if not graph_available and not smtp_host:
        missing.append("SMTP_HOST")
    if missing:
        raise RuntimeError("Flight closure email is not configured. Set " + ", ".join(missing) + ".")

    closed_local = closed_at.replace(tzinfo=timezone.utc).astimezone(NZ_TZ)
    passengers = _serialize_charter_manifest(manifest)
    lines = [
        "Air Chathams Charter Flight Closure",
        "",
        f"Flight: {manifest.flight_no or 'Charter flight'}",
        f"Route: {(manifest.dep or '---').upper()} - {(manifest.ades or '---').upper()}",
        f"Closed: {closed_local.strftime('%d %b %Y %H:%M %Z')}",
        f"Passenger records: {len(passengers)}",
        "",
        "Passenger manifest",
        "------------------",
    ]
    for index, passenger in enumerate(passengers, start=1):
        name = " ".join(str(passenger.get(key) or "").strip() for key in ("GivenName", "Surname")).strip() or "Unnamed passenger"
        ssr_values = []
        for item in passenger.get("Ssrs", []):
            if not isinstance(item, dict):
                continue
            code = str(item.get("Code") or "").strip()
            detail = str(item.get("FreeText") or "").strip()
            ssr_values.append(f"{code} ({detail})" if detail else code)
        ssrs = ", ".join(value for value in ssr_values if value) or str(passenger.get("SSR") or "-")
        lines.extend([
            f"{index}. {name} | {passenger.get('PassengerType') or 'AD'} | Seat {passenger.get('Seat') or '-'} | {passenger.get('Status') or 'Booked'}",
            f"   Bags: {passenger.get('BaggageWeight') or 0} kg / {passenger.get('BaggagePieces') or 0} pieces | SSR: {ssrs}",
        ])
        if passenger.get("Comments"):
            lines.append(f"   Comments: {passenger['Comments']}")

    subject = f"Charter flight closed — {manifest.flight_no or manifest.envision_flight_id} {(manifest.dep or '').upper()}-{(manifest.ades or '').upper()}"
    body = "\n".join(lines)
    if graph_available and _send_email_via_graph(sender, recipients, subject, body):
        return

    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = sender
    message["To"] = ", ".join(recipients)
    message.set_content(body)
    try:
        smtp_port = int(_email_env("SMTP_PORT", "MAIL_PORT", default="587"))
    except ValueError as exc:
        raise RuntimeError("SMTP_PORT or MAIL_PORT must be a number") from exc
    try:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=20) as client:
            client.ehlo()
            if _email_env("SMTP_STARTTLS", "MAIL_USE_TLS", default="true").lower() not in {"0", "false", "no"}:
                client.starttls()
                client.ehlo()
            username = _email_env("SMTP_USERNAME", "MAIL_USERNAME")
            if username:
                client.login(username, _email_env("SMTP_PASSWORD", "MAIL_PASSWORD"))
            client.send_message(message)
    except Exception as exc:
        raise RuntimeError(f"Unable to send the Flight Operations closure email: {exc}") from exc


def _charter_departure_label(value: object) -> str:
    """Return a passenger-friendly local departure label without failing delivery."""
    raw = str(value or "").strip()
    if not raw:
        return "Departure time to be advised"
    try:
        departure = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if departure.tzinfo is None:
            departure = departure.replace(tzinfo=NZ_TZ)
        return departure.astimezone(NZ_TZ).strftime("%a %d %b · %H:%M %Z")
    except ValueError:
        return raw


def _charter_wallet_passenger_data(manifest: CharterManifest, passenger: dict) -> dict:
    """Fill legacy passenger records from Envision before creating a wallet pass."""
    enriched = dict(passenger)
    if enriched.get("FlightDeparture") and enriched.get("AircraftRegistration"):
        return enriched
    try:
        token = envision_authenticate()["token"]
        flight = envision_get_flight_times(token, manifest.envision_flight_id)
        if not enriched.get("FlightDeparture"):
            enriched["FlightDeparture"] = flight.get("departureEstimate") or flight.get("departureScheduled") or ""
        if not enriched.get("AircraftRegistration"):
            enriched["AircraftRegistration"] = flight.get("flightRegistrationDescription") or flight.get("aircraftRegistration") or ""
        if not enriched.get("AircraftType"):
            enriched["AircraftType"] = flight.get("aircraftType") or flight.get("aircraftDescription") or ""
    except Exception:
        current_app.logger.warning("Unable to enrich charter wallet pass from Envision for flight %s", manifest.envision_flight_id, exc_info=True)
    return enriched


def _charter_self_checkin_token(flight_id: str, passenger_id: str) -> str:
    return URLSafeTimedSerializer(current_app.secret_key, salt="accharters-self-checkin").dumps({"f": flight_id, "p": passenger_id})


def _charter_self_checkin_claims(token: str) -> dict:
    return URLSafeTimedSerializer(current_app.secret_key, salt="accharters-self-checkin").loads(token, max_age=60 * 60 * 24 * 7)


def _charter_self_checkin_flight_data(manifest: CharterManifest, passenger: dict) -> dict:
    """Return enough aircraft information to render the passenger seat map."""
    flight = {
        "flight_no": manifest.flight_no,
        "dep": manifest.dep,
        "ades": manifest.ades,
        "gate": manifest.gate,
        "registration": passenger.get("AircraftRegistration") or "",
        "aircraft_type": passenger.get("AircraftType") or "",
    }
    try:
        source = envision_get_flight_times(envision_authenticate()["token"], manifest.envision_flight_id)
        flight["registration"] = source.get("flightRegistrationDescription") or source.get("aircraftRegistration") or flight["registration"]
        flight["aircraft_type"] = source.get("aircraftType") or source.get("aircraftTypeDescription") or source.get("aircraftModel") or flight["aircraft_type"]
    except Exception:
        # A previously completed/cancelled Envision flight can no longer be
        # queried. The map still renders from details held on the manifest.
        current_app.logger.info("Unable to enrich self check-in aircraft for %s", manifest.envision_flight_id)
    return flight


def send_due_charter_self_checkin_invites() -> int:
    """Email a secure pre-check-in link once a passenger is within 48 hours of departure."""
    sent = 0
    for manifest in CharterManifest.query.filter_by(closed_at=None).all():
        try:
            flight = envision_get_flight_times(envision_authenticate()["token"], manifest.envision_flight_id)
            raw_departure = flight.get("departureEstimate") or flight.get("departureScheduled")
            departure = datetime.fromisoformat(str(raw_departure).replace("Z", "+00:00"))
            if departure.tzinfo is None: departure = departure.replace(tzinfo=timezone.utc)
            hours = (departure - datetime.now(timezone.utc)).total_seconds() / 3600
            if not 0 < hours <= 48: continue
            passengers = _serialize_charter_manifest(manifest)
            changed = False
            for passenger in passengers:
                recipient = str(passenger.get("Email") or "").strip().lower()
                if "@" not in recipient or _normalise_charter_status(passenger.get("Status")) != "Booked":
                    continue
                # Handle flights reversed to Booked before this reset behaviour
                # existed, so they can receive a fresh invitation as well.
                if passenger.get("SelfCheckinCompletedAt"):
                    passenger["SelfCheckinInviteSentAt"] = None
                    passenger["SelfCheckinCompletedAt"] = None
                    passenger["BagToWeigh"] = False
                    passenger["DangerousGoodsDeclared"] = None
                    passenger["DangerousGoodsConfirmedAt"] = None
                    changed = True
                if passenger.get("SelfCheckinInviteSentAt"):
                    continue
                token = _charter_self_checkin_token(str(manifest.envision_flight_id), str(passenger.get("PassengerId")))
                link = url_for("ui.charter_self_checkin", token=token, _external=True)
                departure_label = _charter_departure_label(raw_departure)
                subject = f"Complete your ACCharters pre-check-in — {manifest.flight_no or 'Charter'}"
                text = f"Complete your pre-check-in for {manifest.dep} to {manifest.ades}, departing {departure_label}. Choose your seat and tell us if you have a checked bag to weigh. One carry-on bag up to 7 kg is permitted.\n\n{link}"
                logo_url = url_for("ui.charter_brand_asset", asset="main-logo", _external=True)
                dep, ades = html.escape((manifest.dep or "---").upper()), html.escape((manifest.ades or "---").upper())
                body = f'''<!doctype html><html><body style="margin:0;padding:0;background:#f1f2ef;color:#15333d;font-family:Arial,Helvetica,sans-serif"><table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="background:#f1f2ef"><tr><td align="center" style="padding:34px 14px"><table role="presentation" width="620" cellspacing="0" cellpadding="0" border="0" style="width:100%;max-width:620px;background:#ffffff"><tr><td style="height:7px;background:#b89552;font-size:0;line-height:0">&nbsp;</td></tr><tr><td style="padding:30px 38px 25px;background:#073f51"><img src="{html.escape(logo_url, quote=True)}" width="172" alt="ACCharters" style="display:block;width:172px;max-width:100%;height:auto;background:#fff;padding:5px 9px"><p style="margin:32px 0 8px;color:#d8c391;font-size:11px;line-height:14px;letter-spacing:2px;font-weight:bold">YOUR CHARTER JOURNEY</p><h1 style="margin:0;color:#fff;font-size:32px;line-height:38px;font-weight:normal">Pre-check-in is ready</h1></td></tr><tr><td style="padding:32px 38px 12px"><p style="margin:0 0 20px;font-size:17px;line-height:26px">We look forward to welcoming you on board. Select your preferred seat and let us know if you are travelling with checked baggage.</p><table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="border:1px solid #d8e0dc;background:#f7faf8"><tr><td style="padding:18px 20px"><p style="margin:0 0 6px;color:#6a7c7d;font-size:10px;letter-spacing:1.5px;font-weight:bold">YOUR FLIGHT</p><p style="margin:0;color:#073f51;font-size:25px;line-height:31px;font-weight:bold">{dep} <span style="color:#b89552">&#8594;</span> {ades}</p><p style="margin:10px 0 0;color:#425c62;font-size:14px;line-height:20px"><strong>{html.escape(manifest.flight_no or 'CHARTER')}</strong>&nbsp;&nbsp;|&nbsp;&nbsp;{html.escape(departure_label)}</p></td></tr></table><p style="margin:24px 0 0;font-size:14px;line-height:22px"><strong>Carry-on allowance:</strong> one bag up to 7 kg.</p></td></tr><tr><td align="center" style="padding:24px 38px 34px"><table role="presentation" cellspacing="0" cellpadding="0" border="0"><tr><td bgcolor="#b89552" style="border-radius:2px"><a href="{html.escape(link, quote=True)}" style="display:inline-block;padding:15px 28px;color:#fff;font-size:15px;font-weight:bold;text-decoration:none;letter-spacing:.2px">COMPLETE PRE-CHECK-IN</a></td></tr></table><p style="margin:20px 0 0;color:#6a7c7d;font-size:12px;line-height:18px">Your checked baggage will be weighed by our check-in team at the airport.</p></td></tr><tr><td style="padding:19px 38px;background:#edf1ef;color:#617276;font-size:11px;line-height:16px">ACCharters · An Air Chathams Service<br>This link is personal to you and valid for this charter sector.</td></tr></table></td></tr></table></body></html>'''
                if _send_email_via_graph(_charter_email_sender(), [recipient], subject, text, html_body=body):
                    passenger["SelfCheckinInviteSentAt"] = datetime.utcnow().isoformat(timespec="seconds") + "Z"; changed = True; sent += 1
            if changed: _upsert_charter_manifest(str(manifest.envision_flight_id), passengers, flight_no=manifest.flight_no or "", dep=manifest.dep or "", ades=manifest.ades or "", gate=manifest.gate or "", filename=manifest.uploaded_filename)
        except Exception:
            current_app.logger.exception("Unable to send charter pre-check-in invitations for %s", manifest.envision_flight_id)
    return sent


def _send_charter_boarding_pass_email(manifest: CharterManifest, passenger: dict) -> bool:
    """Email a checked-in passenger their branded pass. Delivery errors never undo check-in."""
    passenger = _charter_wallet_passenger_data(manifest, passenger)
    recipient = str(passenger.get("Email") or "").strip().lower()
    if "@" not in recipient:
        return False
    sender = _charter_email_sender()
    if not sender:
        raise RuntimeError("Boarding-pass email sender is not configured")
    flight_id = str(manifest.envision_flight_id)
    flight_no, dep, ades, gate = manifest.flight_no or "Charter", (manifest.dep or "---").upper(), (manifest.ades or "---").upper(), manifest.gate or "AS DIRECTED"
    bag_notice_html = '<div style="margin:0 0 18px;padding:13px 15px;border-left:4px solid #b89552;background:#fbf7ed;color:#4a3a1c;font-size:14px;line-height:20px"><strong>Checked baggage:</strong> Please see a check-in agent to weigh and accept your bag before proceeding to the gate lounge.</div>' if passenger.get("BagToWeigh") else ""
    bag_notice_text = "\n\nChecked baggage: Please see a check-in agent to weigh and accept your bag before proceeding to the gate lounge." if passenger.get("BagToWeigh") else ""
    token = make_wallet_token(flight_id, str(passenger["PassengerId"]))
    logo_url = url_for("ui.charter_brand_asset", asset="main-logo", _external=True)
    qr_url = url_for("api.api_charter_manifest_boarding_qr", flight_id=flight_id, passenger_id=passenger["PassengerId"], _external=True)
    apple_url = url_for("api.api_charter_wallet_apple", token=token, _external=True)
    departure = _charter_departure_label(passenger.get("FlightDeparture"))
    aircraft = " · ".join(part for part in (str(passenger.get("AircraftType") or "").strip(), str(passenger.get("AircraftRegistration") or "").strip().upper()) if part) or "Aircraft to be advised"
    google_url = google_wallet_link(
        issuer_id=os.getenv("GOOGLE_WALLET_ISSUER_ID", ""),
        service_account_file=os.getenv("GOOGLE_WALLET_SERVICE_ACCOUNT_FILE", "/opt/apg-importer/wallet-secrets/google-wallet-service-account.json"),
        origin=request.url_root.rstrip("/"), flight_id=flight_id, passenger=passenger, flight_no=flight_no, dep=dep, ades=ades, gate=gate,
        departure=departure, logo_url=logo_url,
    )
    name = html.escape(f"{passenger.get('GivenName', '')} {passenger.get('Surname', '')}".strip())
    google_button = f'<a href="{html.escape(google_url, quote=True)}" style="display:inline-block;margin:8px;padding:12px 18px;background:#202124;color:#fff;border-radius:6px;text-decoration:none;font-weight:bold">Add to Google Wallet</a>' if google_url else ""
    html_body = f'''<div style="max-width:640px;margin:auto;padding:24px 14px;font-family:Arial,sans-serif;color:#173743;background:#e8f5f3"><div style="overflow:hidden;border-radius:18px;background:#fff;box-shadow:0 10px 28px #073b5c24"><div style="padding:22px 26px 20px;background:linear-gradient(135deg,#075c74,#148596);color:#fff"><img src="{html.escape(logo_url, quote=True)}" alt="ACCharters" style="display:block;max-width:180px;height:auto;background:#fff;border-radius:7px;padding:4px 9px"><p style="margin:20px 0 0;font-size:11px;letter-spacing:1.5px;font-weight:bold">CHARTER BOARDING PASS</p><h1 style="margin:7px 0 0;font-size:30px;line-height:1.12">{dep} &rarr; {ades}</h1></div><div style="padding:24px 26px"><p style="margin:0 0 18px">Hello {name}, you are checked in. Please keep this pass handy for boarding.</p>{bag_notice_html}<table role="presentation" style="width:100%;border-collapse:separate;border-spacing:0 10px;font-size:14px"><tr><td style="width:42%;color:#5c7478;font-weight:bold">Departure</td><td style="font-weight:bold">{html.escape(departure)}</td></tr><tr><td style="color:#5c7478;font-weight:bold">Flight</td><td style="font-weight:bold">{html.escape(flight_no)}</td></tr><tr><td style="color:#5c7478;font-weight:bold">Aircraft</td><td style="font-weight:bold">{html.escape(aircraft)}</td></tr><tr><td style="color:#5c7478;font-weight:bold">Seat · Gate</td><td style="font-weight:bold">{html.escape(str(passenger.get('Seat') or 'GATE'))} · {html.escape(gate)}</td></tr></table><p style="margin:22px 0 16px;text-align:center"><img src="{html.escape(qr_url, quote=True)}" alt="Boarding QR code" width="170" height="170" style="display:block;margin:auto;padding:8px;border:1px solid #c9dfe0;border-radius:10px"></p><div style="text-align:center"><a href="{html.escape(apple_url, quote=True)}" style="display:inline-block;margin:6px;padding:12px 17px;background:#000;color:#fff;border-radius:7px;text-decoration:none;font-weight:bold">Add to Apple Wallet</a>{google_button}</div><p style="margin:18px 0 0;font-size:12px;color:#5c7478">Present the QR code at boarding. This pass is valid only for this charter sector.</p></div></div></div>'''
    text_body = f"ACCharters boarding pass\n\n{dep} - {ades}\nDeparture: {departure}\nPassenger: {name}\nFlight: {flight_no}\nAircraft: {aircraft}\nSeat: {passenger.get('Seat') or 'GATE'}\nGate: {gate}{bag_notice_text}\n\nApple Wallet: {apple_url}\nGoogle Wallet: {google_url or 'Unavailable'}"
    graph_available = bool(_email_env("GRAPH_TENANT_ID", "MS_TENANT_ID") and _email_env("GRAPH_CLIENT_ID", "MS_CLIENT_ID") and _email_env("GRAPH_CLIENT_SECRET", "MS_CLIENT_SECRET"))
    if graph_available and _send_email_via_graph(sender, [recipient], f"Your ACCharters boarding pass — {flight_no}", text_body, html_body=html_body):
        return True
    message = EmailMessage()
    message["Subject"], message["From"], message["To"] = f"Your ACCharters boarding pass — {flight_no}", sender, recipient
    message.set_content(text_body)
    message.add_alternative(html_body, subtype="html")
    with smtplib.SMTP(_email_env("SMTP_HOST", "MAIL_SERVER", default="send.xtra.co.nz"), int(_email_env("SMTP_PORT", "MAIL_PORT", default="587")), timeout=20) as client:
        client.ehlo()
        if _email_env("SMTP_STARTTLS", "MAIL_USE_TLS", default="true").lower() not in {"0", "false", "no"}:
            client.starttls(); client.ehlo()
        if _email_env("SMTP_USERNAME", "MAIL_USERNAME"):
            client.login(_email_env("SMTP_USERNAME", "MAIL_USERNAME"), _email_env("SMTP_PASSWORD", "MAIL_PASSWORD"))
        client.send_message(message)
    return True


def _charter_email_is_configured() -> bool:
    """Whether either the LMS Graph route or compatible SMTP settings are available."""
    graph_available = bool(
        _email_env("GRAPH_TENANT_ID", "MS_TENANT_ID")
        and _email_env("GRAPH_CLIENT_ID", "MS_CLIENT_ID")
        and _email_env("GRAPH_CLIENT_SECRET", "MS_CLIENT_SECRET")
    )
    smtp_available = bool(
        _email_env("SMTP_HOST", "MAIL_SERVER")
        or _email_env("SMTP_USERNAME", "MAIL_USERNAME")
    )
    return bool(_charter_closure_recipients() and _email_env("SMTP_FROM", "MAIL_FROM", "MAIL_DEFAULT_SENDER") and (graph_available or smtp_available))


@api_bp.get("/dcs/charter_manifest/template")
def api_charter_manifest_template():
    Workbook, _load_workbook = _require_openpyxl()
    wb = Workbook()
    ws = wb.active
    ws.title = "Passengers"
    ws.append(CHARTER_MANIFEST_COLUMNS)
    ws.append(["1A", "Mr", "Example", "Passenger", "example.passenger@email.com", "+64 21 123 4567", "AD", "M"])
    ws.append(["", "Infant", "Example", "Infant", "parent@email.com", "+64 21 123 4567", "INF", ""])
    for idx, width in enumerate([10, 12, 18, 20, 30, 20, 16, 10], start=1):
        ws.column_dimensions[ws.cell(row=1, column=idx).column_letter].width = width
    bio = io.BytesIO()
    wb.save(bio)
    bio.seek(0)
    return send_file(
        bio,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        as_attachment=True,
        download_name="charter-passenger-manifest-template.xlsx",
    )


@api_bp.get("/dcs/charter_manifest")
def api_charter_manifest_get():
    flight_id = request.args.get("flight_id") or request.args.get("envision_flight_id")
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400
    manifest = CharterManifest.query.filter_by(envision_flight_id=str(flight_id)).first()
    return jsonify(
        ok=True,
        manifest_exists=bool(manifest),
        passengers=_serialize_charter_manifest(manifest),
        uploaded_filename=manifest.uploaded_filename if manifest else "",
        updated_at=manifest.updated_at.isoformat() if manifest and manifest.updated_at else None,
        closed_at=manifest.closed_at.isoformat() if manifest and manifest.closed_at else None,
        gate=manifest.gate if manifest else "",
    )


@api_bp.route("/dcs/charter-self-checkin/<token>", methods=["GET", "POST"])
def api_charter_self_checkin(token: str):
    try:
        claims = _charter_self_checkin_claims(token)
    except Exception:
        return jsonify(ok=False, error="This pre-check-in link is invalid or has expired."), 404
    manifest = CharterManifest.query.filter_by(envision_flight_id=str(claims.get("f") or "")).first()
    passengers = _serialize_charter_manifest(manifest)
    index = next((i for i, passenger in enumerate(passengers) if str(passenger.get("PassengerId") or "") == str(claims.get("p") or "")), None)
    if manifest is None or index is None or manifest.closed_at:
        return jsonify(ok=False, error="Pre-check-in is not available for this flight."), 409
    passenger = passengers[index]
    if request.method == "GET":
        dangerous_goods_answer = passenger.get("DangerousGoodsDeclared")
        if _normalise_charter_status(passenger.get("Status")) == "Booked" and not passenger.get("SelfCheckinCompletedAt"):
            dangerous_goods_answer = None
        return jsonify(
            ok=True,
            passenger={**{key: passenger.get(key) for key in ("GivenName", "Surname", "Seat", "BagToWeigh", "SelfCheckinCompletedAt", "PassengerType", "Status")}, "DangerousGoodsDeclared": dangerous_goods_answer},
            flight=_charter_self_checkin_flight_data(manifest, passenger),
            occupied_seats=[str(other.get("Seat") or "").strip().upper() for i, other in enumerate(passengers) if i != index and str(other.get("Seat") or "").strip()],
        )
    was_booked = _normalise_charter_status(passenger.get("Status")) == "Booked"
    if _normalise_charter_status(passenger.get("Status")) not in {"Booked", "Checked In"}:
        return jsonify(ok=False, error="This passenger can no longer use pre-check-in."), 409
    data = request.get_json(silent=True) or {}
    seat = str(data.get("Seat") or "").strip().upper()
    if str(passenger.get("PassengerType") or "").upper() != "INF" and not seat:
        return jsonify(ok=False, error="Please select a seat."), 400
    if seat and any(i != index and str(other.get("Seat") or "").strip().upper() == seat for i, other in enumerate(passengers)):
        return jsonify(ok=False, error="That seat has just been selected. Please choose another."), 409
    passenger["Seat"] = seat
    passenger["BagToWeigh"] = bool(data.get("BagToWeigh"))
    passenger["DangerousGoodsDeclared"] = bool(data.get("DangerousGoodsDeclared"))
    passenger["Status"] = "Checked In"
    passenger["CheckedInAt"] = passenger.get("CheckedInAt") or datetime.utcnow().isoformat(timespec="seconds") + "Z"
    passenger["SelfCheckinCompletedAt"] = datetime.utcnow().isoformat(timespec="seconds") + "Z"
    passengers[index] = _charter_pax_from_row(passenger, manifest.dep or "", manifest.ades or "")
    saved_manifest = _upsert_charter_manifest(str(manifest.envision_flight_id), passengers, flight_no=manifest.flight_no or "", dep=manifest.dep or "", ades=manifest.ades or "", gate=manifest.gate or "", filename=manifest.uploaded_filename)
    wallet_passenger = _charter_wallet_passenger_data(saved_manifest, passengers[index])
    wallet_token = make_wallet_token(str(saved_manifest.envision_flight_id), str(wallet_passenger["PassengerId"]))
    apple_url = url_for("api.api_charter_wallet_apple", token=wallet_token, _external=True)
    google_url = None
    try:
        google_url = google_wallet_link(
            issuer_id=os.getenv("GOOGLE_WALLET_ISSUER_ID", ""),
            service_account_file=os.getenv("GOOGLE_WALLET_SERVICE_ACCOUNT_FILE", "/opt/apg-importer/wallet-secrets/google-wallet-service-account.json"),
            origin=request.url_root.rstrip("/"),
            flight_id=str(saved_manifest.envision_flight_id), passenger=wallet_passenger,
            flight_no=saved_manifest.flight_no or "Charter", dep=(saved_manifest.dep or "---").upper(), ades=(saved_manifest.ades or "---").upper(),
            gate=saved_manifest.gate or "AS DIRECTED", departure=_charter_departure_label(wallet_passenger.get("FlightDeparture")),
            logo_url=url_for("ui.charter_brand_asset", asset="main-logo", _external=True),
        )
    except Exception:
        current_app.logger.exception("Unable to create Google Wallet link for charter pre-check-in")
    boarding_pass_email_sent = False
    if was_booked and wallet_passenger.get("Email"):
        try:
            boarding_pass_email_sent = _send_charter_boarding_pass_email(saved_manifest, wallet_passenger)
        except Exception:
            current_app.logger.exception("Unable to email charter boarding pass after self check-in for %s", wallet_passenger.get("PassengerId"))
    return jsonify(ok=True, message="Your pre-check-in has been saved.", boarding_pass_email_sent=boarding_pass_email_sent, wallet={"apple_url": apple_url, "google_url": google_url})


@api_bp.post("/dcs/charter_manifest/upload")
def api_charter_manifest_upload():
    flight_id = request.form.get("flight_id") or request.form.get("envision_flight_id")
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400
    existing_manifest = CharterManifest.query.filter_by(envision_flight_id=str(flight_id)).first()
    if existing_manifest and existing_manifest.closed_at:
        return jsonify(ok=False, error="This flight is closed. Reopen it before replacing the passenger list."), 409
    file = request.files.get("file")
    if not file or not file.filename:
        return jsonify(ok=False, error="Missing Excel file"), 400

    try:
        _Workbook, load_workbook = _require_openpyxl()
        wb = load_workbook(file, data_only=True)
        ws = wb.active
        headers = [str(c.value or "").strip() for c in ws[1]]
        rows = []
        for values in ws.iter_rows(min_row=2, values_only=True):
            raw = {headers[i]: values[i] for i in range(min(len(headers), len(values))) if headers[i]}
            pax = _charter_pax_from_row(
                raw,
                default_dep=request.form.get("dep") or "",
                default_ades=request.form.get("ades") or "",
            )
            if pax:
                rows.append(pax)
    except Exception as exc:
        current_app.logger.exception("Charter manifest upload parse failed")
        return jsonify(ok=False, error=f"Unable to import the Excel manifest: {exc}"), 400

    manifest = _upsert_charter_manifest(
        str(flight_id),
        rows,
        flight_no=request.form.get("flight_number") or "",
        dep=request.form.get("dep") or "",
        ades=request.form.get("ades") or "",
        filename=file.filename,
    )
    _clear_live_gantt_cache()
    return jsonify(ok=True, passengers=_serialize_charter_manifest(manifest), count=len(rows))


@api_bp.put("/dcs/charter_manifest")
def api_charter_manifest_save():
    data = request.get_json(force=True) or {}
    flight_id = data.get("flight_id") or data.get("envision_flight_id")
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400
    existing_manifest = CharterManifest.query.filter_by(envision_flight_id=str(flight_id)).first()
    if existing_manifest and existing_manifest.closed_at:
        return jsonify(ok=False, error="This flight is closed. Reopen it before saving the passenger list."), 409
    passengers = []
    for row in data.get("passengers") or []:
        if isinstance(row, dict):
            pax = _charter_pax_from_row(
                row,
                default_dep=data.get("dep") or "",
                default_ades=data.get("ades") or "",
            )
            if pax:
                passengers.append(pax)
    manifest = _upsert_charter_manifest(
        str(flight_id),
        passengers,
        flight_no=data.get("flight_number") or "",
        dep=data.get("dep") or "",
        ades=data.get("ades") or "",
    )
    _clear_live_gantt_cache()
    return jsonify(ok=True, passengers=_serialize_charter_manifest(manifest), count=len(passengers))


@api_bp.patch("/dcs/charter_manifest/passenger")
def api_charter_manifest_update_passenger():
    """Persist one charter passenger check-in action without overwriting other agents' work."""
    data = request.get_json(force=True) or {}
    flight_id = str(data.get("flight_id") or data.get("envision_flight_id") or "").strip()
    passenger_id = str(data.get("passenger_id") or data.get("PassengerId") or "").strip()
    if not flight_id or not passenger_id:
        return jsonify(ok=False, error="Missing flight_id or passenger_id"), 400

    manifest = CharterManifest.query.filter_by(envision_flight_id=flight_id).first()
    if not manifest:
        return jsonify(ok=False, error="No charter manifest has been uploaded for this flight"), 404
    if manifest.closed_at:
        return jsonify(ok=False, error="This flight is closed. Reopen it before changing passenger details."), 409

    passengers = _serialize_charter_manifest(manifest)
    allowed_fields = {"Seat", "NamePrefix", "GivenName", "Surname", "PassengerType", "PassengerWeight", "BaggageWeight", "BaggagePieces", "BagToWeigh", "Status", "CheckedInAt", "BoardedAt", "SSR", "Comments", "Email", "PhoneNumber", "FlightDeparture", "AircraftRegistration", "AircraftType", "DangerousGoodsConfirmed"}
    changes = {key: data[key] for key in allowed_fields if key in data}
    for index, existing in enumerate(passengers):
        if str(existing.get("PassengerId") or "") != passenger_id:
            continue
        merged = dict(existing)
        was_booked = _normalise_charter_status(existing.get("Status")) == "Booked"
        merged.update(changes)
        if changes.pop("DangerousGoodsConfirmed", False):
            merged["DangerousGoodsConfirmedAt"] = datetime.utcnow().isoformat(timespec="seconds") + "Z"
        requested_seat = str(merged.get("Seat") or "").strip().upper()
        if requested_seat:
            for other_index, other in enumerate(passengers):
                if other_index == index or not isinstance(other, dict):
                    continue
                other_seat = str(other.get("Seat") or other.get("SeatNumber") or "").strip().upper()
                if other_seat == requested_seat:
                    return jsonify(ok=False, error=f"Seat {requested_seat} is already assigned to another passenger"), 409
        if "Status" in changes:
            status = _normalise_charter_status(changes["Status"])
            if status in {"Boarded", "Flown"} and merged.get("DangerousGoodsDeclared") and not merged.get("DangerousGoodsConfirmedAt"):
                return jsonify(ok=False, error="Dangerous goods have been declared. Confirm the passenger has been spoken to before boarding."), 409
            if status == "Checked In" and not merged.get("CheckedInAt"):
                merged["CheckedInAt"] = datetime.utcnow().isoformat(timespec="seconds") + "Z"
            if status in {"Boarded", "Flown"} and not merged.get("BoardedAt"):
                merged["BoardedAt"] = datetime.utcnow().isoformat(timespec="seconds") + "Z"
            elif status not in {"Boarded", "Flown"}:
                merged["BoardedAt"] = None
            if status == "No Show":
                merged["Seat"] = ""
                merged["CheckedInAt"] = None
                # A no-show cannot have checked baggage on this sector. Clear this
                # server-side so every path (including API clients) stays correct.
                merged["BaggageWeight"] = 0
                merged["BaggagePieces"] = 0
                merged["BagToWeigh"] = False
            elif status == "Booked" and _normalise_charter_status(existing.get("Status")) != "Booked":
                # Reversing a self check-in must return the passenger to a
                # genuinely fresh booking state, including a new invitation.
                merged["CheckedInAt"] = None
                merged["SelfCheckinInviteSentAt"] = None
                merged["SelfCheckinCompletedAt"] = None
                merged["BagToWeigh"] = False
                merged["DangerousGoodsDeclared"] = None
                merged["DangerousGoodsConfirmedAt"] = None
        passenger = _charter_pax_from_row(merged, manifest.dep or "", manifest.ades or "")
        if not passenger:
            return jsonify(ok=False, error="Passenger details are invalid"), 400
        passengers[index] = passenger
        saved = _upsert_charter_manifest(
            flight_id,
            passengers,
            flight_no=manifest.flight_no or "",
            dep=manifest.dep or "",
            ades=manifest.ades or "",
            filename=manifest.uploaded_filename,
        )
        boarding_pass_email_sent = False
        if was_booked and _normalise_charter_status(passenger.get("Status")) == "Checked In" and passenger.get("Email"):
            try:
                boarding_pass_email_sent = _send_charter_boarding_pass_email(saved, passenger)
            except Exception:
                current_app.logger.exception("Unable to email charter boarding pass for %s", passenger.get("PassengerId"))
        _clear_live_gantt_cache()
        return jsonify(ok=True, passenger=passenger, boarding_pass_email_sent=boarding_pass_email_sent, updated_at=saved.updated_at.isoformat())

    return jsonify(ok=False, error="Passenger not found. Reload the charter manifest and try again."), 404


@api_bp.delete("/dcs/charter_manifest/passenger")
def api_charter_manifest_delete_passenger():
    """Permanently remove a passenger who has not boarded from a charter manifest."""
    data = request.get_json(force=True) or {}
    flight_id = str(data.get("flight_id") or data.get("envision_flight_id") or "").strip()
    passenger_id = str(data.get("passenger_id") or data.get("PassengerId") or "").strip()
    if not flight_id or not passenger_id:
        return jsonify(ok=False, error="Missing flight_id or passenger_id"), 400
    manifest = CharterManifest.query.filter_by(envision_flight_id=flight_id).first()
    if not manifest:
        return jsonify(ok=False, error="No charter manifest has been uploaded for this flight"), 404
    if manifest.closed_at:
        return jsonify(ok=False, error="This flight is closed. Reopen it before removing a passenger."), 409

    passengers = _serialize_charter_manifest(manifest)
    for index, passenger in enumerate(passengers):
        if str(passenger.get("PassengerId") or "") != passenger_id:
            continue
        if _normalise_charter_status(passenger.get("Status")) not in {"Booked", "No Show"}:
            return jsonify(ok=False, error="Only Booked or No Show passengers can be removed. Reverse their status first."), 409
        removed = passengers.pop(index)
        saved = _upsert_charter_manifest(
            flight_id, passengers, flight_no=manifest.flight_no or "", dep=manifest.dep or "",
            ades=manifest.ades or "", filename=manifest.uploaded_filename,
        )
        _clear_live_gantt_cache()
        return jsonify(ok=True, removed_passenger_id=passenger_id, removed_name=" ".join(filter(None, [removed.get("GivenName"), removed.get("Surname")])), updated_at=saved.updated_at.isoformat())
    return jsonify(ok=False, error="Passenger not found. Reload the charter manifest and try again."), 404


@api_bp.post("/dcs/charter_manifest/passenger")
def api_charter_manifest_add_passenger():
    data = request.get_json(force=True) or {}
    flight_id = str(data.get("flight_id") or data.get("envision_flight_id") or "").strip()
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400
    manifest = CharterManifest.query.filter_by(envision_flight_id=flight_id).first()
    if not manifest:
        return jsonify(ok=False, error="No charter manifest has been uploaded for this flight"), 404
    if manifest.closed_at:
        return jsonify(ok=False, error="This flight is closed. Reopen it before adding passengers."), 409
    passenger = _charter_pax_from_row(data, manifest.dep or "", manifest.ades or "")
    if not passenger:
        return jsonify(ok=False, error="Given name or surname is required"), 400
    passengers = _serialize_charter_manifest(manifest)
    requested_seat = str(passenger.get("Seat") or "").strip().upper()
    if requested_seat and any(str(p.get("Seat") or "").strip().upper() == requested_seat for p in passengers if isinstance(p, dict)):
        return jsonify(ok=False, error=f"Seat {requested_seat} is already assigned to another passenger"), 409
    passengers.append(passenger)
    _upsert_charter_manifest(
        flight_id,
        passengers,
        flight_no=manifest.flight_no or "",
        dep=manifest.dep or "",
        ades=manifest.ades or "",
        filename=manifest.uploaded_filename,
    )
    _clear_live_gantt_cache()
    return jsonify(ok=True, passenger=passenger, count=len(passengers)), 201


@api_bp.get("/dcs/charter_manifest/wallet/apple/<token>")
def api_charter_wallet_apple(token: str):
    try:
        claims = parse_wallet_token(token)
    except Exception:
        return jsonify(ok=False, error="This Apple Wallet link is invalid or has expired"), 404
    manifest = CharterManifest.query.filter_by(envision_flight_id=str(claims.get("f") or "")).first()
    passenger = next((item for item in _serialize_charter_manifest(manifest) if str(item.get("PassengerId") or "") == str(claims.get("p") or "")), None)
    if not manifest or not passenger:
        return jsonify(ok=False, error="Boarding pass not found"), 404
    try:
        passenger = _charter_wallet_passenger_data(manifest, passenger)
        pass_file = io.BytesIO(apple_wallet_pass(flight_id=str(manifest.envision_flight_id), passenger=passenger, flight_no=manifest.flight_no or "Charter", dep=(manifest.dep or "---").upper(), ades=(manifest.ades or "---").upper(), gate=manifest.gate or "AS DIRECTED", departure=_charter_departure_label(passenger.get("FlightDeparture"))))
        return send_file(pass_file, mimetype="application/vnd.apple.pkpass", as_attachment=True, download_name="accharters-boarding-pass.pkpass")
    except Exception as exc:
        current_app.logger.exception("Unable to build Apple Wallet boarding pass")
        return jsonify(ok=False, error=f"Apple Wallet pass is unavailable: {exc}"), 503


def _charter_boarding_code(flight_id: str, passenger_id: str, seat: str = "") -> str:
    """Encode the seat printed on the pass so boarding can detect a later seat change."""
    return f"ACCI|{flight_id}|{passenger_id}|{str(seat or '').strip().upper()}"


@api_bp.get("/dcs/charter_manifest/boarding-qr")
def api_charter_manifest_boarding_qr():
    flight_id = str(request.args.get("flight_id") or "").strip()
    passenger_id = str(request.args.get("passenger_id") or "").strip()
    if not flight_id or not passenger_id:
        return jsonify(ok=False, error="Missing flight_id or passenger_id"), 400
    manifest = CharterManifest.query.filter_by(envision_flight_id=flight_id).first()
    if not manifest:
        return jsonify(ok=False, error="Passenger not found"), 404
    passenger = next((p for p in _serialize_charter_manifest(manifest)
                      if isinstance(p, dict) and str(p.get("PassengerId") or "") == passenger_id), None)
    if not passenger:
        return jsonify(ok=False, error="Passenger not found"), 404
    try:
        from reportlab.graphics.barcode import qr
        from reportlab.graphics.shapes import Drawing
        from reportlab.graphics import renderPM
        widget = qr.QrCodeWidget(_charter_boarding_code(flight_id, passenger_id, passenger.get("Seat")))
        x0, y0, x1, y1 = widget.getBounds()
        drawing = Drawing(x1 - x0, y1 - y0)
        drawing.add(widget)
        png = io.BytesIO(renderPM.drawToString(drawing, fmt="PNG"))
        response = send_file(png, mimetype="image/png", download_name="boarding-pass-qr.png")
        response.headers["Cache-Control"] = "no-store"
        return response
    except Exception as exc:
        current_app.logger.exception("Unable to generate charter boarding QR code")
        return jsonify(ok=False, error=f"Unable to generate boarding QR code: {exc}"), 500


@api_bp.get("/dcs/charter_manifest/bag-tag-barcode")
def api_charter_manifest_bag_tag_barcode():
    flight_id = str(request.args.get("flight_id") or "").strip()
    passenger_id = str(request.args.get("passenger_id") or "").strip()
    tag = "".join(char for char in str(request.args.get("tag") or "") if char.isdigit())
    if not flight_id or not passenger_id or len(tag) != 10:
        return jsonify(ok=False, error="A flight, passenger and ten-digit bag tag number are required"), 400
    manifest = CharterManifest.query.filter_by(envision_flight_id=flight_id).first()
    if not manifest or not any(str(p.get("PassengerId") or "") == passenger_id for p in _serialize_charter_manifest(manifest)):
        return jsonify(ok=False, error="Passenger not found"), 404
    try:
        from reportlab.graphics.barcode.code128 import Code128
        from reportlab.graphics.shapes import Drawing
        from reportlab.graphics import renderPM
        barcode = Code128(tag, barHeight=52, barWidth=1.15, humanReadable=False)
        drawing = Drawing(barcode.width, barcode.height)
        drawing.add(barcode)
        png = io.BytesIO(renderPM.drawToString(drawing, fmt="PNG"))
        response = send_file(png, mimetype="image/png", download_name="bag-tag-barcode.png")
        response.headers["Cache-Control"] = "no-store"
        return response
    except Exception as exc:
        current_app.logger.exception("Unable to generate charter bag tag barcode")
        return jsonify(ok=False, error=f"Unable to generate bag tag barcode: {exc}"), 500


@api_bp.post("/dcs/charter_manifest/board-scan")
def api_charter_manifest_board_scan():
    data = request.get_json(force=True) or {}
    code = str(data.get("code") or "").strip()
    parts = code.split("|")
    if len(parts) not in {3, 4} or parts[0] != "ACCI" or not parts[1] or not parts[2]:
        return jsonify(ok=False, error="This is not a valid Air Chathams charter boarding-pass QR code"), 400
    flight_id, passenger_id = parts[1], parts[2]
    selected_flight_id = str(data.get("selected_flight_id") or "").strip()
    if not selected_flight_id or selected_flight_id != flight_id:
        return jsonify(ok=False, error="This boarding pass belongs to a different flight. Select the matching flight before boarding."), 409
    printed_seat = str(parts[3] if len(parts) == 4 else "").strip().upper()
    manifest = CharterManifest.query.filter_by(envision_flight_id=flight_id).first()
    if not manifest:
        return jsonify(ok=False, error="The flight for this boarding pass was not found"), 404
    if manifest.closed_at:
        return jsonify(ok=False, error="This flight is closed. Reopen it before boarding passengers."), 409
    passengers = _serialize_charter_manifest(manifest)
    for index, existing in enumerate(passengers):
        if not isinstance(existing, dict) or str(existing.get("PassengerId") or "") != passenger_id:
            continue
        existing_status = str(existing.get("Status") or "").strip().lower()
        if existing.get("Boarded") or existing_status in {"boarded", "flown"}:
            passenger_name = " ".join(str(existing.get(key) or "").strip() for key in ("GivenName", "Surname")).strip() or "This passenger"
            return jsonify(ok=False, error=f"{passenger_name} has already boarded. This boarding pass cannot be used again."), 409
        current_seat = str(existing.get("Seat") or "").strip().upper()
        if printed_seat and printed_seat != current_seat and not data.get("acknowledge_seat_change"):
            return jsonify(
                ok=False,
                seat_changed=True,
                flight_id=flight_id,
                passenger=existing,
                printed_seat=printed_seat,
                current_seat=current_seat,
                error=f"Seat changed from {printed_seat or 'unassigned'} to {current_seat or 'unassigned'}.",
            ), 409
        dangerous_goods_pending = bool(existing.get("DangerousGoodsDeclared") and not existing.get("DangerousGoodsConfirmedAt"))
        if dangerous_goods_pending and not data.get("confirm_dangerous_goods"):
            return jsonify(
                ok=False,
                boarding_confirmation_required=True,
                dangerous_goods_confirmation_required=True,
                flight_id=flight_id,
                passenger=existing,
                error="Dangerous goods have been declared. Confirm the passenger has been spoken to before boarding.",
            ), 409
        merged = dict(existing)
        if dangerous_goods_pending:
            merged["DangerousGoodsConfirmedAt"] = datetime.utcnow().isoformat(timespec="seconds") + "Z"
        merged["Status"] = "Boarded"
        merged["BoardedAt"] = merged.get("BoardedAt") or datetime.utcnow().isoformat(timespec="seconds") + "Z"
        passenger = _charter_pax_from_row(merged, manifest.dep or "", manifest.ades or "")
        passengers[index] = passenger
        _upsert_charter_manifest(
            flight_id,
            passengers,
            flight_no=manifest.flight_no or "",
            dep=manifest.dep or "",
            ades=manifest.ades or "",
            filename=manifest.uploaded_filename,
        )
        _clear_live_gantt_cache()
        return jsonify(ok=True, flight_id=flight_id, passenger=passenger, message=f"{passenger['GivenName']} {passenger['Surname']} boarded")
    return jsonify(ok=False, error="The passenger for this boarding pass was not found"), 404


@api_bp.post("/dcs/charter_manifest/flight-close")
def api_charter_manifest_close_flight():
    data = request.get_json(force=True) or {}
    flight_id = str(data.get("flight_id") or data.get("envision_flight_id") or "").strip()
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400
    manifest = CharterManifest.query.filter_by(envision_flight_id=flight_id).first()
    if not manifest:
        return jsonify(ok=False, error="No charter manifest has been uploaded for this flight"), 404
    if manifest.closed_at:
        return jsonify(ok=True, closed_at=manifest.closed_at.isoformat(), message="This flight is already closed.")

    closed_at = datetime.utcnow()
    email_configured = _charter_email_is_configured()
    if email_configured:
        try:
            _send_charter_flight_closure_email(manifest, closed_at)
        except RuntimeError as exc:
            current_app.logger.warning("Unable to close charter flight %s: %s", flight_id, exc)
            return jsonify(ok=False, error=str(exc)), 503

    manifest.closed_at = closed_at
    manifest.closure_email_sent_at = closed_at
    manifest.updated_at = closed_at
    db.session.add(manifest)
    db.session.commit()
    _clear_live_gantt_cache()
    message = "Flight closed and manifest emailed to Flight Operations." if email_configured else "Flight closed. Flight Operations email is not configured yet."
    return jsonify(ok=True, closed_at=closed_at.isoformat(), email_sent=email_configured, message=message)


@api_bp.post("/dcs/charter_manifest/flight-reopen")
def api_charter_manifest_reopen_flight():
    data = request.get_json(force=True) or {}
    flight_id = str(data.get("flight_id") or data.get("envision_flight_id") or "").strip()
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400
    manifest = CharterManifest.query.filter_by(envision_flight_id=flight_id).first()
    if not manifest:
        return jsonify(ok=False, error="No charter manifest has been uploaded for this flight"), 404
    if not manifest.closed_at:
        return jsonify(ok=True, closed_at=None, message="This flight is already open.")
    manifest.closed_at = None
    manifest.closure_email_sent_at = None
    manifest.updated_at = datetime.utcnow()
    db.session.add(manifest)
    db.session.commit()
    _clear_live_gantt_cache()
    return jsonify(ok=True, closed_at=None, message="Flight reopened for check-in.")


@api_bp.patch("/dcs/charter_manifest/flight-gate")
def api_charter_manifest_update_flight_gate():
    data = request.get_json(force=True) or {}
    flight_id = str(data.get("flight_id") or data.get("envision_flight_id") or "").strip()
    gate = str(data.get("gate") or "").strip().upper()
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400
    if len(gate) > 16:
        return jsonify(ok=False, error="Gate must be 16 characters or fewer"), 400
    manifest = CharterManifest.query.filter_by(envision_flight_id=flight_id).first()
    if not manifest:
        # A gate can be assigned before the passenger list is available.  Keep a
        # lightweight manifest record so the value is ready for any boarding
        # passes generated after the list is uploaded.
        manifest = CharterManifest(
            envision_flight_id=flight_id,
            flight_no=str(data.get("flight_no") or data.get("flight_number") or "").strip()[:16] or None,
            dep=str(data.get("dep") or "").strip().upper()[:8] or None,
            ades=str(data.get("ades") or data.get("dest") or "").strip().upper()[:8] or None,
            pax_json="[]",
            created_at=datetime.utcnow(),
        )
    if manifest.closed_at:
        return jsonify(ok=False, error="This flight is closed. Reopen it before changing the gate."), 409
    manifest.gate = gate or None
    manifest.updated_at = datetime.utcnow()
    db.session.add(manifest)
    db.session.commit()
    _clear_live_gantt_cache()
    return jsonify(ok=True, gate=manifest.gate or "", updated_at=manifest.updated_at.isoformat())


@api_bp.route("/envision/environment", methods=["GET", "POST"])
def api_envision_environment():
    if request.method == "GET":
        return jsonify({"ok": True, "environment": get_envision_environment()})

    data = request.get_json(silent=True) or {}
    env_name = str(data.get("environment") or data.get("env") or "").strip().lower()
    if env_name not in {"base", "live", "prod", "test", "uat", "staging"}:
        return jsonify({"ok": False, "error": "environment must be 'base' or 'test'"}), 400

    from .views import _current_apg_user
    user = _current_apg_user()
    if not user or not user.is_admin:
        return jsonify({"ok": False, "error": "Only administrators can change the Envision environment."}), 403

    try:
        effective = "test" if env_name in {"test", "uat", "staging"} else "base"
        session["envision_env"] = effective
        env = set_envision_environment(effective)
        return jsonify({"ok": True, "environment": env})
    except Exception as exc:
        current_app.logger.exception("Failed to switch Envision environment")
        return jsonify({"ok": False, "error": str(exc)}), 400


def run_envision_passenger_sync_once() -> dict:
    """
    Update Envision flight passenger counts from DCS.
    - Window: flights departing between now+24h and now+48h.
    - Update expected counts always.
    - Never overwrite Envision actual counts.
    """
    restore_logs = _enable_passenger_sync_log_focus()
    try:
        auth = envision_authenticate()
        token = auth["token"]

        now_utc = datetime.now(timezone.utc)
        date_from_utc = now_utc + timedelta(hours=24)
        date_to_utc = now_utc + timedelta(hours=48)

        env_payload = envision_get_flights(token, date_from_utc, date_to_utc)
        flights = _list_from_envision_payload(env_payload)
        print(f"[PAX_SYNC] start window={date_from_utc.isoformat()} -> {date_to_utc.isoformat()} envision_flights={len(flights)}")

        updates = []
        ok_count = 0
        fail_count = 0
        totals_sent = {
            "expected": {"adult": 0, "child": 0, "infant": 0, "total": 0},
            "actual_preserved": {"adult": 0, "child": 0, "infant": 0, "total": 0},
        }

        for f in flights:
            flight_id = f.get("id")
            dep = (f.get("departurePlaceDescription") or "").strip().upper()
            fnum = f.get("flightNumberDescription") or ""
            if not flight_id or not dep or not fnum:
                continue

            designator, number = _split_flight_designator_and_number(str(fnum))
            if not number:
                continue

            dep_dt_utc = _parse_envision_dt_utc(f.get("departureScheduled") or f.get("departureEstimate"))
            if not dep_dt_utc:
                continue
            # DCS + Envision both operate on UTC timestamps for this sync flow.
            # Use UTC departure date to avoid day-boundary mismatches.
            dep_utc_date = dep_dt_utc.date().isoformat()

            try:
                dcs = fetch_dcs_for_flight(dep, dep_utc_date, designator, number, False)
                matched_dcs_flight = _choose_best_dcs_flight_for_passenger_sync(dcs)
                pax = (matched_dcs_flight.get("Passengers") or []) if matched_dcs_flight else []

                expected_counts = _count_passengers_for_envision(pax, flown_only=False)

                try:
                    existing = envision_get_flight_passengers(token, int(flight_id)) or {}
                except Exception:
                    existing = {}

                existing_actuals = {
                    "adult": int(existing.get("adult") or 0),
                    "male": int(existing.get("male") or 0),
                    "female": int(existing.get("female") or 0),
                    "child": int(existing.get("child") or 0),
                    "infant": int(existing.get("infant") or 0),
                }
                existing_actuals["total"] = (
                    int(existing_actuals.get("adult", 0))
                    + int(existing_actuals.get("child", 0))
                    + int(existing_actuals.get("infant", 0))
                )

                payload = _build_envision_pax_payload(
                    int(flight_id),
                    expected_counts,
                    existing_actuals,
                )
                print(
                    f"[PAX_SYNC] PUT /Flights/{int(flight_id)}/Passengers "
                    f"flight={str(fnum)} dep={dep} expected={expected_counts} "
                    f"actual_mode=preserve payload={payload}"
                )
                put_resp = envision_put_flight_passengers(token, int(flight_id), payload)
                print(f"[PAX_SYNC] PUT success flightId={int(flight_id)} response={put_resp}")
                ok_count += 1
                for key in ("adult", "child", "infant", "total"):
                    totals_sent["expected"][key] += int(expected_counts.get(key, 0))
                    totals_sent["actual_preserved"][key] += int(existing_actuals.get(key, 0))
                updates.append({
                    "ok": True,
                    "flightId": int(flight_id),
                    "flightNumber": str(fnum),
                    "dep": dep,
                    "expected": expected_counts,
                    "actualUpdated": False,
                    "actual": existing_actuals,
                    "payload": payload,
                    "response": put_resp,
                })
            except Exception as e:
                fail_count += 1
                print(f"[PAX_SYNC] flight update failed flightId={flight_id} flight={str(fnum)} dep={dep} error={e}")
                updates.append({
                    "ok": False,
                    "flightId": int(flight_id) if str(flight_id).isdigit() else flight_id,
                    "flightNumber": str(fnum),
                    "dep": dep,
                    "error": str(e),
                })

        result = {
            "ok": fail_count == 0,
            "window": {
                "fromUtc": date_from_utc.isoformat(),
                "toUtc": date_to_utc.isoformat(),
            },
            "updated": ok_count,
            "failed": fail_count,
            "totals_sent": totals_sent,
            "updates": updates,
        }
        print(f"[PAX_SYNC] done updated={ok_count} failed={fail_count}")
        return result
    finally:
        restore_logs()


@api_bp.post("/envision/passenger_sync/run")
@api_bp.post("/api/envision/passenger_sync/run")  # legacy path
def api_envision_passenger_sync_run():
    try:
        res = run_envision_passenger_sync_once()
        return jsonify(res), (200 if res.get("ok") else 207)
    except Exception as e:
        current_app.logger.exception("Passenger sync run failed")
        return jsonify({"ok": False, "error": str(e)}), 500


def _freight_payload(row: FlightFreightAllocation | None) -> dict:
    raw = []
    if row is not None:
        try:
            raw = json.loads(row.seats_json or "[]")
        except (TypeError, ValueError):
            raw = []
    tare = float(row.tare_kg or 0.0) if row else 0.0
    if raw and all(isinstance(v, str) for v in raw):
        raw = [{"seats": raw, "freight_kg": float(row.freight_kg or 0), "override": False}]
    allocations = []
    for item in raw if isinstance(raw, list) else []:
        if not isinstance(item, dict): continue
        seats = sorted({str(v).strip().upper() for v in item.get("seats", []) if str(v).strip()})
        freight = max(0.0, float(item.get("freight_kg") or 0))
        total = freight + tare
        allocations.append({"id": "+".join(seats), "seats": seats, "freight_kg": freight, "tare_kg": tare, "total_kg": total, "per_seat_kg": total / 2 if len(seats) == 2 else 0, "override": bool(item.get("override"))})
    return {"allocations": allocations, "tare_kg": tare, "freight_kg": sum(v["freight_kg"] for v in allocations), "total_kg": sum(v["total_kg"] for v in allocations), "revision": int(row.revision or 0) if row else 0}


def _seat_bag_front_conflicts(seats: list[str], occupied: set[str]) -> list[str]:
    conflicts = []
    for seat in seats:
        m = re.fullmatch(r"(\d+)([A-Z])", seat)
        if m and int(m.group(1)) > 1:
            front = f"{int(m.group(1)) - 1}{m.group(2)}"
            if front in occupied: conflicts.append(front)
    return sorted(set(conflicts))


def _seat_bag_aircraft_key(aircraft_type: str = "", reg: str = "") -> str:
    reg_code = str(reg or "").replace("-", "").upper()
    cfg = db.session.get(AppConfig, 1)
    try:
        seatmap_config = json.loads(cfg.seatmap_config_json or "{}") if cfg else {}
    except (TypeError, ValueError):
        seatmap_config = {}
    custom_registrations = seatmap_config.get("custom_registrations", {}) if isinstance(seatmap_config, dict) else {}
    if isinstance(custom_registrations, dict) and custom_registrations.get(reg_code) in {"ATR72", "SAAB340", "SAAB_CIT", "SAAB_CIZ"}:
        return custom_registrations[reg_code]
    type_code = str(aircraft_type or "").upper()
    if "ATR" in type_code or reg_code.startswith("ZKMC"):
        return "ATR72"
    if reg_code == "ZKCIT":
        return "SAAB_CIT"
    if reg_code in {"ZKCIZ", "ZKCIY", "ZKKRA"}:
        return "SAAB_CIZ"
    return "SAAB340"



def _default_seatmap_layouts():
    def rows(start, end, left, right):
        return {str(row): {"left": list(left), "right": list(right)} for row in range(start, end + 1)}
    atr = rows(1, 17, "AB", "CD")
    saab = rows(1, 11, "A", "BC")
    cit = rows(1, 11, "A", "BC")
    cit["0"] = {"left": [], "right": ["C"]}
    cit["11"] = {"left": ["A"], "right": ["C", "D"]}
    ciz = rows(1, 11, "A", "BC")
    ciz["11"] = {"left": ["A", "B"], "right": ["C", "D"]}
    return {"ATR72": atr, "SAAB340": saab, "SAAB_CIT": cit, "SAAB_CIZ": ciz}


def _seatmap_layouts(config):
    defaults = _default_seatmap_layouts()
    stored = config.get("layouts", {}) if isinstance(config, dict) else {}
    return {key: stored.get(key, value) for key, value in defaults.items()}

def _seat_bag_exit_seats(aircraft_type: str = "", reg: str = "") -> set[str]:
    """Return configured emergency-exit seats for an aircraft.

    Numeric values are retained as a backwards-compatible interpretation of the
    earlier row-level configuration: every seat in that row remains protected
    until an administrator saves the new per-seat configuration.
    """
    cfg = db.session.get(AppConfig, 1)
    try:
        values = json.loads(cfg.seat_bag_exit_rows_json or "{}") if cfg else {}
    except (TypeError, ValueError):
        values = {}
    key = _seat_bag_aircraft_key(aircraft_type, reg)
    try:
        seatmap_config = json.loads(cfg.seatmap_config_json or "{}") if cfg else {}
    except (TypeError, ValueError):
        seatmap_config = {}
    layout = _seatmap_layouts(seatmap_config)[key]
    configured = values.get(key, []) if isinstance(values, dict) else []
    result = set()
    for value in configured if isinstance(configured, list) else []:
        seat = str(value or "").strip().upper()
        if re.fullmatch(r"\d+[A-Z]", seat):
            result.add(seat)
        elif seat.isdigit():
            sides = layout.get(str(int(seat)), {})
            result.update(f"{int(seat)}{letter}" for letter in sides.get("left", []) + sides.get("right", []))
    return result


def _valid_seat_bag_pair(seats: list[str], aircraft_type: str = "", reg: str = "") -> bool:
    """A seat bag occupies exactly two adjacent seats on one side of the aisle."""
    if len(seats) != 2:
        return False
    parsed = []
    for seat in seats:
        match = re.fullmatch(r"(\d+)([A-Z])", str(seat or "").strip().upper())
        if not match:
            return False
        parsed.append((int(match.group(1)), match.group(2)))
    if parsed[0][0] != parsed[1][0]:
        return False
    row_number = parsed[0][0]
    if {str(seat).strip().upper() for seat in seats}.intersection(_seat_bag_exit_seats(aircraft_type, reg)):
        return False
    cfg = db.session.get(AppConfig, 1)
    try:
        config = json.loads(cfg.seatmap_config_json or "{}") if cfg else {}
    except (TypeError, ValueError):
        config = {}
    layout = _seatmap_layouts(config)[_seat_bag_aircraft_key(aircraft_type, reg)]
    row = layout.get(str(row_number), {})
    letters = {parsed[0][1], parsed[1][1]}
    return any(len(side) == 2 and set(side) == letters for side in (row.get("left", []), row.get("right", [])))



@api_bp.route("/dcs/seat-bag-exit-rows", methods=["GET", "PUT"])
def api_dcs_seat_bag_exit_rows():
    from .views import _current_apg_user
    user = _current_apg_user()
    if not user:
        return jsonify({"ok": False, "error": "Authentication required."}), 401
    if request.method == "PUT" and not user.is_admin:
        return jsonify({"ok": False, "error": "Only administrators can configure seatmaps."}), 403
    cfg = db.session.get(AppConfig, 1) or AppConfig(id=1)
    try:
        seatmap_config = json.loads(cfg.seatmap_config_json or "{}")
    except (TypeError, ValueError):
        seatmap_config = {}
    if not isinstance(seatmap_config, dict): seatmap_config = {}
    if request.method == "PUT":
        payload = request.get_json(silent=True) or {}
        incoming = payload.get("exit_seats", {})
        if not isinstance(incoming, dict):
            return jsonify({"ok": False, "error": "Emergency-exit seats must be an aircraft-to-seats map."}), 400
        layouts = _seatmap_layouts(seatmap_config)
        incoming_layouts = payload.get("layouts", layouts)
        if not isinstance(incoming_layouts, dict) or set(incoming_layouts) != set(layouts):
            return jsonify({"ok": False, "error": "All aircraft layouts are required."}), 400
        clean_layouts = {}
        for key, rows in incoming_layouts.items():
            if not isinstance(rows, dict) or not rows or len(rows) > 100:
                return jsonify({"ok": False, "error": f"Invalid rows for {key}."}), 400
            clean_rows = {}
            for row, sides in rows.items():
                if not re.fullmatch(r"(?:0|[1-9][0-9]?)", str(row)) or not isinstance(sides, dict):
                    return jsonify({"ok": False, "error": f"Invalid row in {key}."}), 400
                left, right = sides.get("left"), sides.get("right")
                if not isinstance(left, list) or not isinstance(right, list) or len(left) > 4 or len(right) > 4:
                    return jsonify({"ok": False, "error": f"Invalid seat sides in {key} row {row}."}), 400
                letters = left + right
                if not letters or any(not isinstance(x, str) or not re.fullmatch(r"[A-Z]", x) for x in letters) or len(set(letters)) != len(letters):
                    return jsonify({"ok": False, "error": f"Use unique seat letters in {key} row {row}."}), 400
                clean_rows[str(row)] = {"left": left, "right": right}
            clean_layouts[key] = clean_rows
        clean = {}
        for key in ("ATR72", "SAAB340", "SAAB_CIT", "SAAB_CIZ"):
            seats = incoming.get(key, [])
            if not isinstance(seats, list): return jsonify({"ok": False, "error": "Emergency-exit seats must be lists."}), 400
            valid_seats = {row + letter for row, sides in clean_layouts[key].items() for letter in sides["left"] + sides["right"]}
            clean_seats = set()
            for value in seats:
                seat = str(value or "").strip().upper()
                if seat in valid_seats:
                    clean_seats.add(seat)
            clean[key] = sorted(clean_seats, key=lambda seat: (int(re.match(r"\d+", seat).group()), seat[-1]))
        cfg.seat_bag_exit_rows_json = json.dumps(clean)
        incoming_registrations = payload.get("custom_registrations", {})
        if not isinstance(incoming_registrations, dict):
            return jsonify({"ok": False, "error": "Custom registrations must be a registration-to-layout map."}), 400
        custom_registrations = {}
        for registration, layout in incoming_registrations.items():
            reg_code = re.sub(r"[^A-Z0-9]", "", str(registration or "").upper())
            if re.fullmatch(r"[A-Z0-9]{3,10}", reg_code) and layout in {"ATR72", "SAAB340", "SAAB_CIT", "SAAB_CIZ"}:
                custom_registrations[reg_code] = layout
        incoming_restrictions = payload.get("exit_restrictions", {})
        if not isinstance(incoming_restrictions, dict):
            return jsonify({"ok": False, "error": "Emergency-exit restrictions must be a settings map."}), 400
        passenger_types = {str(value or "").strip().upper() for value in (incoming_restrictions.get("passenger_types") or [])}
        ssr_codes = {str(value or "").strip().upper() for value in (incoming_restrictions.get("ssr_codes") or [])}
        seatmap_config = {
            "layouts": clean_layouts,
            "custom_registrations": custom_registrations,
            "exit_restrictions": {
                "passenger_types": sorted(passenger_types.intersection({"CH", "CHD", "INF", "UMNR"})),
                "ssr_codes": sorted(code for code in ssr_codes if re.fullmatch(r"[A-Z0-9]{2,6}", code)),
            },
        }
        cfg.seatmap_config_json = json.dumps(seatmap_config)
        db.session.add(cfg)
        db.session.commit()
    normalized = {}
    for key in ("ATR72", "SAAB340", "SAAB_CIT", "SAAB_CIZ"):
        normalized[key] = sorted(_seat_bag_exit_seats("ATR" if key == "ATR72" else "SAAB", {"SAAB_CIT": "ZK-CIT", "SAAB_CIZ": "ZK-CIZ"}.get(key, "")), key=lambda seat: (int(re.match(r"\d+", seat).group()), seat[-1]))
    return jsonify({
        "ok": True,
        "exit_seats": normalized,
        "layouts": _seatmap_layouts(seatmap_config),
        "custom_registrations": seatmap_config.get("custom_registrations", {}),
        "exit_restrictions": seatmap_config.get("exit_restrictions", {"passenger_types": ["CH", "CHD", "INF", "UMNR"], "ssr_codes": ["UMNR", "INFT"]}),
    })


@api_bp.route("/dcs/freight/<string:flight_id>", methods=["GET", "PUT"])
def api_dcs_freight(flight_id: str):
    row = FlightFreightAllocation.query.filter_by(envision_flight_id=flight_id).first()
    cfg = db.session.get(AppConfig, 1)
    default_tare = float(cfg.seat_bag_tare_kg if cfg and cfg.seat_bag_tare_kg is not None else 7.0)
    if request.method == "GET":
        payload = _freight_payload(row)
        if row is None:
            payload["tare_kg"] = default_tare
        return jsonify({"ok": True, **payload})

    data = request.get_json(silent=True) or {}
    expected_revision = data.get("expected_revision")
    if row is not None and expected_revision is not None and int(expected_revision) != int(row.revision or 0):
        return jsonify({"ok": False, "stale": True, "error": "Seat-bag data was updated by another user.", **_freight_payload(row)}), 409
    incoming = data.get("allocations")
    if incoming is None:
        incoming = [{"seats": data.get("seats") or [], "freight_kg": data.get("freight_kg") or 0, "override": data.get("override", False)}] if data.get("seats") else []
    if not isinstance(incoming, list): return jsonify({"ok": False, "error": "Bad allocations value"}), 400
    allocations, used = [], set()
    for item in incoming:
        seats = sorted({str(s).strip().upper() for s in (item.get("seats") or []) if str(s).strip()})
        try: freight_kg = float(item.get("freight_kg") or 0)
        except (TypeError, ValueError): return jsonify({"ok": False, "error": "Freight weight must be a number"}), 400
        exit_seats = set(seats).intersection(_seat_bag_exit_seats(data.get("aircraft_type") or "", data.get("reg") or ""))
        if exit_seats:
            return jsonify({"ok": False, "error": f"Seat bags cannot be allocated to emergency-exit seat {sorted(exit_seats)[0]}."}), 400
        if freight_kg < 0 or not _valid_seat_bag_pair(seats, data.get("aircraft_type") or "", data.get("reg") or ""):
            return jsonify({"ok": False, "error": "Every seat bag must use two adjacent seats on the same side"}), 400
        if used.intersection(seats): return jsonify({"ok": False, "error": "A seat can only belong to one seat bag"}), 400
        used.update(seats); allocations.append({"seats": seats, "freight_kg": freight_kg, "override": bool(item.get("override"))})
    now = datetime.utcnow()
    if row is None:
        row = FlightFreightAllocation(envision_flight_id=flight_id, created_at=now)
    row.seats_json = json.dumps(allocations)
    row.freight_kg = sum(v["freight_kg"] for v in allocations)
    row.tare_kg = default_tare
    row.revision = int(row.revision or 0) + 1
    row.updated_at = now
    db.session.add(row)
    db.session.commit()
    return jsonify({"ok": True, **_freight_payload(row)})


def _cargo_allocation_payload(row: FlightCargoAllocation | None) -> dict:
    def parsed(value):
        try:
            result = json.loads(value or "[]")
            return result if isinstance(result, list) else []
        except (TypeError, ValueError):
            return []
    return {
        "allocations": parsed(row.allocations_json) if row else [],
        "atr_rows": parsed(row.atr_rows_json) if row else [],
        "jumpseat_occupied": bool(row.jumpseat_occupied) if row else False,
        "jumpseat_name": row.jumpseat_name if row else None,
        "jumpseat_passenger": load_identity(row),
        "jumpseat_weight_kg": float((db.session.get(AppConfig, 1) or AppConfig()).jumpseat_weight_kg or 86),
        "revision": int(row.revision or 0) if row else 0,
        "updated_at": row.updated_at.isoformat() + "Z" if row and row.updated_at else None,
    }


@api_bp.route("/dcs/cargo-allocation/<string:flight_id>", methods=["GET", "PUT"])
def api_dcs_cargo_allocation(flight_id: str):
    row = FlightCargoAllocation.query.filter_by(envision_flight_id=flight_id).first()
    if request.method == "GET":
        return jsonify({"ok": True, **_cargo_allocation_payload(row)})
    data = request.get_json(silent=True) or {}
    expected_revision = data.get("expected_revision")
    if row is not None and expected_revision is not None and int(expected_revision) != int(row.revision or 0):
        return jsonify({"ok": False, "stale": True, "error": "Cargo weights were updated by another user.", **_cargo_allocation_payload(row)}), 409
    allocations = data.get("allocations") or []
    atr_rows = data.get("atr_rows") or []
    if not isinstance(allocations, list) or not isinstance(atr_rows, list):
        return jsonify({"ok": False, "error": "Invalid cargo allocation data"}), 400
    clean_allocations = []
    for item in allocations:
        label = str(item.get("label") or "").strip()
        if not label: continue
        try:
            baggage = max(0.0, float(item.get("baggage_kg") or 0))
            freight = max(0.0, float(item.get("freight_kg") or 0))
        except (TypeError, ValueError):
            return jsonify({"ok": False, "error": "Cargo weights must be numbers"}), 400
        clean_allocations.append({"label": label, "baggage_kg": baggage, "freight_kg": freight})
    clean_atr_rows = []
    for item in atr_rows:
        label = str(item.get("label") or "").strip()
        if not label: continue
        try:
            left = max(0.0, float(item.get("left_freight_kg") or 0))
            right = max(0.0, float(item.get("right_freight_kg") or 0))
        except (TypeError, ValueError):
            return jsonify({"ok": False, "error": "ATR row weights must be numbers"}), 400
        clean_atr_rows.append({"label": label, "left_freight_kg": left, "right_freight_kg": right})
    now = datetime.utcnow()
    if row is None:
        row = FlightCargoAllocation(envision_flight_id=flight_id, created_at=now, revision=0)
    row.allocations_json = json.dumps(clean_allocations)
    row.atr_rows_json = json.dumps(clean_atr_rows)
    if "jumpseat_occupied" in data:
        if not isinstance(data["jumpseat_occupied"], bool):
            return jsonify({"ok": False, "error": "Invalid jumpseat selection"}), 400
        row.jumpseat_occupied = data["jumpseat_occupied"]
    row.revision = int(row.revision or 0) + 1
    row.updated_at = now
    db.session.add(row)
    db.session.commit()
    return jsonify({"ok": True, **_cargo_allocation_payload(row)})


@api_bp.put("/dcs/cargo-allocation/<string:flight_id>/jumpseat")
def api_dcs_jumpseat(flight_id: str):
    data = request.get_json(silent=True) or {}
    name = data.get("name")
    if not isinstance(name, str) or len(name.strip()) > 200:
        return jsonify(ok=False, error="Enter a passenger name of at most 200 characters."), 400
    name = " ".join(name.split())
    row = FlightCargoAllocation.query.filter_by(envision_flight_id=flight_id).first()
    try:
        expected = int(data.get("expected_revision"))
    except (TypeError, ValueError):
        return jsonify(ok=False, error="Refresh the flight before saving."), 400
    if expected != (int(row.revision or 0) if row else 0):
        return jsonify(ok=False, stale=True, error="Cargo was updated by another user. Refresh and try again."), 409
    if row is None:
        row = FlightCargoAllocation(envision_flight_id=flight_id, allocations_json="[]", atr_rows_json="[]", revision=0)
    passenger = data.get("passenger")
    if passenger is not None and (not isinstance(passenger, dict) or not name):
        return jsonify(ok=False, error="Invalid passenger selection."), 400
    if passenger is not None and str(passenger.get("Seat") or passenger.get("SeatNumber") or passenger.get("SeatNo") or "").strip():
        return jsonify(ok=False, error="Passengers with an allocated seat cannot be newly assigned to the jumpseat."), 400
    identity = passenger_identity(passenger) if passenger is not None else None
    if identity and not (identity["GivenName"] or identity["Surname"]):
        return jsonify(ok=False, error="Selected passenger has no identifiable name."), 400
    row.jumpseat_passenger_json = json.dumps(identity) if identity else None
    row.jumpseat_name = name
    row.jumpseat_occupied = bool(name)
    row.revision = int(row.revision or 0) + 1
    row.updated_at = datetime.utcnow()
    db.session.add(row)
    db.session.commit()
    return jsonify(ok=True, **_cargo_allocation_payload(row))


@api_bp.route("/dcs/freight-settings", methods=["GET", "PUT"])
def api_dcs_freight_settings():
    from .equipment import read_config, validate_config
    cfg = db.session.get(AppConfig, 1)
    if cfg is None:
        cfg = AppConfig(id=1)
    if request.method == "PUT":
        from .views import _current_apg_user
        user = _current_apg_user()
        if not user or not user.is_admin:
            return jsonify({"ok": False, "error": "Admin access required"}), 403
        data = request.get_json(silent=True) or {}
        try:
            jump_weight = float(data.get("jumpseat_weight_kg", cfg.jumpseat_weight_kg or 86))
            if not 1 <= jump_weight <= 300:
                raise ValueError()
            value = float(data.get("seat_bag_tare_kg"))
        except (TypeError, ValueError):
            return jsonify({"ok": False, "error": "Seat-bag weight must be a number"}), 400
        if value < 0 or value > 100:
            return jsonify({"ok": False, "error": "Seat-bag weight must be between 0 and 100 kg"}), 400
        if "equipment" in data:
            try:
                equipment = validate_config(data["equipment"])
            except ValueError as exc:
                return jsonify(ok=False, error=str(exc)), 400
            cfg.equipment_config_json = json.dumps(equipment)
        cfg.jumpseat_weight_kg = jump_weight
        cfg.seat_bag_tare_kg = value
        FlightFreightAllocation.query.update({
            FlightFreightAllocation.tare_kg: value,
            FlightFreightAllocation.revision: FlightFreightAllocation.revision + 1,
            FlightFreightAllocation.updated_at: datetime.utcnow(),
        })
        db.session.add(cfg)
        db.session.commit()
    return jsonify({"ok": True, "seat_bag_tare_kg": float(cfg.seat_bag_tare_kg if cfg.seat_bag_tare_kg is not None else 7.0), "jumpseat_weight_kg": float(cfg.jumpseat_weight_kg if cfg.jumpseat_weight_kg is not None else 86.0), "equipment": read_config(cfg.equipment_config_json)})

@api_bp.post("/dcs/push_to_apg")
def api_dcs_push_to_apg():
    """
    Push DCS pax (already fetched on the UI) into an existing APG plan.

    Expects JSON like:
    {
      "apg_plan_id": 4595816,
      "dep": "WHK",
      "ades": "AKL",              # optional for APG update, useful for manifest
      "reg": "ZK-CIT",            # optional for APG update, useful for manifest
      "date": "2025-11-21",
      "designator": "3C",
      "flight_number": "823",
      "preview_only": true/false,
      "pax_list": [ ... DCS passenger objects ... ]
    }
    """
    logger = current_app.logger

    data = request.get_json(force=True) or {}

    plan_id      = data.get("apg_plan_id")
    dep          = (data.get("dep") or "").strip().upper()
    ades         = (data.get("ades") or "").strip().upper()     # NEW: for manifest + filename
    reg          = (data.get("reg") or "").strip().upper()      # NEW: for manifest
    aircraft_type = (data.get("aircraft_type") or "").strip()
    flight_date  = data.get("date")               # "2025-11-21" (NZ-local string)
    designator   = (data.get("designator") or "").strip().upper()
    flight_no    = (data.get("flight_number") or "").strip()
    preview_only = bool(data.get("preview_only"))
    status_mode = data.get("status_mode", "boarded_flown")
    if status_mode not in ("checked_in", "boarded_flown"):
        return jsonify(ok=False, error="Invalid manifest passenger status."), 400
    pax_list     = data.get("pax_list") or []
    cargo_loads  = data.get("cargo_loads") or []
    seat_freight_loads = []
    cargo_station_label = (data.get("cargo_station_label") or "").strip()
    cargo_mass_kg_raw = data.get("cargo_mass_kg")
    try:
        cargo_mass_kg = float(cargo_mass_kg_raw) if cargo_mass_kg_raw not in (None, "") else None
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "Bad cargo_mass_kg value"}), 400
    if not isinstance(cargo_loads, list):
        return jsonify({"ok": False, "error": "Bad cargo_loads value"}), 400

    raw_crew     = data.get("crew") or [] 

    # Basic validation (same as before)
    if not plan_id:
        return jsonify({"ok": False, "error": "Missing apg_plan_id"}), 400
    try:
        plan_id_int = int(plan_id)
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "Bad apg_plan_id"}), 400

    env_id_raw = data.get("envision_flight_id")
    try:
        envision_flight_id = int(env_id_raw) if env_id_raw not in (None, "") else None
    except (TypeError, ValueError):
        envision_flight_id = None

    if envision_flight_id is not None:
        freight_row = FlightFreightAllocation.query.filter_by(envision_flight_id=str(envision_flight_id)).first()
        freight_data = _freight_payload(freight_row)
        occupied = {
            str(p.get("Seat") or p.get("SeatNumber") or p.get("SeatNo") or "").strip().upper()
            for p in pax_list if isinstance(p, dict)
        }
        for allocation in freight_data["allocations"]:
            conflicts = sorted(set(allocation["seats"]) & occupied)
            if conflicts: return jsonify({"ok": False, "error": f"Freight seats are now occupied: {', '.join(conflicts)}. Update the freight allocation first."}), 409
            front = _seat_bag_front_conflicts(allocation["seats"], occupied)
            if front and not allocation["override"]: return jsonify({"ok": False, "error": f"Passenger seated immediately in front at {', '.join(front)}. Override or move the seat bag."}), 409
            seat_freight_loads.extend({"seat": seat, "mass_kg": allocation["per_seat_kg"]} for seat in allocation["seats"])

    cargo_row = FlightCargoAllocation.query.filter_by(envision_flight_id=str(envision_flight_id)).first() if envision_flight_id is not None else None
    if cargo_row and cargo_row.jumpseat_occupied:
        jump_aliases = {"JUMP", "JUMPSEAT", "JS", "0J", "0JS"}
        if any(re.sub(r"[^A-Z0-9]", "", str(p.get("Seat") or p.get("SeatNumber") or p.get("SeatNo") or "").upper()) in jump_aliases for p in pax_list if isinstance(p, dict)):
            return jsonify(ok=False, error="Zenith already has a passenger in the jumpseat. Remove the manual assignment before submitting."), 409
    jumpseat_identity = load_identity(cargo_row)
    if cargo_row and cargo_row.jumpseat_occupied and not jumpseat_identity and cargo_row.jumpseat_name:
        manual_name = " ".join(cargo_row.jumpseat_name.upper().split())
        if any(" ".join(str(p.get(k) or "").strip() for k in ("NamePrefix", "GivenName", "Surname")).upper().split() == manual_name.split() for p in pax_list if isinstance(p, dict)):
            return jsonify(ok=False, error="A passenger with this name is already in Zenith. Select them from the passenger list instead."), 409
    apg_pax_list = pax_list
    if cargo_row and cargo_row.jumpseat_occupied and jumpseat_identity:
        matches = matching_indexes(pax_list, jumpseat_identity)
        if len(matches) != 1:
            return jsonify(ok=False, error="The selected jumpseat passenger could not be uniquely found in the passenger list. Re-select them before submitting."), 409
        cabin_seat = str(pax_list[matches[0]].get("Seat") or pax_list[matches[0]].get("SeatNumber") or pax_list[matches[0]].get("SeatNo") or "").strip().upper()
        if cabin_seat and (str(data.get("confirmed_jumpseat_cabin_seat") or "").strip().upper() != cabin_seat or str(data.get("confirmed_jumpseat_revision") or "") != str(cargo_row.revision)):
            return jsonify(ok=False, code="jumpseat_cabin_seat", seat=cabin_seat, revision=cargo_row.revision, error=f"The jumpseat passenger now has cabin seat {cabin_seat} in Zenith. Review this allocation before submitting."), 409
        if not is_dcs_passenger_boarded_or_flown(pax_list[matches[0]]):
            return jsonify(ok=False, error="The selected jumpseat passenger is not boarded or flown in Zenith."), 409
        apg_pax_list = [p for i, p in enumerate(pax_list) if i != matches[0]]
    charter_passenger_weights = None
    if envision_flight_id is not None and CharterManifest.query.filter_by(envision_flight_id=str(envision_flight_id)).first():
        charter_passenger_weights = _charter_passenger_weights()

    if not (dep and flight_date and designator and flight_no):
        return jsonify({
            "ok": False,
            "error": "Missing required fields dep/date/designator/flight_number"
        }), 400

    # Parse date (just for sanity / logging)
    try:
        nz_day = date.fromisoformat(flight_date)
    except ValueError:
        return jsonify({"ok": False, "error": "Bad date format (expected YYYY-MM-DD)"}), 400

    # Build a *stub* DCS flight in the shape your helper expects
    # (the important bit is the Passengers list) – DO NOT TOUCH THIS, it
    # is what drives the APG mass & balance update and is already working.
    dcs_flight = {
        "Origin": dep,
        "FlightDate": nz_day.isoformat(),
        "reg": reg,
        "OperatingAirline": {
            "AirlineDesignator": designator,
            "FlightNumber": flight_no,
        },
        "Passengers": apg_pax_list,
    }

    logger.info(
        "APG push: plan_id=%s dep=%s date=%s designator=%s flight_no=%s "
        "pax_count=%d cargo_loads=%d cargo_station=%s cargo_mass_kg=%s preview_only=%s",
        plan_id, dep, flight_date, designator, flight_no, len(pax_list),
        len(cargo_loads), cargo_station_label or None, cargo_mass_kg, preview_only
    )

    # 1) APG auth (unchanged pattern)
    try:
        auth = apg_login(APG_EMAIL, APG_PASSWORD)
        if isinstance(auth, dict):
            bearer = auth.get("authorization") or auth.get("Authorization")
        else:
            bearer = auth  # just in case you later change apg_login to return a string
    except Exception as e:
        current_app.logger.exception("APG login failed in api_dcs_push_to_apg")
        return jsonify({"ok": False, "error": f"APG login failed: {e}"}), 502

    from .equipment import read_config, equipment_loads
    equipment_config = read_config((db.session.get(AppConfig, 1) or AppConfig()).equipment_config_json)
    equipment = {}
    if equipment_config.get("rafts") or equipment_config.get("emk_weight_kg") is not None:
        if envision_flight_id is None:
            return jsonify(ok=False, error="A Zenith flight is required to calculate automatic equipment loads."), 400
        try:
            flight = envision_get_flight_times(envision_authenticate()["token"], envision_flight_id)
            equipment = equipment_loads(equipment_config, flight)
        except Exception as exc:
            logger.exception("Unable to calculate automatic equipment loads")
            return jsonify(ok=False, error=f"Unable to calculate automatic equipment loads: {exc}"), 502

    # 2) Update APG plan from this *stub* DCS flight (MASS LOGIC UNCHANGED)
    try:
        result = update_apg_plan_from_dcs_row(
            bearer=bearer,
            plan_id=plan_id_int,
            dcs_flight=dcs_flight,
            cargo_loads=cargo_loads,
            cargo_station_label=cargo_station_label or None,
            cargo_mass_kg=cargo_mass_kg,
            seat_freight_loads=seat_freight_loads,
            passenger_weights=charter_passenger_weights,
            equipment_loads=equipment,
            jumpseat_load=(float((db.session.get(AppConfig, 1) or AppConfig()).jumpseat_weight_kg or 86) if cargo_row.jumpseat_occupied else 0.0) if cargo_row is not None and (cargo_row.jumpseat_name is not None or cargo_row.jumpseat_occupied) else None,
            preview_only=preview_only,
        )
    except Exception as e:
        logger.exception("update_apg_plan_from_dcs_row crashed")
        return jsonify({"ok": False, "error": f"APG update failed: {e}"}), 500

    if not preview_only and envision_flight_id is not None:
        try:
            state = SyncFlightState.query.filter_by(
                envision_flight_id=str(envision_flight_id)
            ).first()
            now = datetime.utcnow()
            if state is None:
                state = SyncFlightState(
                    envision_flight_id=str(envision_flight_id),
                    created_at=now,
                )
            state.apg_id = plan_id_int
            state.updated_at = now
            db.session.add(state)
            db.session.commit()
        except Exception:
            db.session.rollback()
            current_app.logger.warning(
                "Failed to persist APG plan link for Envision flight %s",
                envision_flight_id,
                exc_info=True,
            )

    # --- Only generate + upload manifest in LIVE mode (not preview) ---
    # --- Only generate + upload manifest in LIVE mode (not preview) ---
    manifest_pdf = None
    manifest_resp = None
    manifest_error = None
    plan_version = None
    manifest_version = None

    if not preview_only:
        # Derive a version from APG response if possible
        if isinstance(result, dict):
            plan_version = (
                result.get("version")
                or result.get("data", {}).get("route", {}).get("version")
                or result.get("route", {}).get("version")
            )
        if plan_version is None:
            plan_version = 1

        # --- Build the SAME HTML as preview (includes crew + nice layout) ---
        try:
            html, _flight_ctx = _build_manifest_html_and_ctx(
                dep=dep,
                ades=ades or "",
                date_str=flight_date,
                designator=designator,
                raw_number=flight_no,
                reg=reg or "",
                envision_flight_id=envision_flight_id,
                pax_override=pax_list,
                status_mode=status_mode,
            )
        except Exception as e:
            current_app.logger.exception(
                "Manifest HTML build failed in api_dcs_push_to_apg"
            )
            manifest_error = f"Manifest HTML build failed: {e}"
            html = None

        # 2a) Generate PDF **from that HTML**
        if html is not None:
            try:
                manifest_pdf = generate_pdf_modern(html)
            except Exception as e:
                current_app.logger.exception("Manifest PDF generation failed")
                # Fallback to simpler renderer if Playwright/Chromium fails
                try:
                    manifest_pdf = generate_manifest_pdf_from_html(html)
                    manifest_error = f"Manifest PDF generation failed (primary), used fallback: {e}"
                except Exception as e2:
                    current_app.logger.exception("Manifest PDF fallback generation failed")
                    manifest_error = f"Manifest PDF generation failed: {e}; fallback failed: {e2}"
                    manifest_pdf = None

        # 2b) Upload to APG (non-fatal if it fails)
        if manifest_pdf is not None:
            flight_code = f"{designator}{flight_no}".upper()
            route_str   = f"{dep}-{ades or 'UNK'}"
            date_local  = nz_day.isoformat()
            manifest_version = _peek_manifest_upload_version(plan_id_int)
            filename    = f"{flight_code} - {route_str} - {date_local} v{manifest_version}.pdf"

            try:
                manifest_resp = apg_upload_manifest_pdf(
                    bearer=bearer,
                    plan_id=plan_id_int,
                    pdf_bytes=manifest_pdf,
                    filename=filename,
                )
                manifest_version = _record_manifest_upload_success(
                    plan_id_int,
                    _manifest_upload_doc_id(manifest_resp),
                )
            except Exception as e:
                current_app.logger.exception("APG manifest upload failed")
                manifest_error = f"APG manifest upload failed: {e}"


    # --- Normalise manifest response for the frontend ---
    doc_id = None
    if isinstance(manifest_resp, dict):
        data = manifest_resp.get("data")
        if isinstance(data, dict):
            # Just in case APG ever returns a single object
            doc_id = data.get("doc_id")
        elif isinstance(data, list) and data:
            first = data[0] or {}
            doc_id = first.get("doc_id")

    manifest_uploaded = bool(doc_id)


    return jsonify({
        "ok": True,
        "mode": "live",
        "apg_plan_id": plan_id_int,
        "plan_id": plan_id_int,
        "envision_flight_id": envision_flight_id,
        "apg_response": result,
        "manifest_uploaded": manifest_uploaded,
        "manifest_doc_id": doc_id,
        "manifest_error": manifest_error,
        "manifest_version": manifest_version,
        "plan_version": plan_version,
    })


@api_bp.get("/apg/plan/<int:plan_id>")
def api_apg_plan_get(plan_id: int):
    """
    Fetch raw APG plan data for a single plan_id and return it as JSON.
    Used when clicking the Plan ID in the APG column.
    """
    try:
        auth = apg_login(APG_EMAIL, APG_PASSWORD)
        bearer = auth["authorization"]
    except Exception as e:
        current_app.logger.exception("APG login failed in api_apg_plan_get")
        return jsonify({"ok": False, "error": f"APG login failed: {e}"}), 502

    try:
        plan = apg_plan_get(bearer, plan_id)
    except Exception as e:
        current_app.logger.exception("APG plan/get failed")
        return jsonify({"ok": False, "error": f"APG plan/get failed: {e}"}), 502

    return jsonify({"ok": True, "plan_id": plan_id, "plan": plan})

def _longitudinal_envelope_limits(points: list[dict], mass: float) -> dict:
    """Intersect an APG mass/arm envelope polygon at the requested mass."""
    parsed = []
    for point in points or []:
        try:
            parsed.append((float(point.get("mass")), float(point.get("arm"))))
        except (AttributeError, TypeError, ValueError):
            continue
    if len(parsed) < 3:
        return {"available": False}
    masses = [item[0] for item in parsed]
    min_mass, max_mass = min(masses), max(masses)
    intersections = []
    for idx, (mass_a, arm_a) in enumerate(parsed):
        mass_b, arm_b = parsed[(idx + 1) % len(parsed)]
        if mass_a == mass_b:
            if abs(mass - mass_a) < 0.001:
                intersections.extend([arm_a, arm_b])
            continue
        if mass < min(mass_a, mass_b) or mass > max(mass_a, mass_b):
            continue
        ratio = (mass - mass_a) / (mass_b - mass_a)
        intersections.append(arm_a + ratio * (arm_b - arm_a))
    if len(intersections) < 2:
        return {
            "available": True, "mass_in_range": False,
            "min_mass": min_mass, "max_mass": max_mass,
            "overall_forward_arm": min(item[1] for item in parsed),
            "overall_aft_arm": max(item[1] for item in parsed),
        }
    return {
        "available": True, "mass_in_range": min_mass <= mass <= max_mass,
        "min_mass": min_mass, "max_mass": max_mass,
        "forward_arm": min(intersections), "aft_arm": max(intersections),
        "overall_forward_arm": min(item[1] for item in parsed),
        "overall_aft_arm": max(item[1] for item in parsed),
    }


def _calculate_apg_loaded_trim(plan: dict, aircraft_mb: dict) -> dict:
    """Calculate loaded/ZFW longitudinal CG from APG station arms and loading masses."""
    stations = aircraft_mb.get("stations") or []
    station_arms = {}
    for station in stations:
        label = str(station.get("label") or "").strip().casefold()
        try:
            arm = float(((station.get("arm") or {}).get("lon")))
        except (TypeError, ValueError):
            continue
        if label:
            station_arms[label] = arm
    bem = aircraft_mb.get("bem") or {}
    try:
        bem_arm = float(((bem.get("arm") or {}).get("lon")))
    except (TypeError, ValueError):
        bem_arm = None
    mac_data = aircraft_mb.get("mac") or {}
    try:
        lemac = float(mac_data.get("lemac"))
        mac_length = float(mac_data.get("mac"))
    except (TypeError, ValueError):
        return {"available": False, "reason": "APG aircraft MAC data is unavailable"}
    if mac_length <= 0:
        return {"available": False, "reason": "APG aircraft MAC length is invalid"}

    total_mass = 0.0
    total_moment = 0.0
    missing_stations = []
    station_loads = []
    loading = ((plan.get("massAndBalance") or {}).get("loading") or [])
    for load in loading:
        label = str(load.get("label") or "").strip()
        try:
            mass = float(((load.get("customLoad") or {}).get("mass")) or 0)
        except (TypeError, ValueError):
            continue
        key = label.casefold()
        arm = bem_arm if key in {"bew", "bem", str(bem.get("label") or "").strip().casefold()} else station_arms.get(key)
        if arm is None:
            if mass > 0:
                missing_stations.append(label)
            continue
        station_loads.append({"label": label, "mass": mass, "arm": arm})
        if mass > 0:
            total_mass += mass
            total_moment += mass * arm
    if total_mass <= 0:
        return {"available": False, "reason": "No APG loading mass with station arms was found"}

    cg_arm = total_moment / total_mass
    percent_mac = ((cg_arm - lemac) / mac_length) * 100.0
    envelope_points = ((aircraft_mb.get("envelope") or {}).get("longitudinal") or [])
    envelope = _longitudinal_envelope_limits(envelope_points, total_mass)
    forward_limit = envelope.get("forward_arm")
    aft_limit = envelope.get("aft_arm")
    within_envelope = bool(
        envelope.get("mass_in_range")
        and forward_limit is not None and aft_limit is not None
        and forward_limit <= cg_arm <= aft_limit
    ) if envelope.get("available") else None
    arm_values = list(station_arms.values())
    if bem_arm is not None:
        arm_values.append(bem_arm)
    forward_arm = min(arm_values) if arm_values else cg_arm
    aft_arm = max(arm_values) if arm_values else cg_arm
    position = ((cg_arm - forward_arm) / (aft_arm - forward_arm)) * 100.0 if aft_arm > forward_arm else 50.0
    return {
        "available": True, "mass": total_mass, "moment": total_moment,
        "cg_arm": cg_arm, "percent_mac": percent_mac, "within_envelope": within_envelope,
        "lemac": lemac, "mac": mac_length, "station_loads": station_loads,
        "envelope_points": envelope_points, "envelope": envelope,
        "scale_forward_arm": forward_arm, "scale_aft_arm": aft_arm,
        "position_percent": max(0.0, min(100.0, position)),
        "missing_stations": sorted(set(missing_stations)),
    }


@api_bp.get("/apg/plan/<int:plan_id>/cargo_summary")
def api_apg_plan_cargo_summary(plan_id: int):
    def to_float(value, default=0.0):
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    def first_value(d, *keys):
        if not isinstance(d, dict):
            return None
        lower = {str(k).lower(): v for k, v in d.items()}
        for key in keys:
            if key in d and d[key] not in (None, ""):
                return d[key]
            val = lower.get(str(key).lower())
            if val not in (None, ""):
                return val
        return None

    def walk_dicts(obj):
        if isinstance(obj, dict):
            yield obj
            for value in obj.values():
                yield from walk_dicts(value)
        elif isinstance(obj, list):
            for item in obj:
                yield from walk_dicts(item)

    def clean_text(value):
        if value in (None, ""):
            return ""
        return str(value).strip()

    def runway_info_from_dict(d):
        runway = first_value(
            d,
            "runway", "rwy", "runwayIdent", "runwayIdentifier", "runwayName",
            "departureRunway", "arrivalRunway",
        )
        airport = first_value(
            d,
            "airport", "aerodrome", "icao", "icaoCode", "airportIcao",
            "adep", "ades", "departure", "destination",
        )
        max_weight = first_value(
            d,
            "maxToWeight", "maxTakeoffWeight", "max_takeoff_weight",
            "maxTOW", "maxTow", "mtow", "towLimit", "takeoffLimit",
            "maxLdgWeight", "maxLandingWeight", "max_landing_weight",
            "maxLDW", "maxLdw", "mldw", "landingLimit",
            "limitWeight",
        )
        if not (runway or max_weight):
            return None
        return {
            "airport": clean_text(airport),
            "runway": clean_text(runway),
            "eop": clean_text(first_value(d, "eop", "endOfPath", "engineOutProcedure")),
            "procedure": clean_text(first_value(d, "sid", "star", "procedure", "departureProcedure", "arrivalProcedure")),
            "flaps": clean_text(first_value(d, "flaps", "flap", "configuration")),
            "limit_code": clean_text(first_value(d, "limit", "limitCode", "limit_code", "limitedBy")),
            "max_weight": to_float(max_weight, default=None),
            "plan_weight": to_float(first_value(
                d,
                "planToWeight", "planTakeoffWeight", "plannedTakeoffWeight",
                "actualLdgWeight", "actualLandingWeight", "plannedLandingWeight",
            ), default=None),
            "raw_keys": sorted(str(k) for k in d.keys())[:40],
        }

    def extract_runway_analysis(plan_obj, ofp_obj, runway_obj=None):
        found = {"departure": None, "arrival": None}
        rwa = (((plan_obj or {}).get("options") or {}).get("rwa_options") or {})
        adep_rwy = rwa.get("adep") if isinstance(rwa.get("adep"), dict) else {}
        ades_rwy = rwa.get("ades") if isinstance(rwa.get("ades"), dict) else {}
        emergency_rwy = rwa.get("emergency") if isinstance(rwa.get("emergency"), dict) else {}

        def selected_runway_info(section_key, selected):
            if not selected:
                return None
            runway_name = clean_text(selected.get("runway"))
            sections = ((runway_obj or {}).get("sections") or {})
            section = sections.get(section_key) or {}
            rows = section.get("runways") or []
            match = None
            for row in rows:
                if clean_text(row.get("name")).upper() == runway_name.upper():
                    match = row
                    break
            if match is None and runway_name:
                for row in rows:
                    analysis_runway = (((row.get("runwayInfo") or {}).get("Analysis") or {}).get("Runway") or {})
                    if clean_text(analysis_runway.get("Runway")).upper() == runway_name.upper():
                        match = row
                        break
            if match is None:
                return None

            analysis = ((match.get("runwayInfo") or {}).get("Analysis") or {})
            runway_data = analysis.get("Runway") or {}
            vspeeds = (match.get("runwayInfo") or {}).get("VSpeeds") or {}
            ld_distance = (match.get("runwayInfo") or {}).get("LDDistance") or {}
            emergency = analysis.get("EmergencyReturnResult") or vspeeds.get("EmergencyReturnResult") or {}
            max_weight = to_float(analysis.get("WeightLimit"), default=None)
            if section_key == "emergency":
                max_weight = to_float(emergency.get("MaxWeight"), default=max_weight)
            plan_weight = to_float(
                vspeeds.get("WeightUsed"),
                default=to_float(ld_distance.get("WeightUsed"), default=None),
            )
            return {
                "airport": clean_text(selected.get("icao") or match.get("airport_code")),
                "runway": clean_text(runway_data.get("Runway") or match.get("name") or runway_name),
                "eop": clean_text(runway_data.get("RunwayType") if section_key == "adep" else ""),
                "procedure": "",
                "flaps": clean_text(", ".join((selected.get("options") or {}).get("flaps") or [])),
                "limit_code": clean_text(
                    analysis.get("WeightLimitCode")
                    or emergency.get("PerfLimitCode")
                    or emergency.get("MaxWeightErrorCode")
                ),
                "limit_reason": clean_text(
                    analysis.get("WeightLimitReason")
                    or emergency.get("PerfLimitDescription")
                    or emergency.get("MaxWeightErrorMessage")
                ),
                "max_weight": max_weight if max_weight and max_weight > 0 else None,
                "plan_weight": plan_weight if plan_weight and plan_weight > 0 else None,
                "tora": to_float(runway_data.get("TORA"), default=to_float(match.get("tora"), default=None)),
                "lda": to_float(runway_data.get("LDA"), default=to_float(match.get("lda"), default=None)),
                "source": "apg_runway_analysis",
                "raw_keys": sorted(str(k) for k in match.keys())[:40],
            }

        if adep_rwy:
            found["departure"] = {
                "airport": clean_text(adep_rwy.get("icao")),
                "runway": clean_text(adep_rwy.get("runway")),
                "eop": "",
                "procedure": "",
                "flaps": clean_text(", ".join((adep_rwy.get("options") or {}).get("flaps") or [])),
                "limit_code": "",
                "max_weight": None,
                "plan_weight": None,
                "source": "selected_runway",
                "raw_keys": sorted(str(k) for k in adep_rwy.keys())[:40],
            }
        if ades_rwy:
            found["arrival"] = {
                "airport": clean_text(ades_rwy.get("icao")),
                "runway": clean_text(ades_rwy.get("runway")),
                "eop": "",
                "procedure": "",
                "flaps": clean_text(", ".join((ades_rwy.get("options") or {}).get("flaps") or [])),
                "limit_code": "",
                "max_weight": None,
                "plan_weight": None,
                "source": "selected_runway",
                "raw_keys": sorted(str(k) for k in ades_rwy.keys())[:40],
            }
        selected_departure = selected_runway_info("adep", adep_rwy)
        selected_arrival = selected_runway_info("ades", ades_rwy)
        selected_emergency = selected_runway_info("emergency", emergency_rwy)
        if selected_departure:
            found["departure"] = {**(found["departure"] or {}), **selected_departure}
        if selected_arrival:
            found["arrival"] = {**(found["arrival"] or {}), **selected_arrival}
        if selected_emergency:
            found["emergency_return"] = selected_emergency
        for source in (plan_obj, ofp_obj):
            for d in walk_dicts(source):
                info = runway_info_from_dict(d)
                if not info or not info.get("max_weight"):
                    continue
                text = " ".join(str(v).lower() for v in d.values() if isinstance(v, (str, int, float)))
                keys = " ".join(str(k).lower() for k in d.keys())
                is_arrival = any(token in text or token in keys for token in ("landing", "ldg", "arrival", "ades", "star"))
                is_departure = any(token in text or token in keys for token in ("takeoff", "take-off", "departure", "adep", "sid", "eop"))
                if is_arrival and not (found["arrival"] and found["arrival"].get("max_weight")):
                    found["arrival"] = info
                elif is_departure and not (found["departure"] and found["departure"].get("max_weight")):
                    found["departure"] = info
                elif not found["departure"]:
                    found["departure"] = info
        return found

    try:
        auth = apg_login(APG_EMAIL, APG_PASSWORD)
        bearer = auth["authorization"]
    except Exception as e:
        current_app.logger.exception("APG login failed in api_apg_plan_cargo_summary")
        return jsonify({"ok": False, "error": f"APG login failed: {e}"}), 502

    try:
        plan = apg_plan_get(bearer, plan_id)
    except Exception as e:
        current_app.logger.exception("APG plan/get failed in cargo summary")
        return jsonify({"ok": False, "error": f"APG plan/get failed: {e}"}), 502

    ofp = {}
    ofp_error = None
    try:
        ofp = apg_plan_ofp(bearer, plan_id)
    except Exception as e:
        current_app.logger.warning("APG plan/ofp failed for cargo summary: %s", e)
        ofp_error = str(e)

    runway_data = {}
    runway_error = None
    try:
        runway_data = apg_plan_runway_analysis(plan_id)
    except Exception as e:
        current_app.logger.warning("APG runway analysis failed for cargo summary: %s", e)
        runway_error = str(e)

    mb = plan.get("massAndBalance") or {}
    loading = mb.get("loading") or []
    units = mb.get("units") or {}
    limits = mb.get("limits") or {}
    bem = mb.get("bem") or {}
    aircraft_id = (
        plan.get("aircraft_id")
        or plan.get("aircraftId")
        or (plan.get("aircraft") or {}).get("id")
        or (plan.get("route") or {}).get("aircraft_id")
        or (plan.get("route") or {}).get("aircraftId")
    )
    aircraft_data = {}
    aircraft_error = None
    if aircraft_id not in (None, ""):
        try:
            aircraft_data = apg_aircraft_get(bearer, int(aircraft_id))
        except Exception as e:
            current_app.logger.warning("APG aircraft/get failed for cargo summary: %s", e)
            aircraft_error = str(e)

    aircraft_mb = (
        aircraft_data.get("massAndBalance")
        or aircraft_data.get("mb")
        or {}
    )
    loaded_trim = _calculate_apg_loaded_trim(plan, aircraft_mb) if aircraft_mb else {"available": False, "reason": aircraft_error or "APG aircraft mass-and-balance data is unavailable"}
    if not limits:
        limits = aircraft_mb.get("limits") or {}
    else:
        merged_limits = dict(aircraft_mb.get("limits") or {})
        merged_limits.update({k: v for k, v in limits.items() if v not in (None, "", 0, "0")})
        limits = merged_limits
    if not bem:
        bem = aircraft_mb.get("bem") or {}
    if not units:
        units = aircraft_mb.get("units") or {}
    reserve = plan.get("reserveFuel") or {}
    fuel_summary = (ofp.get("fuelSummary") or {})
    fuel_totals = fuel_summary.get("totals") or {}
    fuel_legal = fuel_summary.get("legal") or {}
    route_main = ((ofp.get("routes") or {}).get("main") or {})
    route_waypoints = route_main.get("waypoints") or []
    runway_analysis = extract_runway_analysis(plan, ofp, runway_data)

    current_zfw = 0.0
    dow_mass = 0.0
    fixed_operational_mass = 0.0
    cargo_stations = []
    for st in loading:
        label = str(st.get("label") or "").strip()
        cl = st.get("customLoad") or {}
        mass = to_float(cl.get("mass"))
        current_zfw += mass
        low = label.lower()
        if low == "dow":
            dow_mass = mass
        if label and not low.startswith("passenger ") and ("cargo" in low or "hold" in low or "baggage" in low):
            cargo_stations.append({
                "label": label,
                "mass": mass,
                "pob_count": to_float(cl.get("pob_count")),
                "volume": to_float(cl.get("volume")),
            })
            continue
        if low in {"bem", "bew", "basic empty", "basic empty weight", "empty aircraft"}:
            continue
        if low.startswith("passenger ") or low in {"jumpseat", "observer"}:
            continue
        fixed_operational_mass += mass

    bow = to_float(bem.get("mass"))
    bow_label = str(bem.get("label") or "BEW")
    fuel_mass = to_float(mb.get("fuelMass"))
    taxi_fuel = to_float(fuel_legal.get("taxi"), to_float(reserve.get("taxiFuel")))
    landing_fuel = to_float(fuel_totals.get("landing"))
    current_tow = current_zfw + max(0.0, fuel_mass - taxi_fuel)
    current_ldw = current_zfw + max(0.0, landing_fuel)

    route_masses = []
    for wp in route_waypoints:
        m = to_float((wp or {}).get("mass"), default=None)
        if m is not None and m > 0:
            route_masses.append(m)

    if route_masses:
        # APG OFP route masses are the best source for operational TOW/LDW.
        # Do not back-calculate ZFW from the planning fuel figure here: that
        # figure can be stale or represent a different fuel stage.  The
        # station loads above are the authoritative APG ZFW.
        current_tow = route_masses[0]
        current_ldw = route_masses[-1]

    # Keep the fuel reference internally consistent with APG's published
    # masses.  This also makes the loader projection use the same take-off
    # and landing fuel as the APG loading certificate.
    takeoff_fuel_mass = max(0.0, current_tow - current_zfw)
    if current_tow > current_zfw:
        fuel_mass = takeoff_fuel_mass + taxi_fuel
    if current_ldw >= current_zfw:
        landing_fuel = current_ldw - current_zfw
    mzfw = to_float(limits.get("mzfm"))
    mtom = to_float(limits.get("mtom"))
    mldgm = to_float(limits.get("mldgm"))
    runway_tow_limit = to_float((runway_analysis.get("departure") or {}).get("max_weight"), default=None)
    runway_ldw_limit = to_float((runway_analysis.get("arrival") or {}).get("max_weight"), default=None)

    def build_metric(current, structural_limit, code, label, runway_limit=None):
        effective_limit = structural_limit
        source = "structural"
        if runway_limit and runway_limit > 0:
            if not effective_limit or runway_limit < effective_limit:
                effective_limit = runway_limit
                source = "runway"
        remaining = effective_limit - current if effective_limit and effective_limit > 0 else None
        percent = ((current / effective_limit) * 100.0) if effective_limit and effective_limit > 0 else None
        return {
            "code": code,
            "label": label,
            "current": current,
            "limit": effective_limit if effective_limit and effective_limit > 0 else None,
            "limit_source": source,
            "structural_limit": structural_limit if structural_limit and structural_limit > 0 else None,
            "runway_limit": runway_limit if runway_limit and runway_limit > 0 else None,
            "remaining": remaining,
            "percent_of_limit": percent,
        }

    return jsonify({
        "ok": True,
        "plan_id": plan_id,
        "units": {
            "mass": units.get("mass") or "kg",
            "length": units.get("length") or "",
        },
        "cargo_stations": cargo_stations,
        "loaded_trim": loaded_trim,
        "weights": {
            "dow": {
                "code": "DOW",
                "label": "Dry Operating Weight",
                "current": dow_mass if dow_mass > 0 else (bow + fixed_operational_mass),
                "limit": None,
                "remaining": None,
                "percent_of_limit": None,
            },
            "bow": {
                "code": "BOW",
                "label": f"{bow_label} basis",
                "current": bow,
                "limit": None,
                "remaining": None,
                "percent_of_limit": None,
            },
            "zfw": build_metric(current_zfw, mzfw, "ZFW", "Zero Fuel Weight"),
            "tow": build_metric(current_tow, mtom, "TOW", "Takeoff Weight", runway_tow_limit),
            "ldw": build_metric(current_ldw, mldgm, "LDW", "Landing Weight", runway_ldw_limit),
        },
        "runway_analysis": runway_analysis,
        "fuel": {
            "block": fuel_mass,
            "taxi": taxi_fuel,
            "landing": landing_fuel,
        },
        "fixed_operational_mass": fixed_operational_mass,
        "ofp_error": ofp_error,
        "runway_analysis_error": runway_error,
        "aircraft_error": aircraft_error,
        "aircraft_id": aircraft_id,
    })

@api_bp.post("/dcs/passenger_list")
def api_dcs_passenger_list():
    """
    Return raw passenger list for a single flight from Zenith DCS.

    Expects JSON:
      {
        "dep": "AKL",
        "date": "2025-11-19",
        "designator": "3C",
        "flight_number": "3C701"  # or "701"
      }
    """
    data = request.get_json(force=True) or {}
    dep = (data.get("dep") or "").strip().upper()
    date_str = (data.get("date") or "").strip()
    designator = (data.get("designator") or "").strip().upper()
    full_no = (data.get("flight_number") or "").strip().upper()

    if not (dep and date_str and full_no):
        return jsonify({"ok": False, "error": "Missing dep/date/flight_number"}), 400

    try:
        nz_day = date.fromisoformat(date_str)
    except ValueError:
        return jsonify({"ok": False, "error": "Bad date format (expected YYYY-MM-DD)"}), 400

    # Split numeric part for Zenith
    numeric = full_no
    if designator and full_no.startswith(designator):
        numeric = full_no[len(designator):]

    try:
        dcs = fetch_dcs_for_flight(
        dep,
        nz_day,
        designator,
        numeric,
        True,
    )
    except Exception as e:
        current_app.logger.exception("DCS passenger_list fetch failed")
        return jsonify({"ok": False, "error": f"DCS fetch failed: {e}"}), 502

    # Try to dig out the first flight + its passengers in a tolerant way
    passengers = []

    if isinstance(dcs, dict):
        flights = (
            dcs.get("Flights") or
            dcs.get("flights") or
            dcs.get("Data") or
            dcs.get("data") or
            []
        )
        if isinstance(flights, dict):
            # sometimes wrapped one level deeper
            flights = (
                flights.get("Flights") or flights.get("flights") or
                flights.get("Items")   or flights.get("items")   or
                []
            )

        if isinstance(flights, list) and flights:
            flight = flights[0]
            passengers = (
                flight.get("Passengers") or
                flight.get("passengers") or
                []
            )

    return jsonify({
        "ok": True,
        "passengers": passengers,
    })



@api_bp.post("/apg/reset_passengers")
def api_apg_reset_passengers():
    """
    Reset all 'Passenger ...' rows in an APG plan to 0 mass / 0 POB.
    Does NOT touch BEW, crew, baggage, cargo etc.

    Body:
    {
      "apg_plan_id": 4595491,
      "preview_only": true   # optional
    }
    """
    data = request.get_json(force=True) or {}

    plan_id = data.get("apg_plan_id") or data.get("plan_id")
    preview_only = bool(data.get("preview_only"))

    if not plan_id:
        return jsonify({"ok": False, "error": "Missing apg_plan_id"}), 400

    # 1) APG login
    try:
        auth = apg_login(APG_EMAIL, APG_PASSWORD)
        bearer = auth["authorization"]
    except Exception as e:
        current_app.logger.exception("APG login failed in api_apg_reset_passengers")
        return jsonify({"ok": False, "error": f"APG login failed: {e}"}), 502

    # 2) Call the existing updater with an EMPTY DCS flight:
    #    -> apply_dcs_passengers_to_apg_rows() will:
    #       - reset all 'Passenger ...' rows to 0
    #       - see no passengers, so it won't add anything back
    try:
        result = update_apg_plan_from_dcs_row(
            bearer=bearer,
            plan_id=int(plan_id),
            dcs_flight={"Passengers": []},
            preview_only=preview_only,
        )
    except Exception as e:
        current_app.logger.exception("APG reset passengers failed")
        return jsonify({"ok": False, "error": str(e)}), 500

    if preview_only:
        # update_apg_plan_from_dcs_row() returns {"payload": ..., "debug": ...}
        return jsonify({
            "ok": True,
            "mode": "preview",
            "payload": result.get("payload"),
            "debug": result.get("debug"),
        })

    # Non-preview: edit has been sent to APG
    return jsonify({
        "ok": True,
        "mode": "reset",
        "plan_id": int(plan_id),
        # if update_apg_plan_from_dcs_row returned raw APG response:
        "apg_response": result,
    })

@api_bp.post("/dcs/save_times")
def api_dcs_save_times():
    data = request.get_json(force=True) or {}

    # --- core fields from UI ---
    mode          = data.get("mode")            # "dep" or "arr"
    std_sched     = data.get("std_sched")       # ISO UTC from UI (optional)
    sta_sched     = data.get("sta_sched")       # ISO UTC from UI (optional)
    envision_id   = data.get("envision_flight_id")

    etd       = data.get("etd")        # HH:MM (NZ local)
    offblocks = data.get("offblocks")  # HH:MM (NZ local)
    airborne  = data.get("airborne")   # HH:MM (NZ local)

    eta       = data.get("eta")        # HH:MM (NZ local)
    landing   = data.get("landing")    # HH:MM (NZ local)
    onchocks  = data.get("onchocks")   # HH:MM (NZ local)

    # explicit local dates (YYYY-MM-DD) from UI
    dep_date  = data.get("dep_date")   # for departure times
    arr_date  = data.get("arr_date")   # for arrival times

    # NEW: delays payload from UI
    delays    = data.get("delays") or []

    current_app.logger.info("[DCS/TIMES] raw payload: %r", data)

    if not envision_id:
        return jsonify({"ok": False, "error": "Missing Envision flight ID"}), 400

    try:
        env_id_int = int(envision_id)
    except ValueError:
        return jsonify({"ok": False, "error": "Bad envision_flight_id"}), 400

    # 1) Envision auth
    try:
        env_auth = envision_authenticate()
        token = env_auth["token"]
    except Exception as exc:
        current_app.logger.exception("[DCS/TIMES] Envision auth failed")
        return jsonify({
            "ok": False,
            "error": f"Envision auth failed: {exc}",
        }), 502

    # 2) Get current flight so we can build a proper FlightUpdateRequest
    try:
        base = envision_get_flight_times(token, envision_id)
    except Exception as exc:
        current_app.logger.exception("[DCS/TIMES] Envision GET flight %s failed", envision_id)
        return jsonify({
            "ok": False,
            "error": f"Envision GET Flights/{envision_id} failed: {exc}",
        }), 502

    # 3) Start from Envision's own values
    update_body = {
        "id": int(base.get("id") or envision_id),
        "flightStatusId": base.get("flightStatusId") or 0,

        # DEPARTURE (we will NOT touch 'departureEstimate' in dep mode)
        "departureEstimate": base.get("departureEstimate"),
        "departureActual": base.get("departureActual"),
        "departureTakeOff": base.get("departureTakeOff"),

        # ARRIVAL (we will NOT touch 'arrivalEstimate' in arr mode unless we have ETA)
        "arrivalEstimate": base.get("arrivalEstimate"),
        "arrivalLanded": base.get("arrivalLanded"),
        "arrivalActual": base.get("arrivalActual"),

        "plannedFlightTime": base.get("plannedFlightTime") or 0,
        "calculatedTakeOffTime": base.get("calculatedTakeOffTime"),
    }

    # Anchor logic for combining date + HH:MM when UI dates not provided
    base_dep_sched = (
        std_sched
        or base.get("departureEstimate")
        or base.get("departureActual")
        or base.get("departureTakeOff")
    )
    base_arr_sched = (
        sta_sched
        or base.get("arrivalEstimate")
        or base.get("arrivalActual")
        or base.get("arrivalLanded")
    )

    current_app.logger.info(
        "[DCS/TIMES] using base_dep_sched=%r base_arr_sched=%r dep_date=%r arr_date=%r",
        base_dep_sched, base_arr_sched, dep_date, arr_date
    )

    if mode == "dep":
        if dep_date:
            dep_est = _local_date_hm_to_utc_iso(dep_date, etd)
            dep_act = _local_date_hm_to_utc_iso(dep_date, offblocks)
            dep_to  = _local_date_hm_to_utc_iso(dep_date, airborne)
        else:
            dep_est = _combine_date_and_hm(base_dep_sched, etd)
            dep_act = _combine_date_and_hm(base_dep_sched, offblocks)
            dep_to  = _combine_date_and_hm(base_dep_sched, airborne)

        if dep_est:
            update_body["departureEstimate"] = dep_est
        if dep_act:
            update_body["departureActual"] = dep_act
        if dep_to:
            update_body["departureTakeOff"] = dep_to

    elif mode == "arr":
        if arr_date:
            arr_lan = _local_date_hm_to_utc_iso(arr_date, landing)
            arr_act = _local_date_hm_to_utc_iso(arr_date, onchocks)
            arr_est = _local_date_hm_to_utc_iso(arr_date, eta)
        else:
            arr_lan = _combine_date_and_hm(base_arr_sched, landing)
            arr_act = _combine_date_and_hm(base_arr_sched, onchocks)
            arr_est = _combine_date_and_hm(base_arr_sched, eta)

        # If you **don’t** want ETA touched, comment this block out
        if arr_est:
            update_body["arrivalEstimate"] = arr_est

        if arr_lan:
            update_body["arrivalLanded"] = arr_lan
        if arr_act:
            update_body["arrivalActual"] = arr_act

    else:
        return jsonify({"ok": False, "error": f"Unknown mode {mode!r}"}), 400

    # Strip Nones so we only send populated fields
    update_body = {k: v for k, v in update_body.items() if v is not None}

    current_app.logger.info(
        "[DCS/TIMES] FlightUpdateRequest payload (final): %r",
        update_body
    )

    # 4) Send time update to Envision
    try:
        env_resp = envision_update_flight_times(token, envision_id, update_body)
    except requests.HTTPError as http_err:
        resp = http_err.response
        body = resp.text[:500] if resp is not None and resp.text else ""
        current_app.logger.error(
            "[ENVISION] Flights/%s update failed: HTTP %s, body=%s",
            envision_id,
            resp.status_code if resp is not None else "?",
            body,
        )
        return jsonify({
            "ok": False,
            "error": f"Envision HTTP {resp.status_code if resp is not None else '?'}",
            "body": body,
        }), 502
    except Exception as exc:
        current_app.logger.error(
            "[DCS/TIMES] Envision HTTP error for flight %s: %s",
            envision_id, exc
        )
        return jsonify({
            "ok": False,
            "error": str(exc),
            "body": "",
        }), 502

    # 5) NEW: push delays to Envision
    updated_delays = []
    try:
        if delays:
            current_app.logger.info(
                "api_dcs_save_times: sending %d delay(s) to Envision for flight %s",
                len(delays), env_id_int
            )
            updated_delays = envision_put_delays(token, env_id_int, delays)
    except Exception as e:
        current_app.logger.exception("Envision delay update failed in api_dcs_save_times")
        # keep same behaviour you’re seeing now: treat as fatal so UI shows error
        return jsonify({"ok": False, "error": f"Envision delay update failed: {e}"}), 502

    _clear_live_gantt_cache()

    # 6) Success response (times + delays)
    return jsonify({
        "ok": True,
        "envision_response": env_resp,
        "delays_sent": delays,
        "delays_result": updated_delays,
    }), 200


def _preserve_change_type_crew_positions(token: str, flight_id: int, new_type_id: int) -> tuple[list[dict], dict]:
    """
    Build crewPositions payload for ChangeType by retaining only crew that matches
    the crew setup for the target journey/type + current model/reg.
    """
    base = envision_get_flight_times(token, flight_id) or {}
    model_id = int(base.get("flightModelId") or 0)
    reg_id = int(base.get("flightRegistrationId") or 0)

    setups = envision_get_crew_position_setups(token)
    items = envision_get_crew_position_setup_items(token)
    existing_crew = envision_get_flight_crew(token, flight_id)

    matching = [
        s for s in (setups if isinstance(setups, list) else [])
        if int(s.get("journeyTypeId") or 0) == int(new_type_id)
        and int(s.get("modelId") or 0) == model_id
    ]
    exact_setup = next((s for s in matching if int(s.get("regId") or 0) == reg_id and reg_id > 0), None)
    fallback_setup = next((s for s in matching if int(s.get("regId") or 0) == 0), None)
    chosen_setup = exact_setup or fallback_setup

    def normalize_all_current():
        out = []
        for c in existing_crew if isinstance(existing_crew, list) else []:
            employee_id = c.get("employeeId")
            crew_position_id = c.get("crewPositionId") or c.get("positionId")
            if employee_id in (None, "") or crew_position_id in (None, ""):
                continue
            try:
                out.append({
                    "id": int(c.get("id") or 0),
                    "employeeId": int(employee_id),
                    "crewPositionId": int(crew_position_id),
                })
            except (TypeError, ValueError):
                continue
        return out

    if not chosen_setup:
        return normalize_all_current(), {
            "mode": "fallback_all",
            "modelId": model_id,
            "regId": reg_id,
            "newTypeId": int(new_type_id),
            "setupId": None,
        }

    setup_id = int(chosen_setup.get("id") or 0)
    setup_items = [
        i for i in (items if isinstance(items, list) else [])
        if int(i.get("crewPositionSetupId") or 0) == setup_id
    ]

    allowed_counts: dict[int, int] = {}
    for it in setup_items:
        try:
            pos_id = int(it.get("crewPositionId") or 0)
            cnt = int(it.get("crewCount") or 0)
        except (TypeError, ValueError):
            continue
        if pos_id <= 0 or cnt <= 0:
            continue
        allowed_counts[pos_id] = allowed_counts.get(pos_id, 0) + cnt

    used_counts: dict[int, int] = {}
    kept = []
    for c in existing_crew if isinstance(existing_crew, list) else []:
        employee_id = c.get("employeeId")
        crew_position_id = c.get("crewPositionId") or c.get("positionId")
        if employee_id in (None, "") or crew_position_id in (None, ""):
            continue
        try:
            pos_id = int(crew_position_id)
            emp_id = int(employee_id)
            row_id = int(c.get("id") or 0)
        except (TypeError, ValueError):
            continue

        max_for_pos = int(allowed_counts.get(pos_id, 0))
        if max_for_pos <= 0:
            continue
        if used_counts.get(pos_id, 0) >= max_for_pos:
            continue
        used_counts[pos_id] = used_counts.get(pos_id, 0) + 1
        kept.append({
            "id": row_id,
            "employeeId": emp_id,
            "crewPositionId": pos_id,
        })

    return kept, {
        "mode": "filtered_by_setup",
        "modelId": model_id,
        "regId": reg_id,
        "newTypeId": int(new_type_id),
        "setupId": setup_id,
        "allowedCounts": allowed_counts,
        "keptCount": len(kept),
        "existingCount": len(existing_crew if isinstance(existing_crew, list) else []),
    }


def _resolve_kmh_crew_setup_context(
    token: str,
    flight_type_id: int,
    model_id: int,
    reg_id: int,
) -> tuple[dict | None, dict | None]:
    """
    Return the best matching crew setup and its item list for the supplied flight context.
    KMH crew creation needs the same setup shape Envision uses for change-type flows.
    """
    setups = envision_get_crew_position_setups(token)
    items = envision_get_crew_position_setup_items(token)

    matching = [
        s for s in (setups if isinstance(setups, list) else [])
        if int(s.get("journeyTypeId") or 0) == int(flight_type_id)
        and int(s.get("modelId") or 0) == int(model_id)
    ]
    exact_setup = next((s for s in matching if int(s.get("regId") or 0) == reg_id and reg_id > 0), None)
    fallback_setup = next((s for s in matching if int(s.get("regId") or 0) == 0), None)
    chosen_setup = exact_setup or fallback_setup
    if not chosen_setup:
        return None, None

    setup_id = int(chosen_setup.get("id") or 0)
    if setup_id <= 0:
        return None, None

    setup_items = [
        i for i in (items if isinstance(items, list) else [])
        if int(i.get("crewPositionSetupId") or 0) == setup_id
    ]
    return chosen_setup, {
        "setupId": setup_id,
        "items": setup_items,
    }


def _find_kmh_setup_item_for_position(setup_context: dict | None, position_id: int) -> dict | None:
    if not setup_context:
        return None
    for item in setup_context.get("items") or []:
        try:
            if int(item.get("crewPositionId") or 0) == int(position_id):
                return item
        except (TypeError, ValueError):
            continue
    return None


@api_bp.post("/envision/flight_action")
def api_envision_flight_action():
    data = request.get_json(force=True) or {}
    action = str(data.get("action") or "").strip().lower()
    payload = data.get("payload") or {}
    if not isinstance(payload, dict):
        return jsonify({"ok": False, "error": "payload must be an object"}), 400

    flight_id_raw = data.get("flight_id") or payload.get("flightId") or payload.get("id")
    if flight_id_raw in (None, ""):
        return jsonify({"ok": False, "error": "Missing flight_id"}), 400
    try:
        flight_id = int(flight_id_raw)
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "Invalid flight_id"}), 400

    try:
        auth = envision_authenticate()
        token = auth["token"]
    except Exception as exc:
        current_app.logger.exception("api_envision_flight_action: Envision auth failed")
        return jsonify({"ok": False, "error": f"Envision auth failed: {exc}"}), 502

    try:
        if action == "update_flight":
            base = envision_get_flight_times(token, flight_id)
            update_body = {
                "id": int(base.get("id") or flight_id),
                "flightStatusId": payload.get("flightStatusId", base.get("flightStatusId") or 0),
                "departureEstimate": payload.get("departureEstimate", base.get("departureEstimate")),
                "departureActual": payload.get("departureActual", base.get("departureActual")),
                "departureTakeOff": payload.get("departureTakeOff", base.get("departureTakeOff")),
                "arrivalEstimate": payload.get("arrivalEstimate", base.get("arrivalEstimate")),
                "arrivalLanded": payload.get("arrivalLanded", base.get("arrivalLanded")),
                "arrivalActual": payload.get("arrivalActual", base.get("arrivalActual")),
                "plannedFlightTime": payload.get("plannedFlightTime", base.get("plannedFlightTime") or 0),
                "calculatedTakeOffTime": payload.get("calculatedTakeOffTime", base.get("calculatedTakeOffTime")),
            }
            result = envision_update_flight_times(token, flight_id, update_body)

        elif action == "change_registration":
            body = dict(payload)
            body["flightId"] = int(body.get("flightId") or flight_id)
            result = envision_change_registration(token, flight_id, body)

        elif action == "change_type":
            body = dict(payload)
            body["flightId"] = int(body.get("flightId") or flight_id)
            type_id = body.get("typeId") if body.get("typeId") not in (None, "") else body.get("type_id")
            if type_id in (None, ""):
                return jsonify({"ok": False, "error": "typeId is required for change_type"}), 400
            body["typeId"] = int(type_id)
            crew_positions = body.get("crewPositions")
            if isinstance(crew_positions, list) and crew_positions:
                body["crewPositions"] = crew_positions
            else:
                kept, crew_diag = _preserve_change_type_crew_positions(token, flight_id, int(type_id))
                body["crewPositions"] = kept
            result = envision_change_type(token, flight_id, body)
            if "crew_diag" in locals():
                if isinstance(result, dict):
                    result["crewFilter"] = crew_diag

        elif action == "cancel":
            body = dict(payload)
            body["flightId"] = int(body.get("flightId") or flight_id)
            result = envision_cancel_flight(token, flight_id, body)

        elif action == "divert":
            body = dict(payload)
            body["flightId"] = int(body.get("flightId") or flight_id)
            result = envision_divert_flight(token, flight_id, body)

        elif action == "delay_get":
            delay_id_raw = data.get("delay_id") or payload.get("id") or payload.get("delayId")
            if delay_id_raw in (None, ""):
                return jsonify({"ok": False, "error": "delay_id is required for delay_get"}), 400
            result = envision_get_delay(token, flight_id, int(delay_id_raw))

        elif action == "delay_put":
            delay_id_raw = data.get("delay_id") or payload.get("id") or payload.get("delayId")
            if delay_id_raw in (None, ""):
                return jsonify({"ok": False, "error": "delay_id is required for delay_put"}), 400
            body = dict(payload)
            body["id"] = int(body.get("id") or delay_id_raw)
            body["flightId"] = int(body.get("flightId") or flight_id)
            result = envision_put_delay(token, flight_id, int(delay_id_raw), body)

        elif action == "delay_post":
            delay_id_raw = data.get("delay_id") or payload.get("id") or payload.get("delayId")
            body = dict(payload)
            body["flightId"] = int(body.get("flightId") or flight_id)
            delay_id = int(delay_id_raw) if delay_id_raw not in (None, "") else None
            result = envision_post_delay(token, flight_id, body, delay_id=delay_id)

        else:
            return jsonify({"ok": False, "error": f"Unsupported action '{action}'"}), 400

    except requests.HTTPError as http_err:
        resp = http_err.response
        body = (resp.text or "")[:2000] if resp is not None else ""
        return jsonify({
            "ok": False,
            "error": f"Envision HTTP {resp.status_code if resp is not None else '?'}",
            "body": body,
        }), 502
    except Exception as exc:
        current_app.logger.exception("api_envision_flight_action failed action=%s flight_id=%s", action, flight_id)
        return jsonify({"ok": False, "error": str(exc)}), 500

    if action != "delay_get":
        _clear_live_gantt_cache()

    return jsonify({"ok": True, "action": action, "flight_id": flight_id, "result": result}), 200


def _combine_date_and_hm(base_iso: str | None, hm: str | None) -> str | None:
    """
    base_iso: scheduled time from Envision, e.g. '2025-11-20T17:45:00.000Z'
    hm: '06:45' (local HH:MM, NZ time)

    Returns RFC3339 UTC string or None.
    """
    if not base_iso or not hm:
        return None

    try:
        base_utc   = datetime.fromisoformat(base_iso.replace("Z", "+00:00"))
        base_local = base_utc.astimezone(NZ_TZ)

        h, m = map(int, hm.split(":", 1))
        dt_local = base_local.replace(hour=h, minute=m, second=0, microsecond=0)
        dt_utc   = dt_local.astimezone(UTC_TZ)
        return dt_utc.isoformat().replace("+00:00", "Z")
    except Exception:
        current_app.logger.exception(
            "_combine_date_and_hm failed for base_iso=%r hm=%r",
            base_iso, hm
        )
        return None

def _local_date_hm_to_utc_iso(local_date: str | None, hm: str | None) -> str | None:
    """
    Combine a local NZ date 'YYYY-MM-DD' and 'HH:MM' into a UTC ISO8601 string.
    Returns None if inputs are missing/bad.
    """
    if not local_date or not hm:
        return None
    try:
        d = date.fromisoformat(local_date)
        hour_str, minute_str = hm.split(":", 1)
        hour = int(hour_str)
        minute = int(minute_str)
    except Exception:
        return None

    dt_local = datetime(d.year, d.month, d.day, hour, minute, tzinfo=NZ_TZ)
    dt_utc = dt_local.astimezone(timezone.utc).replace(microsecond=0)
    # Keep a 'Z' suffix like Envision's example
    return dt_utc.isoformat().replace("+00:00", "Z")


def _parse_env_time_to_nz_local(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        text = str(value).strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(NZ_TZ)
    except Exception:
        return None


def _build_envision_flight_detail_payload(flight_id: int, raw: dict) -> dict:
    def as_local_iso(key: str):
      dt = _parse_env_time_to_nz_local(raw.get(key))
      return dt.isoformat() if dt else None

    def as_local_hm(key: str):
      dt = _parse_env_time_to_nz_local(raw.get(key))
      return dt.strftime("%H:%M") if dt else None

    return {
        "ok": True,
        "flight_id": flight_id,
        "flightStatusId": raw.get("flightStatusId"),
        "raw": raw,
        "local_iso": {
            "departureScheduled": as_local_iso("departureScheduled"),
            "departureEstimate": as_local_iso("departureEstimate"),
            "departureActual": as_local_iso("departureActual"),
            "departureTakeOff": as_local_iso("departureTakeOff"),
            "arrivalScheduled": as_local_iso("arrivalScheduled"),
            "arrivalEstimate": as_local_iso("arrivalEstimate"),
            "arrivalLanded": as_local_iso("arrivalLanded"),
            "arrivalActual": as_local_iso("arrivalActual"),
            "calculatedTakeOffTime": as_local_iso("calculatedTakeOffTime"),
        },
        "local_hm": {
            "departureScheduled": as_local_hm("departureScheduled"),
            "departureEstimate": as_local_hm("departureEstimate"),
            "departureActual": as_local_hm("departureActual"),
            "departureTakeOff": as_local_hm("departureTakeOff"),
            "arrivalScheduled": as_local_hm("arrivalScheduled"),
            "arrivalEstimate": as_local_hm("arrivalEstimate"),
            "arrivalLanded": as_local_hm("arrivalLanded"),
            "arrivalActual": as_local_hm("arrivalActual"),
            "calculatedTakeOffTime": as_local_hm("calculatedTakeOffTime"),
        },
    }

@api_bp.route("/dcs/manifest_preview", methods=["POST"])
def api_dcs_manifest_preview():
    data = request.get_json() or {}

    envision_flight_id = data.get("envision_flight_id")
    try:
        envision_flight_id = int(envision_flight_id) if envision_flight_id is not None else None
    except (TypeError, ValueError):
        envision_flight_id = None

    try:
        html, _flight_ctx = _build_manifest_html_and_ctx(
            dep=data.get("dep") or "",
            ades=data.get("ades") or "",
            date_str=data.get("date") or "",
            designator=data.get("designator") or "",
            raw_number=data.get("number") or data.get("flight_number") or "",
            reg=data.get("reg") or "",
            envision_flight_id=envision_flight_id,
            pax_override=data.get("pax_list") or [],
            status_mode=data.get("status_mode") or "boarded_flown",
        )
    except Exception as e:
        current_app.logger.exception("Manifest preview failed: %s", e)
        return jsonify({"ok": False, "error": str(e)}), 400

    return jsonify({"ok": True, "html": html})


def _build_manifest_html_and_ctx(
    dep: str,
    ades: str,
    date_str: str,
    designator: str,
    raw_number: str,
    reg: str,
    envision_flight_id: int | None,
    pax_override: list[dict] | None = None,
    status_mode: str = "boarded_flown",
) -> tuple[str, dict]:
    """
    Core logic to fetch DCS + Envision crew and render manifest.html.
    Returns (html, flight_ctx).
    """

    dep = (dep or "").upper()
    ades = (ades or "").upper()
    designator = (designator or "").upper()
    reg = reg or ""

    raw_number = (raw_number or "").strip().upper()
    status_mode = str(status_mode or "boarded_flown").strip().lower()
    if status_mode not in {"boarded_flown", "checked_in"}:
        status_mode = "boarded_flown"

    # Strip designator prefix if present (e.g. "3C702" → "702")
    if designator and raw_number.startswith(designator):
        number = raw_number[len(designator):]
    else:
        number = raw_number

    if not number:
        raise ValueError("Missing flight number for manifest build")

    def _pick_dcs_flight(rows: list[dict], expect_origin: str, expect_dest: str) -> dict | None:
        expect_origin = (expect_origin or "").upper()
        expect_dest = (expect_dest or "").upper()
        matched = None
        for row in rows or []:
            if (row.get("Origin") or "").upper() == expect_origin and (row.get("Destination") or "").upper() == expect_dest:
                matched = row
                break
        if matched is not None:
            if (matched.get("Passengers") or []):
                return matched
            # Through services can place pax on a longer-sector record.
            richest = max(rows or [], key=lambda r: len((r or {}).get("Passengers") or []), default=matched)
            if (richest or {}).get("Passengers"):
                return richest
            return matched
        return (rows or [None])[0]

    def _find_previous_manifest_sector() -> tuple[str | None, datetime | None]:
        full_no = f"{designator}{number}".replace(" ", "").upper()
        day = None
        try:
            day = date.fromisoformat(date_str) if date_str else None
        except Exception:
            day = None

        current_row = None
        if envision_flight_id is not None:
            current_row = SyncFlightLog.query.filter(
                SyncFlightLog.envision_flight_id == str(envision_flight_id)
            ).order_by(SyncFlightLog.eobt.desc()).first()

        base_q = SyncFlightLog.query.filter(
            SyncFlightLog.flight_no == full_no,
            SyncFlightLog.ades == dep,
        )
        if reg:
            base_q = base_q.filter(SyncFlightLog.reg == reg)
        if day is not None:
            base_q = base_q.filter(func.date(SyncFlightLog.eobt) == day)
        if current_row is not None and current_row.eobt is not None:
            base_q = base_q.filter(SyncFlightLog.eobt < current_row.eobt)

        prev_row = base_q.order_by(SyncFlightLog.eobt.desc()).first()
        if prev_row is None and day is not None:
            fallback_q = SyncFlightLog.query.filter(
                SyncFlightLog.flight_no == full_no,
                SyncFlightLog.ades == dep,
                func.date(SyncFlightLog.eobt) == day,
            )
            prev_row = fallback_q.order_by(SyncFlightLog.eobt.desc()).first()

        if prev_row is None:
            return None, None
        return (prev_row.adep or "").upper() or None, prev_row.eobt

    def _candidate_previous_manifest_sectors() -> list[tuple[str, datetime | None]]:
        full_no = f"{designator}{number}".replace(" ", "").upper()
        day = None
        try:
            day = date.fromisoformat(date_str) if date_str else None
        except Exception:
            day = None

        current_row = None
        if envision_flight_id is not None:
            current_row = SyncFlightLog.query.filter(
                SyncFlightLog.envision_flight_id == str(envision_flight_id)
            ).order_by(SyncFlightLog.eobt.desc()).first()

        q = SyncFlightLog.query.filter(
            SyncFlightLog.flight_no == full_no,
            SyncFlightLog.ades == dep,
        )
        if reg:
            q = q.filter(SyncFlightLog.reg == reg)
        if day is not None:
            q = q.filter(func.date(SyncFlightLog.eobt) == day)
        if current_row is not None and current_row.eobt is not None:
            q = q.filter(SyncFlightLog.eobt < current_row.eobt)

        rows = q.order_by(SyncFlightLog.eobt.desc()).all() or []
        out: list[tuple[str, datetime | None]] = []
        seen: set[str] = set()
        for row in rows:
            pdep = (row.adep or "").upper().strip()
            if not pdep or pdep == dep or pdep in seen:
                continue
            seen.add(pdep)
            out.append((pdep, row.eobt))
        return out

    def _manifest_pax_key(p: dict) -> str:
        return f"{p.get('pnr') or ''}|{p.get('seat') or ''}|{p.get('name') or ''}".upper()

    def _raw_pax_identity_keys(r: dict) -> list[str]:
        given = (r.get("GivenName") or "").strip().upper()
        surname = (r.get("Surname") or "").strip().upper()
        name_prefix = (r.get("NamePrefix") or "").strip().upper()
        name = " ".join(x for x in [name_prefix, given, surname] if x).strip()
        pnr = (r.get("BookingReferenceID") or "").strip().upper()
        seat = (r.get("Seat") or r.get("SeatNumber") or "").strip().upper()
        dob = (r.get("DateOfBirth") or "").strip().upper()

        keys: list[str] = []
        if pnr or name:
            keys.append(f"{pnr}|{seat}|{name}")
            keys.append(f"{pnr}|{name}")
        if name:
            keys.append(f"{seat}|{name}")
        if dob and name:
            keys.append(f"{name}|{dob}")
            keys.append(f"{seat}|{name}|{dob}")
        return [k for k in keys if k.strip("|")]

    def _manifest_identity_keys(p: dict) -> list[str]:
        name = (p.get("name") or "").strip().upper()
        pnr = (p.get("pnr") or "").strip().upper()
        seat = (p.get("seat") or "").strip().upper()
        dob = (p.get("dob") or "").strip().upper()

        keys: list[str] = []
        if pnr or name:
            keys.append(f"{pnr}|{seat}|{name}")
            keys.append(f"{pnr}|{name}")
        if name:
            keys.append(f"{seat}|{name}")
        if dob and name:
            keys.append(f"{name}|{dob}")
            keys.append(f"{seat}|{name}|{dob}")
        return [k for k in keys if k.strip("|")]

    def _manifest_passenger_status(r: dict) -> str:
        if not isinstance(r, dict):
            return ""
        if r.get("Flown") is True or r.get("flown") is True:
            return "FLOWN"
        if r.get("Boarded") is True or r.get("boarded") is True:
            return "BOARDED"
        if r.get("CheckedIn") is True or r.get("checkedIn") is True:
            return "CHECKED_IN"

        raw = (
            r.get("DCSStatus")
            or r.get("DcsStatus")
            or r.get("Status")
            or r.get("status")
            or r.get("BoardingStatus")
            or r.get("boardingStatus")
            or r.get("IataStatus")
            or r.get("StatusCode")
            or r.get("IataPaxStatus")
            or ""
        )
        s = str(raw).strip().upper()
        if not s:
            return ""
        if "FLOWN" in s or s in {"F", "FLW", "FLWN"}:
            return "FLOWN"
        if "BOARD" in s or s in {"BD", "BRD"}:
            return "BOARDED"
        if "CHECK" in s or s in {"CI", "CKI"}:
            return "CHECKED_IN"
        return ""

    def _is_manifest_carried_passenger(r: dict) -> bool:
        status = _manifest_passenger_status(r)
        return status == "CHECKED_IN" if status_mode == "checked_in" else status in {"BOARDED", "FLOWN"}

    def _is_jump_seat(seat: str | None) -> bool:
        normalized = re.sub(r"[\s/_-]+", "", str(seat or "").strip().upper())
        return normalized in {"JUMP", "JUMPSEAT", "JS", "0J", "0JS"}

    def _name_tokens_for_infant_match(value: str | None) -> set[str]:
        text = re.sub(r"[^A-Z0-9]+", " ", str(value or "").upper())
        tokens: set[str] = set()
        ignored = {"INF", "INFT", "INFANT", "MR", "MRS", "MS", "MISS", "MASTER", "MSTR"}
        for token in text.split():
            if len(token) <= 1 or token in ignored:
                continue
            tokens.add(token)
            if token.endswith("INF") and len(token) > 4:
                tokens.add(token[:-3])
        return tokens

    def _assign_infant_seats_from_parent_ssr(manifest_passengers: list[dict]) -> None:
        parents = [
            p for p in manifest_passengers
            if p.get("seat") and not p.get("is_infant") and "INFT" in str(p.get("ssrs") or "").upper()
        ]
        infants = [
            p for p in manifest_passengers
            if p.get("is_infant") and not str(p.get("seat") or "").strip()
        ]
        if not parents or not infants:
            return

        for infant in infants:
            infant_tokens = _name_tokens_for_infant_match(infant.get("name"))
            if not infant_tokens:
                continue
            for parent in parents:
                ssr_tokens = _name_tokens_for_infant_match(parent.get("ssrs"))
                # Require at least a given-name/surname style match. This avoids
                # assigning by shared family name alone.
                if len(infant_tokens.intersection(ssr_tokens)) >= 2:
                    infant["seat"] = parent.get("seat") or ""
                    infant["parent_seat"] = parent.get("seat") or ""
                    break

    def _infer_manifest_gender(r: dict) -> str:
        raw_gender = str(r.get("Gender") or "").strip().upper()
        if raw_gender.startswith("M"):
            return "M"
        if raw_gender.startswith("F"):
            return "F"

        title = str(
            r.get("NamePrefix")
            or r.get("Title")
            or r.get("Greeting")
            or ""
        ).strip().upper().replace(".", "")
        if title in {"MR", "MSTR", "MASTER"}:
            return "M"
        if title in {"MRS", "MS", "MISS", "MADAM"}:
            return "F"
        return ""

    def _build_manifest_passenger(r: dict, origin_code: str, dest_code: str, *, include_selected_jumpseat: bool = False) -> dict | None:
        status = _manifest_passenger_status(r)
        if not include_selected_jumpseat and not _is_manifest_carried_passenger(r):
            return None

        dob, dob_fmt = _parse_dcs_dob(r.get("DateOfBirth"))
        age = _calc_age(dob)

        raw_ptype = (r.get("PassengerType") or "").strip().upper()
        ptype  = normalise_pax_type(raw_ptype)
        gender = _infer_manifest_gender(r)
        ssrs   = r.get("Ssrs") or []

        has_um_code = any(
            (s.get("Code") or "").strip().upper().startswith("UM")
            for s in ssrs
        )
        has_um_text = any(
            "UMNR" in (s.get("FreeText") or "").strip().upper()
            for s in ssrs
        )
        is_um = raw_ptype in {"UM", "UMN", "UMNR"} or ptype == "UMNR" or has_um_code or has_um_text
        weight_key = "UMNR" if is_um else (ptype or "AD")

        standard_weight_kg = float(
            PAX_STD_WEIGHTS_KG.get(
                weight_key,
                PAX_STD_WEIGHTS_KG.get("AD", 0.0)
            )
        )
        try:
            passenger_weight_kg = float(r.get("PassengerWeight") or 0)
        except (TypeError, ValueError):
            passenger_weight_kg = 0.0
        pax_weight_kg = passenger_weight_kg if passenger_weight_kg > 0 else standard_weight_kg

        bag_weight = float(r.get("BaggageWeight") or 0.0)
        bag_pcs    = 1 if bag_weight > 0 else 0

        is_infant = ptype == "INF"
        is_child  = ptype == "CHD" or is_um
        is_adult  = not (is_infant or is_child)

        seat = r.get("Seat") or r.get("SeatNumber") or r.get("SeatNo") or ""

        return {
            "seat": seat,
            "name": " ".join(
                x for x in [
                    (r.get("NamePrefix") or "").strip(),
                    (r.get("GivenName") or "").strip(),
                    (r.get("Surname") or "").strip(),
                ] if x
            ),
            "dob": dob_fmt,
            "age": age,
            "pnr": r.get("BookingReferenceID") or "",
            "ssrs": _format_ssrs(ssrs),
            "origin": (r.get("__manifest_origin") or origin_code or dep).upper(),
            "dest": (r.get("__manifest_dest") or dest_code or ades).upper(),
            "ptype": ptype,
            "gender": gender,
            "pax_weight_kg": pax_weight_kg,
            "bags_pcs": bag_pcs,
            "bags_kg": bag_weight,
            "is_adult": is_adult,
            "is_child": is_child,
            "is_infant": is_infant,
            "is_um": is_um,
            "is_jump_seat": _is_jump_seat(seat),
            "status": status,
        }

    # 1) Fetch from DCS – we want full passenger list
    # First try with DCS-only status; if empty, fall back to full list.
    dcs_json = fetch_dcs_for_flight(
        dep_airport=dep,
        arr_airport=ades,
        flight_date=date_str,
        airline_designator=designator,
        flight_number=number,
        only_status=True,
    )

    flights = dcs_json.get("Flights") or []
    if flights:
        dcs_f = _pick_dcs_flight(flights, dep, ades)
        if not (dcs_f.get("Passengers") or []):
            # No pax with OnlyDCSStatus=True, retry with full list.
            dcs_json = fetch_dcs_for_flight(
                dep_airport=dep,
                arr_airport=ades,
                flight_date=date_str,
                airline_designator=designator,
                flight_number=number,
                only_status=False,
            )
            flights = dcs_json.get("Flights") or []
    # Keep building the manifest when Zenith has no flight record: a manually
    # entered jumpseat passenger must still be listed.
    dcs_f = (_pick_dcs_flight(flights, dep, ades) or flights[0]) if flights else {"Origin": dep, "Destination": ades, "Passengers": []}

    # 2) Build passenger list
    # If the UI already supplied a merged pax list (through-sectors included),
    # prefer that to keep manifest aligned with the Gantt card totals.
    raw_passengers = (pax_override or []) if isinstance(pax_override, list) and pax_override else (dcs_f.get("Passengers", []) or [])
    passengers: list[dict] = []
    filtered_out_booked = 0
    seen_manifest_keys: set[str] = set()
    manifest_identity_index: dict[str, int] = {}
    for r in raw_passengers:
        manifest_pax = _build_manifest_passenger(
            r,
            dep,
            ades,
        )
        if manifest_pax is None:
            filtered_out_booked += 1
            continue
        pax_key = _manifest_pax_key(manifest_pax)
        seen_manifest_keys.add(pax_key)
        manifest_identity_index.update({
            ident: len(passengers) for ident in _manifest_identity_keys(manifest_pax)
        })
        passengers.append(manifest_pax)

    if not (isinstance(pax_override, list) and pax_override):
        prev_dep, prev_eobt = _find_previous_manifest_sector()
        prev_candidates = _candidate_previous_manifest_sectors()
        if prev_dep and prev_dep != dep and not any(p == prev_dep for p, _ in prev_candidates):
            prev_candidates.insert(0, (prev_dep, prev_eobt))

        for cand_dep, cand_eobt in prev_candidates:
            if not cand_dep or cand_dep == dep:
                continue
            try:
                upstream_added = 0
                upstream_promoted = 0
                upstream_json = fetch_dcs_for_flight(
                    dep_airport=cand_dep,
                    arr_airport=ades,
                    flight_date=date_str,
                    airline_designator=designator,
                    flight_number=number,
                    only_status=True,
                )
                upstream_flights = upstream_json.get("Flights") or []
                upstream_f = _pick_dcs_flight(upstream_flights, cand_dep, ades)
                if upstream_f and not (upstream_f.get("Passengers") or []):
                    upstream_json = fetch_dcs_for_flight(
                        dep_airport=cand_dep,
                        arr_airport=ades,
                        flight_date=date_str,
                        airline_designator=designator,
                        flight_number=number,
                        only_status=False,
                    )
                    upstream_flights = upstream_json.get("Flights") or []
                    upstream_f = _pick_dcs_flight(upstream_flights, cand_dep, ades)

                for r in (upstream_f or {}).get("Passengers", []) or []:
                    manifest_pax = _build_manifest_passenger(
                        r,
                        upstream_f.get("Origin") or cand_dep,
                        upstream_f.get("Destination") or ades,
                    )
                    if manifest_pax is None:
                        continue
                    pax_key = _manifest_pax_key(manifest_pax)
                    matched_idx = next(
                        (manifest_identity_index.get(ident) for ident in _raw_pax_identity_keys(r) if ident in manifest_identity_index),
                        None,
                    )
                    if matched_idx is not None:
                        existing = passengers[matched_idx]
                        existing["origin"] = manifest_pax["origin"] or existing.get("origin") or dep
                        existing["dest"] = manifest_pax["dest"] or existing.get("dest") or ades
                        upstream_promoted += 1
                        continue
                    if pax_key in seen_manifest_keys:
                        continue
                    seen_manifest_keys.add(pax_key)
                    manifest_identity_index.update({
                        ident: len(passengers) for ident in _manifest_identity_keys(manifest_pax)
                    })
                    passengers.append(manifest_pax)
                    upstream_added += 1

                prior_leg_promoted = 0
                prior_leg_json = fetch_dcs_for_flight(
                    dep_airport=cand_dep,
                    arr_airport=dep,
                    flight_date=date_str,
                    airline_designator=designator,
                    flight_number=number,
                    only_status=True,
                )
                prior_leg_flights = prior_leg_json.get("Flights") or []
                prior_leg_f = _pick_dcs_flight(prior_leg_flights, cand_dep, dep)
                if prior_leg_f and not (prior_leg_f.get("Passengers") or []):
                    prior_leg_json = fetch_dcs_for_flight(
                        dep_airport=cand_dep,
                        arr_airport=dep,
                        flight_date=date_str,
                        airline_designator=designator,
                        flight_number=number,
                        only_status=False,
                    )
                    prior_leg_flights = prior_leg_json.get("Flights") or []
                    prior_leg_f = _pick_dcs_flight(prior_leg_flights, cand_dep, dep)

                for r in (prior_leg_f or {}).get("Passengers", []) or []:
                    manifest_pax = _build_manifest_passenger(
                        r,
                        cand_dep,
                        dep,
                    )
                    if manifest_pax is None:
                        continue
                    matched_idx = next(
                        (manifest_identity_index.get(ident) for ident in _raw_pax_identity_keys(r) if ident in manifest_identity_index),
                        None,
                    )
                    if matched_idx is None:
                        continue
                    existing = passengers[matched_idx]
                    if (existing.get("origin") or "").upper() != cand_dep.upper():
                        existing["origin"] = cand_dep
                        prior_leg_promoted += 1

                current_app.logger.info(
                    "Manifest through-pax merge: flight=%s%s date=%s current=%s-%s upstream=%s-%s prior_eobt=%s added=%s promoted=%s prior_leg_promoted=%s",
                    designator,
                    number,
                    date_str,
                    dep,
                    ades,
                    cand_dep,
                    ades,
                    cand_eobt,
                    upstream_added,
                    upstream_promoted,
                    prior_leg_promoted,
                )
            except Exception:
                current_app.logger.exception(
                    "Manifest through-pax merge failed for %s%s %s %s-%s via previous dep %s",
                    designator,
                    number,
                    date_str,
                    dep,
                    ades,
                    cand_dep,
                )

    jump_row = FlightCargoAllocation.query.filter_by(envision_flight_id=str(envision_flight_id)).first() if envision_flight_id is not None else None
    if jump_row and jump_row.jumpseat_occupied and jump_row.jumpseat_name:
        identity = load_identity(jump_row)
        if identity:
            matches = matching_indexes(raw_passengers, identity)
            if len(matches) != 1:
                raise ValueError("The selected jumpseat passenger could not be uniquely found in the manifest.")
            raw_selected = raw_passengers[matches[0]]
            selected = _build_manifest_passenger(raw_selected, dep, ades, include_selected_jumpseat=True)
            selected_matches = [p for p in passengers if str(p.get("name") or "").strip().upper() == selected["name"].strip().upper() and str(p.get("pnr") or "").strip().upper() == str(selected.get("pnr") or "").strip().upper()]
            if len(selected_matches) > 1:
                raise ValueError("The selected jumpseat passenger could not be uniquely matched in the manifest.")
            if selected_matches:
                selected_matches[0]["is_jump_seat"] = True
            else:
                selected["is_jump_seat"] = True
                selected["jumpseat_outside_filter"] = True
                passengers.append(selected)
        else:
            if any(" ".join(str(p.get("name") or "").upper().split()) == " ".join(jump_row.jumpseat_name.upper().split()) for p in passengers):
                raise ValueError("This passenger is already on the manifest. Select them from the passenger list instead.")
            cfg = db.session.get(AppConfig, 1)
            passengers.append({"seat": "JS", "name": jump_row.jumpseat_name, "pnr": "Manual", "origin": dep, "dest": ades, "pax_weight_kg": float(cfg.jumpseat_weight_kg if cfg and cfg.jumpseat_weight_kg else 86), "bags_kg": 0, "bags_pcs": 0, "is_adult": True, "is_child": False, "is_infant": False, "is_um": False, "is_jump_seat": True, "ssrs": "", "gender": ""})

    _assign_infant_seats_from_parent_ssr(passengers)
    passengers.sort(key=lambda p: _seat_sort_key(p["seat"]))
    status_counts: dict[str, int] = {}
    for rp in raw_passengers:
        sval = str(
            rp.get("Status")
            or rp.get("DCSStatus")
            or rp.get("DcsStatus")
            or ""
        ).strip() or "<blank>"
        status_counts[sval] = status_counts.get(sval, 0) + 1
    current_app.logger.info(
        "Manifest status filter: mode=%s raw=%s kept=%s filtered=%s statuses=%s flight=%s%s date=%s",
        status_mode,
        len(raw_passengers),
        len(passengers),
        filtered_out_booked,
        status_counts,
        designator,
        number,
        date_str,
    )

    # 3) Flight metadata for header
    flight_date_raw = dcs_f.get("FlightDate")
    _, flight_date_fmt = _parse_dcs_dob(flight_date_raw)

    flight_ctx = {
        "designator": designator,
        "number": number,
        "dep": dcs_f.get("Origin") or dep,
        "ades": dcs_f.get("Destination") or ades,
        # this date is what we'll use for the filename (local date)
        "date": flight_date_fmt or date_str,
        "reg": reg,
        "manifest_basis": ("Checked-in passengers" if status_mode == "checked_in" else "Boarded/flown passengers") + (" plus selected jumpseat passenger" if any(p.get("jumpseat_outside_filter") for p in passengers) else " only"),
    }

    # 4) Crew (optional)
    crew: list[dict] = []
    if envision_flight_id:
        try:
            crew = [member for member in (fetch_envision_crew_for_apg(envision_flight_id) or [])
                    if isinstance(member, dict) and str(member.get("name") or "").strip()]
        except Exception as e:
            current_app.logger.exception(
                "Manifest build: fetch_envision_crew_for_apg failed for flight_id=%s: %s",
                envision_flight_id, e
            )

    html = render_template(
        "manifest.html",
        flight=flight_ctx,
        passengers=passengers,
        crew=crew,
        generated_at=datetime.now(NZ_TZ).strftime("%d %b %Y, %I:%M %p %Z"),
    )
    return html, flight_ctx





@api_bp.get("/envision/flight_crew")
@api_bp.get("/api/envision/flight_crew")  # legacy path (kept for backward compatibility)
def api_envision_flight_crew():
    """
    Lightweight wrapper around fetch_envision_crew(envision_flight_id)
    so the Gantt / flight details modal can show crew.
    """
    flight_id = request.args.get("flight_id", type=int)
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400

    debug = request.args.get("debug") == "1"
    compact = request.args.get("compact") == "1"
    try:
        # Crew briefing only needs assigned crew. Skipping the available-employee
        # lists avoids an additional Envision request for every position on every
        # flight while preserving the crew data displayed on the briefing page.
        crew = fetch_envision_crew_for_apg(
            flight_id,
            include_available_employees=not compact,
        )
        payload = {"ok": True, "crew": crew}
        if debug:
            # Lightweight diagnostics: count + raw response from Envision
            env_auth = envision_authenticate()
            env_token = env_auth["token"]
            raw = envision_get_flight_crew(env_token, flight_id)
            payload["diag"] = {
                "raw_count": len(raw) if isinstance(raw, list) else None,
                "raw_type": type(raw).__name__,
                "raw_preview": raw[:5] if isinstance(raw, list) else raw,
            }
        # crew is already in the nice form:
        # { position, name, employee_id, is_operating }
        return jsonify(payload)
    except Exception as e:
        current_app.logger.exception(
            "flight_crew failed for Envision flight_id=%s", flight_id
        )
        return jsonify(ok=False, error=str(e)), 500


@api_bp.get("/envision/crew_member")
def api_envision_crew_member():
    """Resolve one supplementary crew member from their Envision crew code."""
    crew_code = str(request.args.get("crew_code") or "").strip().upper()
    if not crew_code:
        return jsonify(ok=False, error="Missing crew_code"), 400
    try:
        token = envision_authenticate()["token"]
        matches = envision_get_employees(token, employee_no=crew_code) or []
        employee = next((row for row in matches if str(row.get("employeeNo") or "").strip().upper() == crew_code), None)
        if not employee:
            return jsonify(ok=False, error=f"No active crew member was found for code {crew_code}"), 404
        return jsonify(ok=True, crew={
            "code": crew_code,
            "name": _display_employee_name(employee),
            "phone": str(employee.get("phone") or employee.get("mobilePhone") or employee.get("mobile") or "").strip(),
            "email": str(employee.get("email") or "").strip(),
        })
    except Exception as exc:
        current_app.logger.exception("Unable to look up crew code %s", crew_code)
        return jsonify(ok=False, error=str(exc)), 502


@api_bp.post("/envision/crew_briefing")
def api_envision_crew_briefing():
    """Return assigned crew only for flights operated by one crew member."""
    data = request.get_json(silent=True) or {}
    crew_code = str(data.get("crew_code") or "").strip().upper()
    raw_flight_ids = data.get("flight_ids") or []
    if not crew_code:
        return jsonify(ok=False, error="Missing crew_code"), 400

    # A crew member may hide their own roster from crew-code searches. This
    # restriction applies only to finding their flight list: their name remains
    # in the operating-crew data shown when another crew member opens a flight.
    from .views import _current_apg_user
    requester = _current_apg_user()
    private_user = AppUser.query.filter(
        AppUser.crew_briefing_private.is_(True),
        (db.func.upper(AppUser.envision_crew_code) == crew_code)
        | (db.func.upper(AppUser.envision_username) == crew_code),
    ).first()
    if private_user and (not requester or private_user.id != requester.id):
        return jsonify(ok=True, matches=[], private=True)

    flight_ids: list[int] = []
    seen: set[int] = set()
    for value in raw_flight_ids:
        try:
            flight_id = int(value)
        except (TypeError, ValueError):
            continue
        if flight_id > 0 and flight_id not in seen:
            seen.add(flight_id)
            flight_ids.append(flight_id)
    if not flight_ids:
        return jsonify(ok=True, matches=[])

    try:
        token = envision_authenticate()["token"]
        employees = envision_get_employees(token, employee_no=crew_code) or []
        employee_ids = {
            int(row.get("id"))
            for row in employees
            if row.get("id") not in (None, "")
            and str(row.get("employeeNo") or "").strip().upper() == crew_code
        }
        if not employee_ids:
            return jsonify(ok=True, matches=[])

        # Existing accounts created before ``envision_crew_code`` was stored
        # may have a username that differs from their EMP code. The employee
        # ID is the authoritative final match for those accounts.
        if not private_user:
            private_user = AppUser.query.filter(
                AppUser.crew_briefing_private.is_(True),
                AppUser.envision_employee_id.in_([str(employee_id) for employee_id in employee_ids]),
            ).first()
        if private_user and (not requester or private_user.id != requester.id):
            return jsonify(ok=True, matches=[], private=True)

        ttl = max(15, int(current_app.config.get("CREW_BRIEFING_ASSIGNMENT_CACHE_TTL", 120)))
        now = _time.time()
        crew_by_flight: dict[int, list[dict]] = {}
        missing: list[int] = []
        for flight_id in flight_ids:
            cached = _CREW_BRIEFING_RAW_CACHE.get(flight_id)
            if cached and now - float(cached.get("ts") or 0) <= ttl:
                crew_by_flight[flight_id] = cached.get("crew") or []
            else:
                missing.append(flight_id)

        if missing:
            workers = min(len(missing), max(1, int(current_app.config.get("CREW_BRIEFING_MAX_WORKERS", 12))))
            with ThreadPoolExecutor(max_workers=workers) as executor:
                future_map = {
                    executor.submit(envision_get_flight_crew, token, flight_id): flight_id
                    for flight_id in missing
                }
                for future in as_completed(future_map):
                    flight_id = future_map[future]
                    try:
                        raw_crew = future.result() or []
                    except Exception as exc:
                        current_app.logger.warning(
                            "Crew briefing assignment lookup failed for flight %s: %s",
                            flight_id,
                            exc,
                        )
                        raw_crew = []
                    crew_by_flight[flight_id] = raw_crew
                    _CREW_BRIEFING_RAW_CACHE[flight_id] = {"ts": _time.time(), "crew": raw_crew}

        matching_ids = [
            flight_id
            for flight_id in flight_ids
            if any(
                int(row.get("employeeId") or 0) in employee_ids
                and bool(row.get("isOperating", True))
                for row in crew_by_flight.get(flight_id, [])
            )
        ]

        matches: list[dict] = []
        if matching_ids:
            workers = min(len(matching_ids), 6)
            with ThreadPoolExecutor(max_workers=workers) as executor:
                future_map = {
                    executor.submit(fetch_envision_crew_for_apg, flight_id, False): flight_id
                    for flight_id in matching_ids
                }
                for future in as_completed(future_map):
                    flight_id = future_map[future]
                    try:
                        crew = future.result() or []
                    except Exception as exc:
                        current_app.logger.warning(
                            "Crew briefing detail lookup failed for flight %s: %s",
                            flight_id,
                            exc,
                        )
                        crew = []
                    matches.append({"flight_id": flight_id, "crew": crew})

        order = {flight_id: index for index, flight_id in enumerate(flight_ids)}
        matches.sort(key=lambda row: order.get(row["flight_id"], len(order)))
        return jsonify(ok=True, matches=matches)
    except Exception as exc:
        current_app.logger.exception("Crew briefing lookup failed for crew code %s", crew_code)
        return jsonify(ok=False, error=str(exc)), 502


@api_bp.get("/envision/flight_crew_raw")
@api_bp.get("/api/envision/flight_crew_raw")  # legacy path
def api_envision_flight_crew_raw():
    """
    Debug: return the raw Envision /Flights/{id}/Crew payload for a single flight.
    """
    flight_id = request.args.get("flight_id", type=int)
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400

    try:
        auth = envision_authenticate()
        token = auth["token"]
        raw = envision_get_flight_crew(token, flight_id)
        return jsonify(ok=True, flight_id=flight_id, raw=raw)
    except Exception as e:
        current_app.logger.exception(
            "flight_crew_raw failed for Envision flight_id=%s", flight_id
        )
        return jsonify(ok=False, error=str(e)), 500


@api_bp.post("/envision/flight_crew_pilot_flying")
@api_bp.post("/api/envision/flight_crew_pilot_flying")  # legacy path
def api_envision_flight_crew_pilot_flying():
    data = request.get_json(force=True) or {}
    flight_id = data.get("flight_id")
    crew_id = data.get("crew_id")
    if flight_id in (None, "") or crew_id in (None, ""):
        return jsonify(ok=False, error="flight_id and crew_id are required"), 400

    try:
        flight_id = int(flight_id)
        crew_id = int(crew_id)
    except (TypeError, ValueError):
        return jsonify(ok=False, error="flight_id and crew_id must be integers"), 400

    try:
        auth = envision_authenticate()
        token = auth["token"]
        crew_rows = envision_get_flight_crew(token, flight_id) or []
        _pic_pos_ids, pilot_pos_ids = build_pic_pilot_position_sets(token)

        target = next((row for row in crew_rows if int(row.get("id") or 0) == crew_id), None)
        if not target:
            return jsonify(ok=False, error="Crew row not found on this flight"), 404

        target_pos_id = int(target.get("crewPositionId") or target.get("positionId") or 0)
        if target_pos_id not in pilot_pos_ids:
            return jsonify(ok=False, error="Selected crew member is not in a pilot position"), 400

        changed = []
        for row in crew_rows:
            row_id = int(row.get("id") or 0)
            pos_id = int(row.get("crewPositionId") or row.get("positionId") or 0)
            if row_id <= 0 or pos_id not in pilot_pos_ids:
                continue
            should_be_pf = row_id == crew_id
            currently_pf = bool(row.get("isPilotFlying"))
            if should_be_pf == currently_pf:
                continue
            envision_set_flight_crew_pilot_flying(token, flight_id, row_id, should_be_pf)
            changed.append({"crew_id": row_id, "is_pilot_flying": should_be_pf})

        fresh = fetch_envision_crew_for_apg(flight_id)
        return jsonify(ok=True, flight_id=flight_id, crew_id=crew_id, changed=changed, crew=fresh)
    except Exception as e:
        current_app.logger.exception(
            "flight_crew_pilot_flying failed for Envision flight_id=%s crew_id=%s",
            flight_id,
            crew_id,
        )
        return jsonify(ok=False, error=str(e)), 502


@api_bp.get("/envision/line_registrations")
@api_bp.get("/api/envision/line_registrations")  # legacy path
def api_envision_line_registrations():
    """
    Proxy Envision GET /v1/Lines/Registrations for frontend dropdowns.
    """
    try:
        auth = envision_authenticate()
        token = auth["token"]
        items = envision_get_line_registrations(token)
        return jsonify(ok=True, items=items)
    except Exception as e:
        current_app.logger.exception("line_registrations failed")
        return jsonify(ok=False, error=str(e)), 502


@api_bp.get("/envision/flight_notes")
@api_bp.get("/api/envision/flight_notes")  # legacy path
def api_envision_flight_notes():
    flight_id = request.args.get("flight_id", type=int)
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400
    crew_view = str(request.args.get("crew_view") or "").strip().lower() in {"1", "true", "yes", "on"}
    try:
        auth = envision_authenticate()
        token = auth["token"]
        notes = envision_get_flight_notes(token, flight_id, crew_view=crew_view)
        return jsonify(ok=True, notes=notes)
    except Exception as e:
        current_app.logger.exception("flight_notes failed")
        return jsonify(ok=False, error=str(e)), 502


@api_bp.post("/envision/flight_notes_upsert")
@api_bp.post("/api/envision/flight_notes_upsert")  # legacy path
def api_envision_flight_notes_upsert():
    data = request.get_json(force=True) or {}
    flight_id = data.get("flight_id")
    note_id = data.get("note_id")
    note_type_id = data.get("note_type_id")
    text = data.get("text")
    is_important = bool(data.get("is_important", False))

    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400
    try:
        flight_id = int(flight_id)
    except Exception:
        return jsonify(ok=False, error="Invalid flight_id"), 400

    text = (str(text or "")).strip()
    if text == "":
        return jsonify(ok=False, error="text is required"), 400

    try:
        auth = envision_authenticate()
        token = auth["token"]
        if note_id not in (None, ""):
            note_id = int(note_id)
            if note_type_id in (None, ""):
                notes = envision_get_flight_notes(token, flight_id, crew_view=False)
                found = next((n for n in notes if int(n.get("id") or 0) == note_id), None)
                note_type_id = int(found.get("noteTypeId")) if found and found.get("noteTypeId") is not None else int(os.getenv("ENVISION_DEFAULT_NOTE_TYPE_ID", "1"))
            payload = {
                "id": note_id,
                "flightId": flight_id,
                "noteTypeId": int(note_type_id),
                "text": text,
                "isImportant": is_important,
            }
            result = envision_put_flight_note(token, flight_id, note_id, payload)
            return jsonify(ok=True, mode="put", note=result, sent=payload)
        else:
            note_type_id = int(note_type_id) if note_type_id not in (None, "") else int(os.getenv("ENVISION_DEFAULT_NOTE_TYPE_ID", "1"))
            payload = {
                "flightId": flight_id,
                "noteTypeId": note_type_id,
                "text": text,
                "isImportant": is_important,
            }
            result = envision_post_flight_note(token, flight_id, payload)
            return jsonify(ok=True, mode="post", note=result, sent=payload)
    except Exception as e:
        current_app.logger.exception("flight_notes_upsert failed")
        return jsonify(ok=False, error=str(e)), 502


@api_bp.get("/envision/flight_types")
@api_bp.get("/api/envision/flight_types")  # legacy path
def api_envision_flight_types():
    """
    Proxy Envision GET /v1/Flights/Types.
    """
    try:
        auth = envision_authenticate()
        token = auth["token"]
        items = envision_get_flight_types(token)
        return jsonify(ok=True, items=items)
    except Exception as e:
        current_app.logger.exception("flight_types failed")
        return jsonify(ok=False, error=str(e)), 502


@api_bp.get("/envision/flight_raw")
@api_bp.get("/api/envision/flight_raw")  # legacy path
def api_envision_flight_raw():
    """
    Debug: return the raw Envision /Flights/{id} payload for a single flight.
    """
    flight_id = request.args.get("flight_id", type=int)
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400

    try:
        auth = envision_authenticate()
        token = auth["token"]
        raw = envision_get_flight_times(token, flight_id)
        return jsonify(ok=True, flight_id=flight_id, raw=raw)
    except Exception as e:
        current_app.logger.exception(
            "flight_raw failed for Envision flight_id=%s", flight_id
        )
        return jsonify(ok=False, error=str(e)), 500


@api_bp.get("/envision/flight_detail")
@api_bp.get("/api/envision/flight_detail")  # legacy path
def api_envision_flight_detail():
    flight_id = request.args.get("flight_id", type=int)
    if not flight_id:
        return jsonify(ok=False, error="Missing flight_id"), 400

    try:
        auth = envision_authenticate()
        token = auth["token"]
        raw = envision_get_flight_times(token, flight_id)
        return jsonify(_build_envision_flight_detail_payload(flight_id, raw))
    except Exception as e:
        current_app.logger.exception(
            "flight_detail failed for Envision flight_id=%s", flight_id
        )
        return jsonify(ok=False, error=str(e)), 500


@api_bp.get("/envision/flights_raw")
@api_bp.get("/api/envision/flights_raw")  # legacy path
def api_envision_flights_raw():
    """
    Debug: return the raw Envision /Flights payload for a date window.
    Only dateFrom/dateTo are passed through (no offset/limit).
    """
    date_from = request.args.get("dateFrom") or request.args.get("date_from")
    date_to = request.args.get("dateTo") or request.args.get("date_to")
    if not date_from or not date_to:
        return jsonify(ok=False, error="Missing dateFrom or dateTo"), 400

    try:
        auth = envision_authenticate()
        token = auth["token"]
        headers = {"Authorization": f"Bearer {token}"}
        params = {"dateFrom": date_from, "dateTo": date_to}
        url = f"{get_envision_environment().get('base', ENVISION_BASE)}/Flights"
        r = requests.get(url, headers=headers, params=params, timeout=60)
        r.raise_for_status()
        raw = r.json()
        return jsonify(ok=True, dateFrom=date_from, dateTo=date_to, raw=raw)
    except Exception as e:
        current_app.logger.exception(
            "flights_raw failed for Envision dateFrom=%s dateTo=%s", date_from, date_to
        )
        return jsonify(ok=False, error=str(e)), 500


@api_bp.get("/envision/otp-flights")
@api_bp.get("/envision/otp-flights-live")
def api_envision_otp_flights():
    """
    Power BI-ready Envision OTP flight export.

    Power BI URL format:
      /api/envision/otp-flights?pageSize=500
      /api/envision/otp-flights-live?dateFrom=2026-06-01&dateTo=2026-06-07
      Defaults to dateFrom=2022-01-01 and dateTo=2035-12-31.
      otp-flights-live defaults to includeDetails=0 for a faster live response.
      otp-flights-live defaults to chunkDays=1 so Envision is queried one day at a time.
    """
    try:
        is_live = request.path.rstrip("/").endswith("/otp-flights-live")
        date_from, date_to = validate_date_range(
            request.args.get("dateFrom") or request.args.get("date_from") or DEFAULT_OTP_DATE_FROM,
            request.args.get("dateTo") or request.args.get("date_to") or DEFAULT_OTP_DATE_TO,
        )
        page_size = parse_page_size(request.args.get("pageSize") or request.args.get("limit"))
        chunk_days = parse_chunk_days(
            request.args.get("chunkDays") or request.args.get("chunk_days"),
            default=1 if is_live else 31,
        )
        include_details_raw = request.args.get("includeDetails") or request.args.get("include_details")
        if include_details_raw is None:
            include_details = not is_live
        else:
            include_details = str(include_details_raw).strip().lower() in {"1", "true", "yes", "on"}
    except EnvisionDateError as exc:
        return jsonify(ok=False, error=str(exc)), 400

    try:
        client = build_envision_otp_client(current_app.config, current_app.logger)
        rows = client.fetch_otp_flights(
            date_from,
            date_to,
            page_size=page_size,
            include_details=include_details,
            chunk_days=chunk_days,
        )
        return jsonify(rows)
    except EnvisionAuthError as exc:
        current_app.logger.exception("otp-flights Envision authentication failed")
        return jsonify(ok=False, error=str(exc)), 502
    except EnvisionFlightsFetchError as exc:
        current_app.logger.exception("otp-flights Envision flights fetch failed")
        return jsonify(ok=False, error=str(exc)), 502
    except Exception as exc:
        current_app.logger.exception("otp-flights failed")
        return jsonify(ok=False, error=str(exc)), 500


@api_bp.get("/envision/otp-flights-cached")
def api_envision_otp_flights_cached():
    """
    Fast Power BI endpoint backed by the local OTP flight cache. Requires an
    active administrator-managed X-API-Key.

    Power BI URL format:
      /api/envision/otp-flights-cached?dateFrom=2022-01-01&dateTo=2035-12-31
    """
    try:
        date_from, date_to = validate_date_range(
            request.args.get("dateFrom") or request.args.get("date_from") or DEFAULT_OTP_DATE_FROM,
            request.args.get("dateTo") or request.args.get("date_to") or DEFAULT_OTP_DATE_TO,
        )
        start = parse_otp_cache_date(date_from, DEFAULT_OTP_DATE_FROM)
        end = parse_otp_cache_date(date_to, DEFAULT_OTP_DATE_TO)
    except (EnvisionDateError, ValueError) as exc:
        return jsonify(ok=False, error=str(exc)), 400

    try:
        return jsonify(get_cached_otp_rows(start, end))
    except Exception as exc:
        current_app.logger.exception("otp-flights-cached failed")
        return jsonify(ok=False, error=str(exc)), 500


@api_bp.post("/envision/otp-flights-cache/refresh")
def api_envision_otp_flights_cache_refresh():
    """
    Refresh a date window into the local OTP flight cache.

    Use this in small windows, e.g. one day/week/month. For full historical
    backfill, run a server-side script/job rather than Power BI.
    """
    try:
        date_from, date_to = validate_date_range(
            request.args.get("dateFrom") or request.args.get("date_from"),
            request.args.get("dateTo") or request.args.get("date_to"),
        )
        page_size = parse_page_size(request.args.get("pageSize") or request.args.get("limit"))
        chunk_days = parse_chunk_days(
            request.args.get("chunkDays") or request.args.get("chunk_days"),
            default=1,
        )
        include_details = str(
            request.args.get("includeDetails") or request.args.get("include_details") or ""
        ).strip().lower() in {"1", "true", "yes", "on"}
    except EnvisionDateError as exc:
        return jsonify(ok=False, error=str(exc)), 400

    try:
        client = build_envision_otp_client(current_app.config, current_app.logger)
        rows = client.fetch_cached_otp_flights(
            date_from,
            date_to,
            page_size=page_size,
            include_details=include_details,
            history_lookup=otp_assignment_history,
            chunk_days=chunk_days,
        )
        result = upsert_otp_cache_rows(rows, withheld_ids=client.unresolved_ids)
        return jsonify(ok=True, dateFrom=date_from, dateTo=date_to, count=len(rows), **result)
    except EnvisionAuthError as exc:
        current_app.logger.exception("otp-flights cache refresh Envision authentication failed")
        return jsonify(ok=False, error=str(exc)), 502
    except EnvisionFlightsFetchError as exc:
        current_app.logger.exception("otp-flights cache refresh Envision fetch failed")
        return jsonify(ok=False, error=str(exc)), 502
    except Exception as exc:
        current_app.logger.exception("otp-flights cache refresh failed")
        return jsonify(ok=False, error=str(exc)), 500


@api_bp.get("/envision/defects_powerbi")
@api_bp.get("/api/envision/defects_powerbi")  # legacy path
def api_envision_defects_powerbi():
    """
    Return Envision defects as a JSON array for PowerBI. Requires an active
    administrator-managed X-API-Key.

    Query params:
      defectStatusId / defect_status_id: optional; if omitted all statuses are fetched.
      deltaDateTimeUtc / delta_datetime_utc: optional Envision delta filter.
      activeAircraftOnly / active_aircraft_only: optional; when true filters to ACTIVE registrations.
      wrapped=1: return metadata plus rows instead of the default flat array.
    """
    defect_status_id = request.args.get("defectStatusId") or request.args.get("defect_status_id")
    delta_datetime_utc = request.args.get("deltaDateTimeUtc") or request.args.get("delta_datetime_utc")
    active_aircraft_only = str(
        request.args.get("activeAircraftOnly") or request.args.get("active_aircraft_only") or ""
    ).strip().lower() in {"1", "true", "yes", "on"}
    wrapped = str(request.args.get("wrapped") or "").strip().lower() in {"1", "true", "yes", "on"}
    if defect_status_id not in (None, ""):
        try:
            defect_status_id = str(int(defect_status_id))
        except (TypeError, ValueError):
            return jsonify(ok=False, error="defectStatusId must be an integer"), 400

    try:
        auth = envision_authenticate()
        token = auth["token"]
        defects, statuses = envision_get_defects_for_powerbi(
            token,
            defect_status_id=defect_status_id,
            delta_datetime_utc=delta_datetime_utc,
            active_aircraft_only=active_aircraft_only,
        )
        if wrapped:
            return jsonify(
                ok=True,
                count=len(defects),
                defectStatusId=defect_status_id,
                deltaDateTimeUtc=delta_datetime_utc,
                activeAircraftOnly=active_aircraft_only,
                statuses=statuses,
                defects=defects,
            )
        return jsonify(defects)
    except Exception as e:
        current_app.logger.exception("defects_powerbi failed")
        return jsonify(ok=False, error=str(e)), 502


def _get_manifest_crew(
    designator: str,
    number: str,
    dep: str,
    ades: str,
    date_str: str | None,
    reg: str | None = None,
) -> list[dict]:
    """
    Look up the most relevant SyncFlightLog row and return a normalised
    crew list for the manifest template.

    Each returned item:
      { "position": "CPT", "name": "SMITH JOHN", "employee_id": "12345" }
    """

    full_no = f"{designator}{number}".replace(" ", "").upper()
    dep = (dep or "").upper()
    ades = (ades or "").upper()
    reg = (reg or "").upper() if reg else None

    day = None
    if date_str:
        try:
            day = date.fromisoformat(date_str)
        except Exception:
            current_app.logger.warning("manifest: bad date_str %r for crew lookup", date_str)

    base_q = SyncFlightLog.query.filter(
        SyncFlightLog.flight_no == full_no
    )

    # ---------- 1) strict: flight_no + adep + ades + reg + date ----------
    strict_q = base_q.filter(
        SyncFlightLog.adep == dep,
        SyncFlightLog.ades == ades,
    )

    if reg:
        strict_q = strict_q.filter(SyncFlightLog.reg == reg)

    if day is not None:
        strict_q = strict_q.filter(func.date(SyncFlightLog.eobt) == day)

    row = strict_q.order_by(SyncFlightLog.eobt.desc()).first()

    # ---------- 2) fallback: flight_no + date ----------
    if not row and day is not None:
        fallback_q = base_q.filter(func.date(SyncFlightLog.eobt) == day)
        row = fallback_q.order_by(SyncFlightLog.eobt.desc()).first()

    # ---------- 3) fallback: latest by flight_no ----------
    if not row:
        row = base_q.order_by(SyncFlightLog.eobt.desc()).first()

    if not row:
        current_app.logger.info(
            "manifest: no SyncFlightLog match for %s %s %s %s (reg=%s)",
            full_no, dep, ades, date_str, reg
        )
        return []

    crew: list[dict] = []

    # Flight deck
    if row.pic_name:
        crew.append({
            "position": "CPT",
            "name": row.pic_name,
            "employee_id": row.pic_empno or "",
        })
    if row.fo_name:
        crew.append({
            "position": "FO",
            "name": row.fo_name,
            "employee_id": row.fo_empno or "",
        })

    # Cabin crew – comma-separated lists
    if row.cc_names:
        names = [n.strip() for n in (row.cc_names or "").split(",") if n.strip()]
        empnos = [e.strip() for e in (row.cc_empnos or "").split(",")] if row.cc_empnos else []

        for idx, name in enumerate(names):
            empno = empnos[idx] if idx < len(empnos) else ""
            crew.append({
                "position": f"CC{idx+1}",
                "name": name,
                "employee_id": empno,
            })

    return crew
