import argparse
import json
import os
from datetime import date, timedelta

from flask import Flask

from app import db
from app.config import Config
from app.models import EnvisionOtpFlightCache
from app.envision_otp_client import build_envision_otp_client
from app.otp_cache import infer_otp_flight_date, merge_otp_row, otp_assignment_history, stale_confirmations, upsert_otp_cache_rows


def _parse_date(value: str) -> date:
    return date.fromisoformat(value)


def _windows(start: date, end: date, window_days: int):
    cursor = start
    while cursor <= end:
        window_end = min(cursor + timedelta(days=window_days - 1), end)
        yield cursor.isoformat(), window_end.isoformat()
        cursor = window_end + timedelta(days=1)


def _cache_app():
    # Do not start the application scheduler or run its startup hooks.
    app = Flask("app")
    app.config.from_object(Config)
    if os.environ.get("APP_SETTINGS"):
        app.config.from_envvar("APP_SETTINGS")
    if not app.config.get("SQLALCHEMY_DATABASE_URI"):
        raise RuntimeError("Explicit cache database configuration required.")
    db.init_app(app)
    return app


def reconcile(rows, start, end, *, apply=False, enrich_new=None, withheld_ids=()):
    """Only patch reporting fields on existing IDs. Never delete cache-only IDs."""
    cached = {item.envision_flight_id: item for item in EnvisionOtpFlightCache.query.filter(
        EnvisionOtpFlightCache.flight_date.between(start, end)
    )}
    incoming = {str(row.get("id") or "").strip(): row for row in rows}
    if "" in incoming or len(incoming) != len(rows):
        raise ValueError("Missing or duplicate source ID.")
    pending = []
    new = []
    for key, row in incoming.items():
        if not infer_otp_flight_date(row):
            raise ValueError(f"Undated flight {key}")
        item = cached.get(key) or EnvisionOtpFlightCache.query.filter_by(envision_flight_id=key).first()
        if item is None:
            new.append(row)
            continue
        old = json.loads(item.row_json)
        if str(old.get("id")) != key:
            raise ValueError(f"Cache identity mismatch: {key}")
        for field in ("flightNumberDescription", "departurePlaceDescription",
                      "arrivalPlaceDescription", "departureScheduled", "arrivalScheduled"):
            if field in row and old.get(field) != row.get(field):
                raise ValueError(f"Review changed {field} for flight {key} before backfill.")
        merged = merge_otp_row(old, row, reporting_only=True)
        if merged != old or item.flight_date != infer_otp_flight_date(merged):
            pending.append(row)
    stale = stale_confirmations(withheld_ids)
    extra = sorted(cached.keys() - incoming.keys())
    print(f"{start}..{end} source={len(rows)} cancelled={sum(r['Cancelled'] for r in rows)} "
          f"new={len(new)} updates={len(pending) + len(stale)} cache_only={len(extra)} "
          f"cache_only_sample={extra[:10]}", flush=True)
    if apply and (pending or new or stale):
        inserts = enrich_new(new) if new and enrich_new else new
        if [r["id"] for r in inserts] != [r["id"] for r in new]:
            raise ValueError("Enrichment changed flight identities.")
        result = upsert_otp_cache_rows(pending + inserts, reporting_only=True, withheld_ids=withheld_ids)
        if result["skipped"]:
            raise RuntimeError("Unexpected skipped IDs.")
    return len(pending) + len(new) + len(stale)


def main() -> int:
    parser = argparse.ArgumentParser(description="Backfill the Envision OTP Power BI cache.")
    parser.add_argument("--date-from", required=True, help="Start date, yyyy-mm-dd")
    parser.add_argument("--date-to", required=True, help="End date, yyyy-mm-dd")
    parser.add_argument("--window-days", type=int, default=7, help="Backfill window size per DB commit")
    parser.add_argument("--chunk-days", type=int, default=1, help="Envision /Flights query chunk size")
    parser.add_argument("--page-size", type=int, default=100)
    parser.add_argument("--include-details", action="store_true", help="Include slow passenger/freight/baggage/fuel enrichment")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Compare only (default)")
    mode.add_argument("--apply", action="store_true", help="Commit upserts per window")
    args = parser.parse_args()
    start = _parse_date(args.date_from)
    end = _parse_date(args.date_to)
    if start > end or min(args.window_days, args.chunk_days, args.page_size) < 1:
        parser.error("Ordered dates and positive sizes required.")
    if args.apply and not args.include_details:
        parser.error("--apply requires --include-details for new flights.")

    app = _cache_app()
    with app.app_context():
        client = build_envision_otp_client(app.config, app.logger)
        for first, last in _windows(start, end, args.window_days):
            token = client.authenticate()
            rows = client.fetch_otp_source(
                token, first, last, args.page_size, args.chunk_days, history_lookup=otp_assignment_history,
            )
            if client.unresolved_ids:
                print(f"{first}..{last} withheld_ids={client.unresolved_ids}", flush=True)
            reconcile(
                rows, _parse_date(first), _parse_date(last), apply=args.apply, withheld_ids=client.unresolved_ids,
                enrich_new=lambda new: client.enrich_otp_rows(token, new, include_details=True),
            )
            db.session.remove()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
