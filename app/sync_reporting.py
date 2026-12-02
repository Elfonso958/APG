"""Persist sync progress independently as each flight is processed."""
from datetime import datetime
from sqlalchemy import select
from . import db
from .models import SyncRun, SyncFlightLog

_FIELDS = ("envision_flight_id", "flight_no", "adep", "ades", "eobt", "reg", "aircraft_id", "pic_name", "pic_empno", "apg_pic_id", "fo_name", "fo_empno", "apg_fo_id", "cc_names", "cc_empnos", "apg_cc_ids", "result", "reason", "warnings")

def record_window(run_id, start_local, end_local, start_utc, end_utc):
    with db.engine.begin() as conn:
        conn.execute(SyncRun.__table__.update().where(SyncRun.id == run_id).values(window_from_local=start_local, window_to_local=end_local, window_from_utc=start_utc, window_to_utc=end_utc, log_tail="Sync started; fetching flights and checking APG. Flight results are saved as they complete."))

def record_progress(run_id, message):
    """Append a concise progress milestone to the persisted live log."""
    line = f"{datetime.utcnow().isoformat(timespec='seconds')} UTC | {message}"
    with db.engine.begin() as conn:
        table = SyncRun.__table__
        current = conn.execute(select(table.c.log_tail).where(table.c.id == run_id)).scalar_one()
        conn.execute(table.update().where(table.c.id == run_id).values(log_tail=((current or "") + "\n" + line)[-12000:]))

def record_flight(run_id, event):
    values = {key: event.get(key) for key in _FIELDS}
    values["envision_flight_id"] = str(values.get("envision_flight_id") or "")
    values["sync_run_id"] = run_id
    result = str(values.get("result") or "unknown")
    line = f"{datetime.utcnow().isoformat(timespec='seconds')} UTC | {values.get('flight_no') or values['envision_flight_id'] or 'Unknown flight'} | {result.upper()} | {values.get('reason') or 'No further detail'}"
    if values.get("warnings"):
        line += f" | Warning: {values['warnings']}"
    with db.engine.begin() as conn:
        table = SyncRun.__table__
        run = conn.execute(select(table.c.log_tail, table.c.created, table.c.skipped, table.c.warnings).where(table.c.id == run_id)).one()
        conn.execute(SyncFlightLog.__table__.insert().values(**values))
        conn.execute(table.update().where(table.c.id == run_id).values(
            log_tail=((run.log_tail or '') + "\n" + line)[-12000:],
            created=int(run.created or 0) + int(result in {"created", "updated"}),
            skipped=int(run.skipped or 0) + int(result == "skipped"),
            warnings=int(run.warnings or 0) + int(bool(values.get("warnings"))),
        ))
