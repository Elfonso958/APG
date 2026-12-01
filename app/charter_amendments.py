"""Charter change proposals, comparison and the previous approval snapshot."""
import json

EDITABLE_SECTOR_FIELDS = {
    "date": "Date", "dep": "Departure", "arr": "Arrival", "std": "STD", "sta": "STA",
    "aircraft_type": "Aircraft", "flight_type": "Flight type", "passengers": "Passengers",
    "baggage": "Baggage", "catering": "Catering", "notes": "Notes",
}


def change_history(row):
    value = json.loads(row.change_history_json or "[]")
    return value if isinstance(value, list) else []


def pending_change(row):
    history = change_history(row)
    return history[-1] if history and history[-1].get("state") == "pending" else None


def approved_amendment(row):
    change = pending_change(row)
    return bool(change and change["baseline"]["status"] in {"Approved", "Pushed to Envision"})


def snapshot(row, sectors):
    return {"reference": str(row.reference), "title": row.title, "status": row.status,
            "sectors": sectors, "created_by": row.created_by, "decision_by": row.decision_by,
            "decision_note": row.decision_note,
            "decided_at": row.decided_at.isoformat() if row.decided_at else None}


def sector_changes(before, after):
    changes = {}
    for key in EDITABLE_SECTOR_FIELDS:
        old = "" if before.get(key) is None else str(before[key]).strip()
        new = "" if after.get(key) is None else str(after[key]).strip()
        if key in {"std", "sta"}:
            old, new = (value.replace(":", "").zfill(4) if value else "" for value in (old, new))
        elif key == "aircraft_type":
            old, new = ("ATR72" if value == "AT72" else value for value in (old, new))
        elif key == "flight_type":
            old, new = ("Charter Positioning" if "position" in value.lower() else value or "Charter" for value in (old, new))
        elif key in {"dep", "arr"}:
            old, new = old.upper(), new.upper()
        if old != new:
            changes[key] = {"before": old, "after": new}
    if "dep" in changes or "arr" in changes:
        changes["route"] = {"before": f"{before.get('dep', '')} – {before.get('arr', '')}",
                            "after": f"{after.get('dep', '')} – {after.get('arr', '')}"}
    return changes


def decorate_sector_changes(sectors, change):
    baseline = change["baseline"].get("sectors", []) if change else []
    for index, sector in enumerate(sectors):
        sector["route"] = f"{sector.get('dep', '')} – {sector.get('arr', '')}"
        sector["_changes"] = sector_changes(baseline[index], sector) if index < len(baseline) else {}
    return sectors


def changes_from(baseline, reference, title, sectors):
    changes = []
    for key, label in (("reference", "Booking reference"), ("title", "Charter name")):
        after = reference if key == "reference" else title
        if str(baseline[key] or "") != after:
            changes.append({"sector": "Charter", "field": label, "before": baseline[key], "after": after})
    for index, (before, after) in enumerate(zip(baseline["sectors"], sectors)):
        label = f"{before.get('flight_number') or f'Sector {index + 1}'} · {before.get('dep', '')}–{before.get('arr', '')}"
        for key, values in sector_changes(before, after).items():
            if key in EDITABLE_SECTOR_FIELDS:
                changes.append({"sector": label, "field": EDITABLE_SECTOR_FIELDS[key], **values})
    return changes
