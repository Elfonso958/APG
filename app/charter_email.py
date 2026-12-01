"""Readable charter details shared by plain-text and HTML approval emails."""
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
from .charter_amendments import sector_changes


def _value(value, fallback="Not specified"):
    return str(value).strip() if value is not None and str(value).strip() else fallback


def _date(value):
    try:
        return date.fromisoformat(str(value)).strftime("%a, %d %b %Y")
    except (ValueError, TypeError):
        return _value(value, "Date to be confirmed")


def _time(value):
    raw = str(value or "").strip().replace(":", "")
    if len(raw) == 4 and raw.isdigit() and int(raw[:2]) < 24 and int(raw[2:]) < 60:
        return f"{raw[:2]}:{raw[2:]}"
    return _value(value, "TBC")


def charter_email_context(row, sectors, change=None):
    groups = {}
    baseline = change["baseline"].get("sectors", []) if change else []
    for index, sector in enumerate(sectors):
        group_id = str(sector.get("aircraft_group") or "aircraft-1")
        group = groups.setdefault(group_id, {"number": len(groups) + 1, "sectors": [], "types": []})
        aircraft = {"SF34": "Saab 340 (SF34)", "ATR72": "ATR 72", "AT72": "ATR 72"}.get(str(sector.get("aircraft_type")), _value(sector.get("aircraft_type"), "Aircraft type TBC"))
        if aircraft not in group["types"]:
            group["types"].append(aircraft)
        std, sta = _time(sector.get("std")), _time(sector.get("sta"))
        overnight = std != "TBC" and sta != "TBC" and len(std) == len(sta) == 5 and sta <= std
        comparison = sector_changes(baseline[index], sector) if index < len(baseline) else {}
        for key, values in comparison.items():
            formatter = _time if key in {"std", "sta"} else _date if key == "date" else _value
            comparison[key] = {side: formatter(value) for side, value in values.items()}
        if "aircraft_type" in comparison:
            comparison["aircraft"] = {side: {"SF34": "Saab 340 (SF34)", "ATR72": "ATR 72"}.get(value, value)
                                      for side, value in comparison["aircraft_type"].items()}
        group["sectors"].append({
            "number": index + 1, "flight_number": _value(sector.get("flight_number"), "Not allocated"),
            "date": _date(sector.get("date")), "dep": _value(sector.get("dep"), "TBC").upper(),
            "arr": _value(sector.get("arr"), "TBC").upper(), "std": std, "sta": sta,
            "route": f"{_value(sector.get('dep'), 'TBC').upper()} → {_value(sector.get('arr'), 'TBC').upper()}",
            "_changes": comparison,
            "overnight": overnight, "aircraft": aircraft,
            "flight_type": _value(sector.get("flight_type"), "Charter"),
            "tail": _value(sector.get("tail"), "Allocated by Operations"),
            **{key: _value(sector.get(key), "None requested" if key == "catering" else "Not specified")
               for key in ("passengers", "baggage", "catering", "notes")},
        })
    submitted = datetime.fromisoformat(change["submitted_at"]) if change else row.created_at or datetime.now(timezone.utc)
    if submitted.tzinfo is None:
        submitted = submitted.replace(tzinfo=timezone.utc)
    days = sorted({str(sector.get("date")) for sector in sectors if sector.get("date")})
    operating_dates = (_date(days[0]) if len(days) == 1 else f"{_date(days[0])} to {_date(days[-1])}") if days else "Dates to be confirmed"
    return {"aircraft_groups": list(groups.values()), "aircraft_count": len(groups), "sector_count": len(sectors),
            "operating_dates": operating_dates, "submitted_by": change["submitted_by"] if change else row.created_by or "Not specified",
            "submitted_at": submitted.astimezone(ZoneInfo("Pacific/Auckland")).strftime("%d %b %Y, %H:%M %Z")}


def charter_email_text(row, context, review_url):
    lines = ["AC CHARTERS | OPERATIONS APPROVAL", f"Booking reference: {row.reference}", f"Charter name: {row.title}",
             f"Status: {row.status}", f"Submitted by: {context['submitted_by']}",
             f"Submitted at: {context['submitted_at']}", f"Operating dates: {context['operating_dates']}",
             f"Aircraft: {context['aircraft_count']} | Flight sectors: {context['sector_count']}",
             "All flight dates and times are New Zealand local time."]
    lines.extend(["", "SCHEDULE SUMMARY", "Date | Aircraft | Sector | STD | STA"])
    for group in context["aircraft_groups"]:
        for sector in group["sectors"]:
            lines.append(f"{sector['date']} | Aircraft {group['number']:02d} | {sector['dep']} -> {sector['arr']} | {sector['std']} | {sector['sta']}" + (" (+1 day)" if sector["overnight"] else ""))
    lines.extend(["", "SECTOR DETAILS"])
    for group in context["aircraft_groups"]:
        lines.extend(["", f"AIRCRAFT {group['number']:02d} | {', '.join(group['types'])}"])
        for sector in group["sectors"]:
            lines.extend([f"Sector {sector['number']:02d}: {sector['dep']} -> {sector['arr']}",
                          f"Date: {sector['date']} | STD: {sector['std']} | STA: {sector['sta']}" + (" (+1 day)" if sector["overnight"] else ""),
                          f"Flight number: {sector['flight_number']} | Type: {sector['flight_type']} | Tail: {sector['tail']}",
                          f"Passengers: {sector['passengers']} | Baggage: {sector['baggage']}",
                          f"Catering: {sector['catering']}", f"Notes: {sector['notes']}"])
    lines.extend(["", f"Review and approve: {review_url}", "Sign in to APG to review the request and make an Operations decision."])
    return "\n".join(lines)
