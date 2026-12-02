"""Configuration and calculation for automatic APG equipment stations."""
import json
import math
import re
from datetime import datetime, timezone

def normalize_reg(value):
    return re.sub(r"[^A-Z0-9]", "", str(value or "").upper())

def read_config(raw):
    try:
        value = json.loads(raw or "{}")
        return value if isinstance(value, dict) else {}
    except (ValueError, TypeError):
        return {}

def validate_config(value):
    if not isinstance(value, dict) or not isinstance(value.get("rafts", {}), dict):
        raise ValueError("Invalid equipment configuration")
    rafts = {}
    for reg, entry in value.get("rafts", {}).items():
        key = normalize_reg(reg)
        if not key or not isinstance(entry, dict):
            raise ValueError("Invalid aircraft registration or life raft configuration")
        try:
            qty = int(entry["quantity"])
            if float(entry["quantity"]) != qty:
                raise ValueError()
            weight = float(entry["weight_kg"])
            if qty < 0 or qty > 100 or not math.isfinite(weight) or weight < 0 or weight > 1000 or (qty and not weight):
                raise ValueError()
        except (ValueError, TypeError, KeyError):
            raise ValueError("Enter a valid raft quantity and weight for each aircraft")
        capacity = entry.get("capacity")
        if capacity not in (None, ""):
            try:
                parsed_capacity = int(capacity)
                if float(capacity) != parsed_capacity or not 0 <= parsed_capacity <= 999:
                    raise ValueError()
            except (ValueError, TypeError):
                raise ValueError("Enter a whole-number total raft capacity between 0 and 999")
            capacity = parsed_capacity
        else:
            capacity = None
        rafts[key] = {"quantity": qty, "weight_kg": weight, "capacity": capacity}
    try:
        minutes = float(value.get("emk_threshold_minutes", 120))
        raw_weight = value.get("emk_weight_kg")
        weight = None if raw_weight in (None, "") else float(raw_weight)
        if not math.isfinite(minutes) or minutes <= 0 or minutes > 14400 or (weight is not None and (not math.isfinite(weight) or weight <= 0 or weight > 1000)):
            raise ValueError()
    except (ValueError, TypeError):
        raise ValueError("Enter a valid EMK weight and duration")
    enabled = value.get("field19_enabled", False)
    if not isinstance(enabled, bool):
        raise ValueError("Invalid Field 19 automatic creation setting")
    if enabled and (not rafts or any(item["quantity"] and not item["capacity"] for item in rafts.values())):
        raise ValueError("Enter total raft capacity for every configured aircraft before enabling Field 19.")
    return {"rafts": rafts, "emk_weight_kg": weight, "emk_threshold_minutes": minutes, "field19_enabled": enabled}

def _time(value):
    if not value: return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    except ValueError:
        return None

def equipment_loads(config, flight):
    reg = normalize_reg(flight.get("flightRegistrationDescription") or flight.get("aircraftRegistration"))
    dep = str(flight.get("departurePlaceDescription") or "").strip().upper()
    arr = str(flight.get("arrivalPlaceDescription") or "").strip().upper()
    out = {}
    rafts = config.get("rafts") or {}
    if reg in rafts:
        item = rafts[reg]
        out["Life Rafts"] = item["quantity"] * item["weight_kg"] if dep in ("CHT", "NZCI") or arr in ("CHT", "NZCI") else 0
    weight = config.get("emk_weight_kg")
    if weight is not None:
        start = _time(flight.get("departureEstimate") or flight.get("departureScheduled"))
        end = _time(flight.get("arrivalEstimate") or flight.get("arrivalScheduled"))
        if not start or not end or end < start:
            raise ValueError("Cannot calculate EMK: flight departure or arrival time is unavailable or invalid")
        out["EMK"] = weight if (end-start).total_seconds() > float(config.get("emk_threshold_minutes", 120)) * 60 else 0
    return out
