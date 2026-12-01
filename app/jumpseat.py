"""Match a saved jumpseat assignment to exactly one Zenith passenger."""
import json

FIELDS = ("BookingReferenceID", "NamePrefix", "GivenName", "Surname", "DateOfBirth")
def passenger_identity(passenger):
    return {key: str(passenger.get(key) or "").strip().upper() for key in FIELDS}

def load_identity(row):
    try:
        value = json.loads(row.jumpseat_passenger_json or "null") if row else None
        return value if isinstance(value, dict) else None
    except (ValueError, TypeError):
        return None

def matching_indexes(passengers, identity):
    if not identity:
        return []
    expected = passenger_identity(identity)
    if not (expected["GivenName"] or expected["Surname"]):
        return []
    return [i for i, p in enumerate(passengers) if isinstance(p, dict) and all(passenger_identity(p)[k] == v for k, v in expected.items() if v)]
