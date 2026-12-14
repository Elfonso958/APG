from . import db
from datetime import datetime
import hashlib


class SyncRun(db.Model):
    __tablename__ = "sync_runs"

    id = db.Column(db.Integer, primary_key=True)
    started_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    finished_at = db.Column(db.DateTime)

    # Time window used for the Envision fetch
    window_from_local = db.Column(db.DateTime)
    window_to_local   = db.Column(db.DateTime)
    window_from_utc   = db.Column(db.DateTime)
    window_to_utc     = db.Column(db.DateTime)

    # Outcome
    ok = db.Column(db.Boolean, default=False)
    created = db.Column(db.Integer)
    skipped = db.Column(db.Integer)
    warnings = db.Column(db.Integer)

    # Logs
    log_tail = db.Column(db.Text)
    error = db.Column(db.Text)

    # NEW: manual / auto, and who kicked it off
    run_type = db.Column(db.String(16), default="manual", index=True)  # "manual" | "auto"
    initiated_by = db.Column(db.String(64), nullable=True)
    flights = db.relationship("SyncFlightLog", backref="run", lazy=True, cascade="all,delete-orphan")


class SyncFlightLog(db.Model):
    __tablename__ = "sync_flight_logs"

    id = db.Column(db.Integer, primary_key=True)
    sync_run_id = db.Column(db.Integer, db.ForeignKey("sync_runs.id"), nullable=False)

    envision_flight_id = db.Column(db.String(32), index=True)
    flight_no = db.Column(db.String(16), index=True)
    adep = db.Column(db.String(8), index=True)
    ades = db.Column(db.String(8), index=True)
    eobt = db.Column(db.DateTime, index=True)

    reg = db.Column(db.String(16), index=True)
    aircraft_id = db.Column(db.Integer)

    pic_name = db.Column(db.String(128))
    pic_empno = db.Column(db.String(32), index=True)
    apg_pic_id = db.Column(db.Integer)

    # FO
    fo_name = db.Column(db.String(128))
    fo_empno = db.Column(db.String(32), index=True)
    apg_fo_id = db.Column(db.Integer)

    # Cabin Crew (you can normalise this later if multiple, but simplest is flat fields)
    cc_names = db.Column(db.Text)       # comma-separated list
    cc_empnos = db.Column(db.Text)      # comma-separated list
    apg_cc_ids = db.Column(db.Text)     # comma-separated list of ints

    result = db.Column(db.String(16), index=True)      # created|updated|skipped|failed
    reason = db.Column(db.String(256))                 # explanation for skip/fail
    warnings = db.Column(db.Text)                      # JSON/text from APG if any
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)


class SyncFlightState(db.Model):
    __tablename__ = "sync_flight_state"

    id = db.Column(db.Integer, primary_key=True)
    envision_flight_id = db.Column(db.String(32), unique=True, index=True, nullable=False)

    # Persisted snapshot for diffing
    core_json = db.Column(db.Text)          # JSON-serialized core
    fp = db.Column(db.String(128))          # fingerprint
    apg_id = db.Column(db.Integer)          # last known APG plan id

    last_run_id = db.Column(db.Integer, db.ForeignKey("sync_runs.id"), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)


class ManifestUploadState(db.Model):
    __tablename__ = "manifest_upload_state"

    id = db.Column(db.Integer, primary_key=True)
    apg_plan_id = db.Column(db.Integer, unique=True, index=True, nullable=False)
    upload_count = db.Column(db.Integer, default=0, nullable=False)
    last_doc_id = db.Column(db.String(64), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)


class CharterManifest(db.Model):
    __tablename__ = "charter_manifests"

    id = db.Column(db.Integer, primary_key=True)
    envision_flight_id = db.Column(db.String(32), unique=True, index=True, nullable=False)
    flight_no = db.Column(db.String(16), index=True, nullable=True)
    dep = db.Column(db.String(8), nullable=True)
    ades = db.Column(db.String(8), nullable=True)
    gate = db.Column(db.String(16), nullable=True)
    pax_json = db.Column(db.Text, nullable=False, default="[]")
    uploaded_filename = db.Column(db.String(255), nullable=True)
    closed_at = db.Column(db.DateTime, nullable=True)
    closure_email_sent_at = db.Column(db.DateTime, nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)


class CharterBrief(db.Model):
    """A controlled operational brief. Detail is stored as JSON so the form can evolve safely."""
    __tablename__ = "charter_briefs"

    id = db.Column(db.Integer, primary_key=True)
    reference = db.Column(db.String(48), unique=True, index=True, nullable=False)
    title = db.Column(db.String(255), nullable=False)
    charterer = db.Column(db.String(255), nullable=True)
    start_date = db.Column(db.Date, nullable=True, index=True)
    end_date = db.Column(db.Date, nullable=True, index=True)
    status = db.Column(db.String(24), nullable=False, default="Draft")
    version = db.Column(db.Integer, nullable=False, default=1)
    details_json = db.Column(db.Text, nullable=False, default="{}")
    published_at = db.Column(db.DateTime, nullable=True)
    published_by = db.Column(db.String(255), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class ApgDelayMessage(db.Model):
    __tablename__ = "apg_delay_messages"
    id = db.Column(db.Integer, primary_key=True)
    apg_plan_id = db.Column(db.Integer, nullable=False, unique=True, index=True)
    envision_flight_id = db.Column(db.String(32), nullable=False, index=True)
    target_eobt = db.Column(db.String(32), nullable=False)
    state = db.Column(db.String(24), nullable=False)
    response_json = db.Column(db.Text)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)


class CharterRequest(db.Model):
    """Commercial charter request awaiting Operations approval and Envision creation."""
    __tablename__ = "charter_requests"
    id = db.Column(db.Integer, primary_key=True)
    # References are unique while a request is active, but a cancelled request
    # remains as audit history and may be raised again with the same reference.
    reference = db.Column(db.String(80), index=True, nullable=False)
    title = db.Column(db.String(255), nullable=False)
    status = db.Column(db.String(24), nullable=False, default="Pending approval")
    sectors_json = db.Column(db.Text, nullable=False, default="[]")
    created_by = db.Column(db.String(255), nullable=True)
    decision_by = db.Column(db.String(255), nullable=True)
    decision_note = db.Column(db.Text, nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    decided_at = db.Column(db.DateTime, nullable=True)
    archived_at = db.Column(db.DateTime, nullable=True)
    archived_by = db.Column(db.String(255), nullable=True)
    change_history_json = db.Column(db.Text, nullable=False, default="[]")
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class CharterHandlingRequest(db.Model):
    """Outbound handling coordination record, retained with the commercial request."""
    __tablename__ = "charter_handling_requests"

    id = db.Column(db.Integer, primary_key=True)
    charter_request_id = db.Column(db.Integer, db.ForeignKey("charter_requests.id"), nullable=False, index=True)
    airport = db.Column(db.String(8), nullable=False, index=True)
    provider_id = db.Column(db.Integer, db.ForeignKey("airport_handling_providers.id"), nullable=False)
    recipient_emails = db.Column(db.Text, nullable=False, default="")
    subject = db.Column(db.String(500), nullable=False, default="")
    body = db.Column(db.Text, nullable=False, default="")
    status = db.Column(db.String(24), nullable=False, default="Not sent")
    sent_at = db.Column(db.DateTime, nullable=True)
    sent_by = db.Column(db.String(255), nullable=True)
    reply_log = db.Column(db.Text, nullable=False, default="[]")
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class CharterHandlingEvent(db.Model):
    """Auditable send, allocation and confirmation events for a handling request."""
    __tablename__ = "charter_handling_events"

    id = db.Column(db.Integer, primary_key=True)
    handling_request_id = db.Column(db.Integer, db.ForeignKey("charter_handling_requests.id"), nullable=False, index=True)
    event_type = db.Column(db.String(48), nullable=False)
    detail = db.Column(db.Text, nullable=True)
    actor = db.Column(db.String(255), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False, index=True)


class CharterChecklistItem(db.Model):
    """Accommodation and transport coordination for an overnight charter stop."""
    __tablename__ = "charter_checklist_items"
    id = db.Column(db.Integer, primary_key=True)
    charter_request_id = db.Column(db.Integer, db.ForeignKey("charter_requests.id"), nullable=False, index=True)
    item_type = db.Column(db.String(24), nullable=False)  # Accommodation or Transport
    service_date = db.Column(db.String(16), nullable=False)
    location = db.Column(db.String(8), nullable=False)
    provider_name = db.Column(db.String(255), nullable=True)
    contact = db.Column(db.String(255), nullable=True)
    email_addresses = db.Column(db.Text, nullable=True)
    details = db.Column(db.Text, nullable=True)
    status = db.Column(db.String(24), nullable=False, default="Not sent")
    event_log = db.Column(db.Text, nullable=False, default="[]")
    evidence_filename = db.Column(db.String(255), nullable=True)
    evidence_data = db.Column(db.LargeBinary, nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class CharterChecklistEvidence(db.Model):
    """An uploaded email or document supporting an overnight checklist item."""
    __tablename__ = "charter_checklist_evidence"
    id = db.Column(db.Integer, primary_key=True)
    checklist_item_id = db.Column(db.Integer, db.ForeignKey("charter_checklist_items.id"), nullable=False, index=True)
    filename = db.Column(db.String(255), nullable=False)
    data = db.Column(db.LargeBinary, nullable=False)
    uploaded_by = db.Column(db.String(255), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)


class ManualApgFlightLink(db.Model):
    """Operations override for an Envision flight that could not be auto-matched to APG."""
    __tablename__ = "manual_apg_flight_links"

    id = db.Column(db.Integer, primary_key=True)
    envision_flight_id = db.Column(db.String(32), unique=True, index=True, nullable=False)
    apg_plan_id = db.Column(db.Integer, unique=True, index=True, nullable=False)
    linked_by_user_id = db.Column(db.Integer, db.ForeignKey("app_users.id"), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class ManualDcsFlightLink(db.Model):
    __tablename__ = "manual_dcs_flight_links"

    id = db.Column(db.Integer, primary_key=True)
    envision_flight_id = db.Column(db.String(32), unique=True, index=True, nullable=False)
    dcs_flight_json = db.Column(db.Text, nullable=False)
    linked_by_user_id = db.Column(db.Integer, db.ForeignKey("app_users.id"), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class AirportHandlingProvider(db.Model):
    """Structured handling and fuel information used by charter operations."""
    __tablename__ = "airport_handling_providers"

    id = db.Column(db.Integer, primary_key=True)
    airport = db.Column(db.String(8), nullable=False, index=True)
    label = db.Column(db.String(180), nullable=False)
    handler = db.Column(db.String(180), nullable=True)
    contact = db.Column(db.String(180), nullable=True)
    phone = db.Column(db.String(80), nullable=True)
    additional_phone = db.Column(db.String(80), nullable=True)
    email_addresses = db.Column(db.Text, nullable=True)
    frequency = db.Column(db.String(80), nullable=True)
    gpu = db.Column(db.String(255), nullable=True)
    fuel = db.Column(db.Text, nullable=True)
    notes = db.Column(db.Text, nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class HotelFavourite(db.Model):
    """A shared hotel directory saved from the charter-brief accommodation search."""
    __tablename__ = "hotel_favourites"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(255), nullable=False)
    google_place_id = db.Column(db.String(255), unique=True, nullable=True)
    address = db.Column(db.Text, nullable=True)
    phone = db.Column(db.String(100), nullable=True)
    website = db.Column(db.String(500), nullable=True)
    created_by_user_id = db.Column(db.Integer, db.ForeignKey("app_users.id"), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class OrganisationChart(db.Model):
    """A reference or proposed organisation-chart workspace."""
    __tablename__ = "organisation_charts"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(160), nullable=False)
    chart_type = db.Column(db.String(24), nullable=False, default="Proposed")  # Reference or Proposed
    source_filename = db.Column(db.String(255), nullable=True)
    created_by = db.Column(db.String(255), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class OrganisationChartNode(db.Model):
    """A draggable person or position and its optional reporting line."""
    __tablename__ = "organisation_chart_nodes"

    id = db.Column(db.Integer, primary_key=True)
    chart_id = db.Column(db.Integer, db.ForeignKey("organisation_charts.id"), nullable=False, index=True)
    group_id = db.Column(db.Integer, nullable=True, index=True)
    report_to_node_id = db.Column(db.Integer, nullable=True, index=True)
    full_name = db.Column(db.String(255), nullable=False)
    job_title = db.Column(db.String(255), nullable=True)
    secondary_roles_json = db.Column(db.Text, nullable=False, default="[]")
    department = db.Column(db.String(80), nullable=True)
    employment_type = db.Column(db.String(120), nullable=True)
    hours_per_week = db.Column(db.Float, nullable=True)
    secondary_report_to_node_id = db.Column(db.Integer, nullable=True, index=True)
    x = db.Column(db.Float, nullable=False, default=80)
    y = db.Column(db.Float, nullable=False, default=80)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class OrganisationChartGroup(db.Model):
    """A titled visual grouping of people within an organisation chart."""
    __tablename__ = "organisation_chart_groups"
    id = db.Column(db.Integer, primary_key=True)
    chart_id = db.Column(db.Integer, db.ForeignKey("organisation_charts.id"), nullable=False, index=True)
    report_to_node_id = db.Column(db.Integer, nullable=True, index=True)
    title = db.Column(db.String(120), nullable=False)
    x = db.Column(db.Float, nullable=False, default=40)
    y = db.Column(db.Float, nullable=False, default=40)
    width = db.Column(db.Float, nullable=False, default=300)
    height = db.Column(db.Float, nullable=False, default=220)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class AppUser(db.Model):
    """APG access assignments, optionally authenticated by Envision."""
    __tablename__ = "app_users"

    id = db.Column(db.Integer, primary_key=True)
    email = db.Column(db.String(255), unique=True, index=True, nullable=False)
    display_name = db.Column(db.String(120), nullable=True)
    password_hash = db.Column(db.String(255), nullable=False)
    auth_provider = db.Column(db.String(24), nullable=False, default="local")
    envision_username = db.Column(db.String(120), unique=True, index=True, nullable=True)
    envision_employee_id = db.Column(db.String(64), unique=True, index=True, nullable=True)
    envision_crew_code = db.Column(db.String(32), unique=True, index=True, nullable=True)
    envision_job_title = db.Column(db.String(160), nullable=True)
    crew_briefing_private = db.Column(db.Boolean, nullable=False, default=False)
    directory_last_seen_at = db.Column(db.DateTime, nullable=True)
    is_admin = db.Column(db.Boolean, nullable=False, default=False)
    permissions_json = db.Column(db.Text, nullable=False, default="[]")
    is_active = db.Column(db.Boolean, nullable=False, default=True)
    last_login_at = db.Column(db.DateTime, nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class EmailSettings(db.Model):
    """Admin-managed recipients; service credentials remain in the protected server environment."""
    __tablename__ = "email_settings"

    id = db.Column(db.Integer, primary_key=True, default=1)
    flight_operations_email = db.Column(db.String(1000), nullable=True)
    from_email = db.Column(db.String(255), nullable=True)
    charter_closure_emails_enabled = db.Column(db.Boolean, nullable=False, default=True)
    charter_request_recipients = db.Column(db.String(1000), nullable=True)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class EnvisionOtpFlightCache(db.Model):
    __tablename__ = "envision_otp_flight_cache"

    id = db.Column(db.Integer, primary_key=True)
    envision_flight_id = db.Column(db.String(32), unique=True, index=True, nullable=False)
    flight_date = db.Column(db.Date, index=True, nullable=True)
    departure_scheduled = db.Column(db.DateTime, index=True, nullable=True)
    reg = db.Column(db.String(16), index=True, nullable=True)
    row_json = db.Column(db.Text, nullable=False, default="{}")
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)


class PowerBiApiKey(db.Model):
    """Revocable API credentials for the Power BI OTP reporting feed."""
    __tablename__ = "powerbi_api_keys"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(120), nullable=False)
    key_prefix = db.Column(db.String(16), nullable=False)
    key_hash = db.Column(db.String(64), unique=True, index=True, nullable=False)
    created_by_user_id = db.Column(db.Integer, db.ForeignKey("app_users.id"), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    revoked_at = db.Column(db.DateTime, nullable=True)

    @staticmethod
    def hash_secret(secret: str) -> str:
        return hashlib.sha256(secret.encode("utf-8")).hexdigest()


# NEW: simple key/value schedule settings (singleton row: id=1)
class AppConfig(db.Model):
    __tablename__ = "app_config"
    id = db.Column(db.Integer, primary_key=True, default=1)
    auto_enabled = db.Column(db.Boolean, default=False, nullable=False)
    interval_sec = db.Column(db.Integer, default=300, nullable=False)  # default 5 min
    apg_create_ahead_hours = db.Column(db.Integer, default=48, nullable=False)
    seat_bag_tare_kg = db.Column(db.Float, default=7.0, nullable=False)
    jumpseat_weight_kg = db.Column(db.Float, default=86.0, nullable=False)
    equipment_config_json = db.Column(db.Text, default="{}", nullable=False)
    seat_bag_exit_rows_json = db.Column(db.Text, default="{}", nullable=False)
    seatmap_config_json = db.Column(db.Text, default="{}", nullable=False)
    charter_passenger_weights_json = db.Column(db.Text, default="{}", nullable=False)
    catering_services_json = db.Column(db.Text, default="[]", nullable=False)
    airport_handling_json = db.Column(db.Text, default="[]", nullable=False)
    # IATA/ICAO airport code -> taxi minutes.  Used to calculate the ETA after
    # APG files a flight plan; values are maintained by an administrator.
    airport_taxi_times_json = db.Column(db.Text, default="{}", nullable=False)
    charter_planner_registrations_json = db.Column(db.Text, default="[]", nullable=False)
    charter_tail_debug_enabled = db.Column(db.Boolean, default=False, nullable=False)
    charter_crew_cars_json = db.Column(db.Text, default="{}", nullable=False)
    last_auto_started = db.Column(db.DateTime, nullable=True)
    last_auto_finished = db.Column(db.DateTime, nullable=True)
    last_envision_user_sync_at = db.Column(db.DateTime, nullable=True)


class FlightFreightAllocation(db.Model):
    __tablename__ = "flight_freight_allocations"

    id = db.Column(db.Integer, primary_key=True)
    envision_flight_id = db.Column(db.String(32), unique=True, index=True, nullable=False)
    seats_json = db.Column(db.Text, nullable=False, default="[]")
    freight_kg = db.Column(db.Float, nullable=False, default=0.0)
    tare_kg = db.Column(db.Float, nullable=False, default=7.0)
    revision = db.Column(db.Integer, nullable=False, default=1)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)


class FlightCargoAllocation(db.Model):
    __tablename__ = "flight_cargo_allocations"

    id = db.Column(db.Integer, primary_key=True)
    envision_flight_id = db.Column(db.String(32), unique=True, index=True, nullable=False)
    allocations_json = db.Column(db.Text, nullable=False, default="[]")
    atr_rows_json = db.Column(db.Text, nullable=False, default="[]")
    jumpseat_occupied = db.Column(db.Boolean, nullable=False, default=False)
    jumpseat_name = db.Column(db.String(200), nullable=True)
    jumpseat_passenger_json = db.Column(db.Text, nullable=True)
    revision = db.Column(db.Integer, nullable=False, default=1)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
