# OTP cancellation backfill (operator procedure)

This is a future operation, not part of local testing. Use the approved Gateway
release and its normal protected environment. Do not paste credentials into
commands or logs. The CLI loads Config and APP_SETTINGS but does not start the
web scheduler, create tables or migrate the database. It requires an explicit
SQLALCHEMY_DATABASE_URI. Dry-run authenticates and reads Envision and the cache;
it does not write the database or request per-flight details.

## 1. Preflight

Confirm the intended tenant, database and source date convention. Use a
read-only database account for the preview if available. Obtain a restorable
snapshot of envision_otp_flight_cache before applying. Arrange a single writer:
do not overlap with the rolling job, the ops UI, another CLI or refresh POST.
The in-process job lock does not coordinate independent processes.

From the airchathams-apg-importer directory in PowerShell:

~~~powershell
$python = ".\.venv\Scripts\python.exe"
$preview = @("--window-days","7","--chunk-days","1","--page-size","100")
$dates = @("--date-from","2022-01-01","--date-to","2026-12-22")
& $python -m scripts.backfill_otp_cache --date-from 2026-12-12 --date-to 2026-12-23 @preview --dry-run
if ($LASTEXITCODE) { throw "Stop: fixture window failed" }
& $python -m scripts.backfill_otp_cache @dates @preview --dry-run
if ($LASTEXITCODE) { throw "Stop: historical preview failed" }
~~~

Pin the same end date throughout each run; advance it for a later reporting
cutoff. Dates are inclusive. Check adjacent days when reconciling NZ local
dates: PIT 22 Dec 11:45 is 21 Dec 22:00 UTC; CHT 22 Dec 16:15 is 22 Dec
02:30 UTC; AKL 13 Dec 15:40 is 13 Dec 02:40 UTC. For a local reporting
period starting 1 Jan 2022 check 31 Dec 2021 UTC separately for spillover.
Explicit offsets are converted to UTC for cache indexing, not for JSON;
naive source timestamps remain as supplied.

## 2. Reconcile before writing

For each window compare source (distinct IDs after fleet scope), cancelled,
new, updates and cache_only against an independent Envision export. Review
cache-only samples and boundary spillovers; never delete by absence. Stop on
unexpected empty windows, unexplained count changes, missing IDs, status or
route discrepancies, or unavailable source history. An ID collision with a
different route, flight number or schedule stops that window for review;
legitimate retimings require separate reconciliation. The preview is not a
snapshot of Envision. Review source changes between preview and apply.

Check six distinct IDs: both KMH Planning cancellations and the CIR Cancelled
flight must count as cancelled. Confirm the active 83133, opposite direction
83411 and completed 83366 remain separate and unchanged. Do not use those
three IDs for missing flights. If the source omits a record or supplies no
marker, flag or reason, obtain authoritative history instead of inferring it.

## 3. Apply only after separate operational approval

Use the intended writer account and the same tenant and dates. Run a small
pilot first, then verify it before continuing. These commands write the cache.

~~~powershell
& $python -m scripts.backfill_otp_cache --date-from 2026-12-12 --date-to 2026-12-23 @preview --apply --include-details
if ($LASTEXITCODE) { throw "Stop: pilot failed" }
& $python -m scripts.backfill_otp_cache --date-from 2026-12-12 --date-to 2026-12-23 @preview --dry-run
if ($LASTEXITCODE) { throw "Stop: pilot verification failed" }
~~~

Confirm new=0 and updates=0 on stable data and inspect the authenticated cached
GET for the six records before continuing. Do not print API keys.

~~~powershell
& $python -m scripts.backfill_otp_cache @dates @preview --apply --include-details
if ($LASTEXITCODE) { throw "Stop: backfill failed" }
& $python -m scripts.backfill_otp_cache @dates @preview --dry-run
if ($LASTEXITCODE) { throw "Stop: verification failed" }
~~~

One transaction per changed window. Existing IDs receive reporting fields
and refreshed cache indexes only; new IDs request full enrichment (optional
sections can be null). Cache-only rows are retained. After interruption,
resolve the error and preview again from the failed window, or rerun the
whole range. Earlier committed windows persist. If incorrect data was written,
stop writers and use the approved snapshot recovery procedure for affected IDs;
do not truncate the cache.

Verify one row per ID, no unexplained cache-only IDs, stable new=0 and
updates=0, and matching counts for Cancelled=true and reportingStatus=Cancelled.
Compare historical OTP detail completeness and cancellation totals by day.
Arrange a separate Power BI refresh of all affected partitions and switch
status-based cancellation filters to reportingStatus or the Cancelled boolean.
Keep flightStatusDescription for source auditing.

## Fleet reconciliation and compatibility

The two live routes keep their active-registration join, original registration
text and legacy cancellation rule (status containing cancel/not flown or any
abort/cancel description). These are not the cached reporting rules.

Only cached ingestion and this CLI may expand the fleet. They require an
unambiguous registration directory match by ID or normalized registration
(including a corroborated original assignment). Except for the three confirmed identities below, new matches require an exact
operator name: Air Chathams, Air Chathams Ltd or Air Chathams Limited,
case/whitespace normalized. Existing raw active joins may lack an operator;
an explicit different operator, conflicting assignments or ambiguous matches
are withheld. No route, flight prefix, missing crew or tenant inference.
Review withheld_ids privately against historical assignment evidence. Current
directory data is not a dated ownership history. Cache reads require active
directory evidence or accepted aircraftOperator and reject foreign operators;
unverified legacy rows remain stored but may no longer be visible. Compare
published IDs, not just database counts. Resolve discrepancies before apply.

Cached reportingStatus is Cancelled if Cancelled is true, else the original
flightStatusDescription. Evidence is an exact cancelled/canceled status,
a true source cancellation boolean, exact Not Flown (legacy compatibility),
or a complete CANX (REG (MODEL)) / (REG (MODEL)) display. An older true
boolean is preserved as legacy:Cancelled on read until refreshed from source.
An abort/cancel description alone is not new evidence. Raw abort code fields
remain available. Review any legacy count change against source evidence.

Normal refresh merges supplied fields only. Successful empty lists clear
their summaries; missing/failed sections do not. The CLI only patches reporting
fields on existing rows, so cannot repair missing operational enrichment.

## Air Chathams manual confirmations

[The reviewed data](../app/otp_confirmations.json) is part of the release,
not a runtime setting. Ship it alongside [its validator](../app/otp_confirmations.py).
Jayden identified these cancellations from the Envision listing. The API
supplied null assignment IDs/descriptions for all three. The offset-free
schedules below are UTC, corroborated against the supplied local times.

| Flight ID | Sector | Scheduled UTC (Dec 2026) | Original | Raw status | Separate control |
| --- | --- | --- | --- | --- | --- |
| 83132 | 3C1 CHT-PIT | 22 02:30-14:50 | KMH | Planning | 83133 |
| 83409 | 3C3 PIT-CHT | 21 22:00-22:20 | KMH | Planning | 83411 |
| 83355 | 3C340 AKL-AKL | 13 02:40-03:40 | CIR | Cancelled | 83366 |

Only the cached path uses this evidence. Check manualEnvisionConfirmation,
Cancelled=true, reportingStatus=Cancelled, originalRegistration and
registrationDisplay; do not fill the raw flightRegistrationDescription or
flightRegistrationId. No reason was supplied. Identity, status, null assignment,
operator, actuals and schedule guards must pass. An explicit unrecognized
tenant is not authorized by this mapping. An observed conflicting unassigned
record withholds a prior manual row without deleting it; missing IDs alone
do not withdraw a confirmation. Investigate withheld_ids before proceeding.
If an actual operation or reassignment is found, review the source and any
previously cached evidence before reprocessing. Never copy a control ID,
infer from Planning, or add broad route/date rules. Changes require individual
source evidence, exact identity data and positive and negative regression cases.

The local API schema documents GET /v1/IntegrationAuditLogs with entityId,
entityType in the response, action, timestamp, oldValue and newValue. Flight
coverage, UI actions and retention are unverified. Do not treat it as a
flight history feed without validation. No audit requests are made by this code.

## Unassigned cancellations with prior fleet evidence

The cached refresh and this CLI can update an existing ID if Envision explicitly
returns status 8 (Cancelled) and both current assignment fields are null. This
is separate from the individual December confirmations. It never creates a
row from history or changes the live join. Require matching ID, number, route
and both raw scheduled timestamps; reject conflicting type/identity fields,
actual operations, foreign operators, withheld records and completed statuses.
Only a prior Planning (12) or Cancelled (8) row with an explicit Air Chathams
operator and unique corroborating directory ID/registration pair qualifies.
An inactive directory entry is acceptable; a missing or ambiguous one is not.

The source status, null current assignment and available abort/cancel fields
are retained. originalRegistration and originalRegistrationId carry the
verified previous assignment, not a claim of a current aircraft. The evidence
for cancellation is flightStatusDescription, not the prior assignment.
Only reporting fields are merged; no crew, delay or operational sections
are refreshed from an unassigned record. A changed cache snapshot stops
the update for review. Preview and reconcile again after any conflicts.
Rows older than the rolling lookback need a separately authorized backfill.
