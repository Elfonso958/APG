(function () {
  const app = document.getElementById("new-gantt-app");
  if (!app) return;

  const apiUrl = app.dataset.apiUrl;
  const pageView = app.dataset.view || "gantt";
  const isBriefingView = pageView === "briefing";
  let isCabinCrewRestricted = app.dataset.cabinCrewRestricted === "1";
  const signedInCrewCode = String(app.dataset.signedInCrewCode || "").trim().toUpperCase();
  const apgPushUrl = app.dataset.apgPushUrl;
  const apgPlanUrlTemplate = app.dataset.apgPlanUrlTemplate;
  const apgHistoryUrlTemplate = app.dataset.apgHistoryUrlTemplate;
  const flightPlanHistoryDialog = document.getElementById("flightPlanHistoryDialog");
  const flightPlanHistoryBody = document.getElementById("flightPlanHistoryBody");
  const apgCargoSummaryUrlTemplate = app.dataset.apgCargoSummaryUrlTemplate;
  const apgResetUrl = app.dataset.apgResetUrl;
  const manualApgLinkUrlTemplate = app.dataset.manualApgLinkUrlTemplate || "";
  const manualDcsLinkUrlTemplate = app.dataset.manualDcsLinkUrlTemplate || "";
  const canManualLink = app.dataset.canManualLink === "1";
  const manifestPreviewUrl = app.dataset.manifestPreviewUrl;
  const charterManifestTemplateUrl = app.dataset.charterManifestTemplateUrl;
  const charterManifestUrl = app.dataset.charterManifestUrl;
  const charterManifestUploadUrl = app.dataset.charterManifestUploadUrl;
  const envisionActionUrl = app.dataset.envisionActionUrl;
  const envisionCrewUrl = app.dataset.envisionCrewUrl;
  const crewBriefingUrl = app.dataset.crewBriefingUrl;
  const envisionCrewPfUrl = app.dataset.envisionCrewPfUrl;
  const envisionLineRegistrationsUrl = app.dataset.envisionLineRegistrationsUrl;
  const envisionFlightTypesUrl = app.dataset.envisionFlightTypesUrl;
  const envisionFlightNotesUrl = app.dataset.envisionFlightNotesUrl;
  const envisionFlightNotesUpsertUrl = app.dataset.envisionFlightNotesUpsertUrl;
  const envisionEnvironmentUrl = app.dataset.envisionEnvironmentUrl;
  const envisionFlightDetailUrl = app.dataset.envisionFlightDetailUrl;
  const envisionRegDefectsUrl = app.dataset.envisionRegDefectsUrl;
  const envisionRegMaintenanceUrl = app.dataset.envisionRegMaintenanceUrl;
  const envisionPaxSyncUrl = app.dataset.envisionPaxSyncUrl;
  const saveTimesUrl = app.dataset.saveTimesUrl;
  const initialEnvisionEnvKey = (app.dataset.envisionEnvKey || "base").toLowerCase();
  const envisionTestAvailable = app.dataset.envisionTestAvailable === "1";
  const canSwitchEnvisionEnvironment = app.dataset.canSwitchEnvironment === "1";
  const canModifyFlights = app.dataset.canModifyFlights === "1";

  const dayInput = document.getElementById("dayInput");
  const tzSelect = document.getElementById("tzSelect");
  const locationFilter = document.getElementById("locationFilter");
  const refreshBtn = document.getElementById("refreshBtn");
  const syncPaxBtn = document.getElementById("syncPaxBtn");
  const zoomInBtn = document.getElementById("zoomInBtn");
  const zoomOutBtn = document.getElementById("zoomOutBtn");
  const autoRefresh = document.getElementById("autoRefresh");
  const crosshairToggle = document.getElementById("crosshairToggle");
  const maintenanceToggle = document.getElementById("maintenanceToggle");
  const themeBtn = document.getElementById("themeBtn");
  const rowsEl = document.getElementById("rows");
  const axisEl = document.getElementById("axis");
  const boardEl = document.querySelector(".board");
  const detailList = document.getElementById("detailList");
  const detailCard = document.getElementById("detailCard");
  const detailMuted = document.querySelector("#detailCard .muted");
  const loadMessage = document.getElementById("loadMessage");
  const envisionEnvPill = document.getElementById("envisionEnvPill");
  const boardSpinner = document.getElementById("boardSpinner");
  const crewSearchForm = document.getElementById("crewSearchForm");
  const crewCodeInput = document.getElementById("crewCodeInput");
  const crewSearchDays = document.getElementById("crewSearchDays");
  const crewSearchBtn = document.getElementById("crewSearchBtn");
  const crewSearchBtnLabel = document.getElementById("crewSearchBtnLabel");
  const crewSearchSpinner = document.getElementById("crewSearchSpinner");
  const crewSearchStatus = document.getElementById("crewSearchStatus");
  const briefingFlights = document.getElementById("briefingFlights");
  const briefingStickyHeader = document.getElementById("briefingStickyHeader");
  const briefingDateRange = document.getElementById("briefingDateRange");
  const briefingNextFlight = document.getElementById("briefingNextFlight");
  const freshnessDot = document.getElementById("freshnessDot");
  const freshnessText = document.getElementById("freshnessText");
  const backToFlightsBtn = document.getElementById("backToFlightsBtn");
  const installBriefingBtn = document.getElementById("installBriefingBtn");
  const liveNowBar = document.getElementById("liveNowBar");
  const liveNowLabel = document.getElementById("liveNowLabel");
  const crosshairV = document.getElementById("crosshairV");
  const crosshairH = document.getElementById("crosshairH");

  const btnPreviewManifest = document.getElementById("btnPreviewManifest");
  const manifestPreviewDialog = document.getElementById("manifestPreviewDialog");
  const apgManifestStatusDialog = document.getElementById("apgManifestStatusDialog");
  const manifestPreviewStatus = document.getElementById("manifestPreviewStatus");
  const btnOpenManifestPreview = document.getElementById("btnOpenManifestPreview");
  const btnPaxList = document.getElementById("btnPaxList");
  const btnCargo = document.getElementById("btnCargo");
  const btnCargoTest = document.getElementById("btnCargoTest");
  const btnSubmitApg = document.getElementById("btnSubmitApg");
  const btnResetApg = document.getElementById("btnResetApg");
  const btnSeatmap = document.getElementById("btnSeatmap");
  const btnMovementMsg = document.getElementById("btnMovementMsg");
  const btnCharterManifest = document.getElementById("btnCharterManifest");

  const seatmapDialog = document.getElementById("seatmapDialog");
  const seatmapGrid = document.getElementById("seatmapGrid");
  const seatmapInfo = document.getElementById("seatmapInfo");
  const seatmapTitle = document.getElementById("seatmapTitle");
  const manualApgLinkDialog = document.getElementById("manualApgLinkDialog");
  const manualApgLinkTitle = document.getElementById("manualApgLinkTitle");
  const manualApgLinkSearch = document.getElementById("manualApgLinkSearch");
  const manualApgLinkOptions = document.getElementById("manualApgLinkOptions");
  const manualApgLinkStatus = document.getElementById("manualApgLinkStatus");
  const manualDcsSearchFields = document.getElementById("manualDcsSearchFields");
  const manualDcsLinkDate = document.getElementById("manualDcsLinkDate");
  const manualDcsLinkFlight = document.getElementById("manualDcsLinkFlight");
  const manualDcsLinkDeparture = document.getElementById("manualDcsLinkDeparture");
  const manualDcsLinkSearchBtn = document.getElementById("manualDcsLinkSearchBtn");
  const seatBagConfigBtn = document.getElementById("seatBagConfigBtn");
  const seatBagConfigDialog = document.getElementById("seatBagConfigDialog");
  const seatBagConfigMaps = document.getElementById("seatBagConfigMaps");
  const saveSeatBagConfig = document.getElementById("saveSeatBagConfig");
  const seatBagConfigStatus = document.getElementById("seatBagConfigStatus");
  const seatmapConfigReg = document.getElementById("seatmapConfigReg");
  const seatmapConfigLayout = document.getElementById("seatmapConfigLayout");
  const addSeatmapConfigReg = document.getElementById("addSeatmapConfigReg");
  const seatmapConfigRegistrations = document.getElementById("seatmapConfigRegistrations");
  const exitRestrictChild = document.getElementById("exitRestrictChild");
  const exitRestrictUmnr = document.getElementById("exitRestrictUmnr");
  const exitRestrictInfant = document.getElementById("exitRestrictInfant");
  const exitRestrictSsrs = document.getElementById("exitRestrictSsrs");
  const paxDialog = document.getElementById("paxDialog");
  const paxTitle = document.getElementById("paxTitle");
  const paxTbody = document.getElementById("paxTbody");
  const charterManifestDialog = document.getElementById("charterManifestDialog");
  const charterManifestTitle = document.getElementById("charterManifestTitle");
  const charterManifestTbody = document.getElementById("charterManifestTbody");
  const charterManifestStatus = document.getElementById("charterManifestStatus");
  const charterManifestFile = document.getElementById("charterManifestFile");
  const btnDownloadCharterTemplate = document.getElementById("btnDownloadCharterTemplate");
  const btnUploadCharterManifest = document.getElementById("btnUploadCharterManifest");
  const btnAddCharterPax = document.getElementById("btnAddCharterPax");
  const btnSaveCharterManifest = document.getElementById("btnSaveCharterManifest");
  const cargoDialog = document.getElementById("cargoDialog");
  const cargoTitle = document.getElementById("cargoTitle");
  const cargoWeightsSummary = document.getElementById("cargoWeightsSummary");
  const cargoEditor = document.getElementById("cargoEditor");
  const btnCargoFullscreen = document.getElementById("btnCargoFullscreen");
  const btnCargoSave = document.getElementById("btnCargoSave");
  const cargoSaveStatus = document.getElementById("cargoSaveStatus");
  const btnCargoRefresh = document.getElementById("btnCargoRefresh");
  const freightSettingsDialog = document.getElementById("freightSettingsDialog");
  const seatBagTareKg = document.getElementById("seatBagTareKg");
  const jumpseatWeightKg = document.getElementById("jumpseatWeightKg");
  const raftSettingsRows = document.getElementById("raftSettingsRows");
  const field19Enabled = document.getElementById("field19Enabled");
  const emkWeightKg = document.getElementById("emkWeightKg");
  const emkThresholdMinutes = document.getElementById("emkThresholdMinutes");
  let equipmentSettings = {};
  const cargoAdminSettingsBtn = document.getElementById("cargoAdminSettingsBtn");
  const saveFreightSettings = document.getElementById("saveFreightSettings");
  const seatBagWeightDialog = document.getElementById("seatBagWeightDialog");
  const seatBagWeightTitle = document.getElementById("seatBagWeightTitle");
  const seatBagWeightSeats = document.getElementById("seatBagWeightSeats");
  const seatBagConflictWarning = document.getElementById("seatBagConflictWarning");
  const seatBagOverrideWrap = document.getElementById("seatBagOverrideWrap");
  const seatBagOverride = document.getElementById("seatBagOverride");
  const seatBagFreightKg = document.getElementById("seatBagFreightKg");
  const seatBagWeightCalculation = document.getElementById("seatBagWeightCalculation");
  const saveSeatBagWeight = document.getElementById("saveSeatBagWeight");
  const removeSeatBag = document.getElementById("removeSeatBag");
  const envPickerDialog = document.getElementById("envPickerDialog");
  const envSwitchBtn = document.getElementById("envSwitchBtn");
  const envBaseBtn = document.getElementById("envBaseBtn");
  const envTestBtn = document.getElementById("envTestBtn");
  const apgStatusDialog = document.getElementById("apgStatusDialog");
  const apgStatusTitle = document.getElementById("apgStatusTitle");
  const apgStatusBody = document.getElementById("apgStatusBody");
  const apgConfirmDialog = document.getElementById("apgConfirmDialog");
  const apgConfirmTitle = document.getElementById("apgConfirmTitle");
  const apgConfirmBody = document.getElementById("apgConfirmBody");
  const apgSubmitDialog = document.getElementById("apgSubmitDialog");
  const apgSubmitTitle = document.getElementById("apgSubmitTitle");
  const apgSubmitBody = document.getElementById("apgSubmitBody");
  const apgSubmitClose = document.getElementById("apgSubmitClose");
  const flightEditDialog = document.getElementById("flightEditDialog");
  const flightEditTitle = document.getElementById("flightEditTitle");
  const flightEditAction = document.getElementById("flightEditAction");
  const flightEditDelayId = document.getElementById("flightEditDelayId");
  const flightEditSubmit = document.getElementById("flightEditSubmit");
  const flightEditResult = document.getElementById("flightEditResult");
  const flightEditSections = document.querySelectorAll(".action-section");
  const movementDialog = document.getElementById("movementDialog");
  const movementTitle = document.getElementById("movementTitle");
  const movementSubmit = document.getElementById("movementSubmit");
  const movementResult = document.getElementById("movementResult");
  const defectsDialog = document.getElementById("defectsDialog");
  const defectsTitle = document.getElementById("defectsTitle");
  const defectsSummary = document.getElementById("defectsSummary");
  const defectsTbody = document.getElementById("defectsTbody");
  const mvEtd = document.getElementById("mvEtd");
  const mvEta = document.getElementById("mvEta");
  const mvDepDate = document.getElementById("mvDepDate");
  const mvArrDate = document.getElementById("mvArrDate");
  const mvOffblocks = document.getElementById("mvOffblocks");
  const mvLanding = document.getElementById("mvLanding");
  const mvAirborne = document.getElementById("mvAirborne");
  const mvOnchocks = document.getElementById("mvOnchocks");
  const mvModeDep = document.getElementById("mvModeDep");
  const mvModeArr = document.getElementById("mvModeArr");
  const mvDelaySection = document.getElementById("mvDelaySection");
  const mvAddDelay = document.getElementById("mvAddDelay");
  const mvDelayRows = document.getElementById("mvDelayRows");
  const mvDelayRequired = document.getElementById("mvDelayRequired");
  const mvDelayAllocated = document.getElementById("mvDelayAllocated");
  const mvDelayRemaining = document.getElementById("mvDelayRemaining");
  const modifyLegDialog = document.getElementById("modifyLegDialog");
  const modifyLegTitle = document.getElementById("modifyLegTitle");
  const mlApiResponses = document.getElementById("mlApiResponses");
  const mlPrev = document.getElementById("mlPrev");
  const mlNext = document.getElementById("mlNext");
  const mlOk = document.getElementById("mlOk");
  const mlReg = document.getElementById("mlReg");
  const mlAirline = document.getElementById("mlAirline");
  const mlFlightNo = document.getElementById("mlFlightNo");
  const mlDate = document.getElementById("mlDate");
  const mlFlightType = document.getElementById("mlFlightType");
  const mlSchedDate = document.getElementById("mlSchedDate");
  const mlDep = document.getElementById("mlDep");
  const mlStd = document.getElementById("mlStd");
  const mlArr = document.getElementById("mlArr");
  const mlSta = document.getElementById("mlSta");
  const mlOpDate = document.getElementById("mlOpDate");
  const mlOut = document.getElementById("mlOut");
  const mlOff = document.getElementById("mlOff");
  const mlEnroute = document.getElementById("mlEnroute");
  const mlOn = document.getElementById("mlOn");
  const mlIn = document.getElementById("mlIn");
  const mlCtot = document.getElementById("mlCtot");
  const mlActDate = document.getElementById("mlActDate");
  const mlActOut = document.getElementById("mlActOut");
  const mlActOff = document.getElementById("mlActOff");
  const mlActOn = document.getElementById("mlActOn");
  const mlActIn = document.getElementById("mlActIn");
  const mlBlock = document.getElementById("mlBlock");
  const mlEpax = document.getElementById("mlEpax");
  const mlApax = document.getElementById("mlApax");
  const mlCargo = document.getElementById("mlCargo");
  const mlRemark = document.getElementById("mlRemark");
  let lineRegistrationCache = null;
  let flightTypeCache = null;
  let registrationCatalogCache = null;
  let activeEnvisionEnv = initialEnvisionEnvKey;
  const ENV_STORAGE_KEY = "new_gantt_envision_env";
  const LOCATION_FILTER_STORAGE_KEY = "new_gantt_location_filter";
  const envisionFlightDetailCache = new Map();
  let modifyLegFlight = null;
  let modifyLegNote = null;
  let modifyLegFlightTypeOriginalId = null;
  let modifyLegRawFlight = null;

  const feFlightStatusId = document.getElementById("feFlightStatusId");
  const fePlannedFlightTime = document.getElementById("fePlannedFlightTime");
  const feDepartureEstimate = document.getElementById("feDepartureEstimate");
  const feDepartureActual = document.getElementById("feDepartureActual");
  const feDepartureTakeOff = document.getElementById("feDepartureTakeOff");
  const feArrivalEstimate = document.getElementById("feArrivalEstimate");
  const feArrivalLanded = document.getElementById("feArrivalLanded");
  const feArrivalActual = document.getElementById("feArrivalActual");
  const feCalculatedTakeOffTime = document.getElementById("feCalculatedTakeOffTime");

  const feRegIgnoreValidations = document.getElementById("feRegIgnoreValidations");
  const feRegLineId = document.getElementById("feRegLineId");
  const feRegCrewPositions = document.getElementById("feRegCrewPositions");

  const feCancelLineId = document.getElementById("feCancelLineId");
  const feCancelCodeId = document.getElementById("feCancelCodeId");
  const feCancelRemarks = document.getElementById("feCancelRemarks");

  const feDivertPlaceId = document.getElementById("feDivertPlaceId");
  const feDivertArrivalEstimate = document.getElementById("feDivertArrivalEstimate");
  const feDivertRemarks = document.getElementById("feDivertRemarks");

  const feDelayRecordId = document.getElementById("feDelayRecordId");
  const feDelayIsArrival = document.getElementById("feDelayIsArrival");
  const feDelayCodeId = document.getElementById("feDelayCodeId");
  const feDelayCode = document.getElementById("feDelayCode");
  const feDelayCodeDescription = document.getElementById("feDelayCodeDescription");
  const feDelayMinutes = document.getElementById("feDelayMinutes");
  const feDelayRemarks = document.getElementById("feDelayRemarks");

  const statFlights = document.getElementById("statFlights");
  const statPax = document.getElementById("statPax");
  const statNoApg = document.getElementById("statNoApg");
  const statBags = document.getElementById("statBags");

  const minuteInDay = 24 * 60;
  // Wider default hour band so 30–60 min turnarounds remain readable.
  let pxPerMinute = 2.6;
  const airportLabelPadPx = 22;
  const minAirportLabelSpanPx = 74;
  let windowStartMin = 0;
  let windowEndMin = minuteInDay;
  let flights = [];
  let flightDataReady = !isBriefingView;
  let briefingLoadedDays = 0;
  let crewSearchQueued = false;
  let lastBriefingRefreshAt = null;
  let briefingRefreshTimer = null;
  let briefingFreshnessTimer = null;
  let briefingOfflineMode = false;
  let deferredInstallPrompt = null;
  let timer = null;
  let cargoRevisionTimer = null;
  let selectedId = null;
  let selectedFlight = null;
  let seatBagWeightFlight = null;
  let seatBagWeightSeatCodes = [];
  let seatBagWeightMode = "seatbag";
  let freightHoldWeightRow = null;
  let seatBagEditingId = "";
  let charterManifestFlight = null;
  let charterManifestRows = [];
  let axisScrollEl = null;
  let hasUserZoom = false;
  let editingFlight = null;
  let editInitialByAction = {};
  const regDefectsCache = new Map();
  const regMaintenanceCache = new Map();
  const apgCargoStationsCache = new Map();
  const apgCargoAllocationsCache = new Map();
  const apgAtrRowFreightCache = new Map();
  const freightUrlTemplate = app.dataset.freightUrlTemplate || "";
  const cargoAllocationUrlTemplate = app.dataset.cargoAllocationUrlTemplate || "";
  const freightSettingsUrl = app.dataset.freightSettingsUrl || "";
  const seatBagExitRowsUrl = app.dataset.seatBagExitRowsUrl || "";

  function freightUrl(f) {
    return freightUrlTemplate.replace("__FLIGHT__", encodeURIComponent(String(f?.envision_flight_id || "")));
  }

  function cargoAllocationUrl(f) {
    return cargoAllocationUrlTemplate.replace("__FLIGHT__", encodeURIComponent(String(f?.envision_flight_id || "")));
  }

  function applyPersistedCargoAllocation(f, data) {
    const savedHolds = new Map((data.allocations || []).map((row) => [String(row.label || ""), row]));
    (f.apgCargoAllocations || []).forEach((row) => {
      const saved = savedHolds.get(String(row.label || ""));
      if (!saved) return;
      row.baggage_kg = Number(saved.baggage_kg || 0);
      row.freight_kg = Number(saved.freight_kg || 0);
    });
    const savedRows = new Map((data.atr_rows || []).map((row) => [String(row.label || ""), row]));
    (f.apgAtrRowFreightAllocations || []).forEach((row) => {
      const saved = savedRows.get(String(row.label || ""));
      if (!saved) return;
      row.left_freight_kg = Number(saved.left_freight_kg || 0);
      row.right_freight_kg = Number(saved.right_freight_kg || 0);
    });
    f.jumpseatOccupied = Boolean(data.jumpseat_occupied);
    f.jumpseatStateSet = data.jumpseat_name != null || f.jumpseatOccupied;
    f.jumpseatName = data.jumpseat_name || "";
    f.jumpseatPassenger = data.jumpseat_passenger || null;
    f.jumpseatWeightKg = Number(data.jumpseat_weight_kg ?? 86);
    f.cargoAllocationRevision = Number(data.revision || 0);
    f.cargoAllocationStale = false;
    cacheCargoAllocationsForFlight(f);
  }

  async function fetchPersistedCargoAllocation(f, { apply = false } = {}) {
    if (!f?.envision_flight_id || !cargoAllocationUrlTemplate) return null;
    const resp = await fetch(cargoAllocationUrl(f), { headers: { Accept: "application/json" } });
    const data = await resp.json();
    if (!resp.ok || data.ok === false) throw new Error(data.error || "Unable to load saved cargo weights");
    if (apply) applyPersistedCargoAllocation(f, data);
    return data;
  }

  async function persistCargoAllocation(f) {
    if (!f?.envision_flight_id || !cargoAllocationUrlTemplate) return;
    const body = {
      expected_revision: Number(f.cargoAllocationRevision || 0),
      jumpseat_occupied: Boolean(f.jumpseatOccupied),
      allocations: (f.apgCargoAllocations || []).map((row) => ({ label: row.label, baggage_kg: Number(row.baggage_kg || 0), freight_kg: Number(row.freight_kg || 0) })),
      atr_rows: (f.apgAtrRowFreightAllocations || []).map((row) => ({ label: row.label, left_freight_kg: Number(row.left_freight_kg || 0), right_freight_kg: Number(row.right_freight_kg || 0) })),
    };
    const resp = await fetch(cargoAllocationUrl(f), { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    const data = await resp.json();
    if (resp.status === 409 || data.stale) {
      f.cargoAllocationStale = true;
      if (selectedFlight === f) renderCargoEditor(f);
      throw new Error(data.error || "Cargo weights were updated on another device. Refresh before saving.");
    }
    if (!resp.ok || data.ok === false) throw new Error(data.error || "Unable to save cargo weights");
    f.cargoAllocationRevision = Number(data.revision || 0);
    f.cargoAllocationStale = false;
  }

  async function populateFreightAllocation(f, force = false) {
    if (!f?.envision_flight_id || (!force && f.freightAllocationLoaded)) return;
    const resp = await fetch(freightUrl(f));
    const data = await resp.json();
    if (!resp.ok || data.ok === false) throw new Error(data.error || "Unable to load cargo allocation");
    f.freightAllocation = data;
    f.freightAllocationLoaded = true;
  }

  function setupCargoRevisionTimer() {
    if (cargoRevisionTimer) clearInterval(cargoRevisionTimer);
    cargoRevisionTimer = setInterval(async () => {
      const f = selectedFlight;
      if (!cargoDialog?.open || !f?.envision_flight_id || f.cargoAllocationStale) return;
      try {
        const [cargoData, freightResp] = await Promise.all([
          fetchPersistedCargoAllocation(f),
          fetch(freightUrl(f), { headers: { Accept: "application/json" } }),
        ]);
        const freightData = await freightResp.json();
        if (!freightResp.ok || freightData.ok === false) return;
        const cargoNewer = Number(cargoData?.revision || 0) > Number(f.cargoAllocationRevision || 0);
        const freightNewer = Number(freightData.revision || 0) > Number(f.freightAllocation?.revision || 0);
        if (cargoNewer || freightNewer) {
          f.cargoAllocationStale = true;
          renderCargoEditor(f);
        }
      } catch (err) {
        console.warn("Cargo revision check failed", err);
      }
    }, 10000);
  }
  const apgCargoWeightSummaryCache = new Map();
  let showMaintenance = true;
  let liveNowTimer = null;
  let movementFlight = null;
  let movementInitial = null;
  let movementMode = "dep";
  let currentTimeZone = "Pacific/Auckland";
  let selectedLocationFilter = "";
  const DELAY_CODE_META = {
    "01": { id: 94, description: "Planned schedule deviation for regular flights" },
    "02": { id: 95, description: "Planned schedule deviation for charter flights" },
    "03": { id: 96, description: "Late bus" },
    "11": { id: 9, description: "Late check-in, acceptance after deadline" },
    "12": { id: 10, description: "Late check-in, congestion in check-in" },
    "13": { id: 98, description: "Check-in error passenger and/or baggage" },
    "14": { id: 99, description: "Oversales booking error" },
    "15": { id: 14, description: "Boarding discrepancies/paging/missing check-in passenger" },
    "16": { id: 16, description: "Commercial publicity/passenger convenience/VIP/Press/TV" },
    "17": { id: 17, description: "Catering order late/incorrect" },
    "18": { id: 18, description: "Baggage processing/sorting" },
    "21": { id: 19, description: "Cargo documentation errors" },
    "22": { id: 20, description: "Late positioning of cargo" },
    "23": { id: 21, description: "Late acceptance of cargo" },
    "24": { id: 22, description: "Inadequate cargo packing/quantity" },
    "25": { id: 23, description: "Oversells, cargo booking error" },
    "26": { id: 24, description: "Late cargo preparation in warehouse" },
    "27": { id: 25, description: "Mail documentation errors" },
    "28": { id: 26, description: "Late mail positioning" },
    "29": { id: 101, description: "Late mail acceptance" },
    "31": { id: 27, description: "Aircraft documentation late/inaccurate" },
    "32": { id: 28, description: "Loading/unloading staff or process delay" },
    "33": { id: 29, description: "Loading equipment lack/breakdown" },
    "34": { id: 30, description: "Servicing equipment/staff delay" },
    "35": { id: 31, description: "Aircraft cleaning" },
    "36": { id: 32, description: "Fueling/defueling" },
    "37": { id: 33, description: "Catering late delivery/loading" },
    "38": { id: 34, description: "ULD lack/serviceability" },
    "39": { id: 35, description: "Technical equipment lack/breakdown" },
    "41": { id: 36, description: "Aircraft defects" },
    "42": { id: 37, description: "Scheduled maintenance late release" },
    "43": { id: 38, description: "Non-scheduled maintenance/additional work" },
    "44": { id: 39, description: "Spares/maintenance equipment delay" },
    "45": { id: 40, description: "AOG spares to another station" },
    "46": { id: 41, description: "Aircraft change technical reasons" },
    "47": { id: 44, description: "No planned standby aircraft (technical)" },
    "48": { id: 102, description: "Scheduled cabin configuration/version adjustments" },
    "51": { id: 45, description: "Damage in flight ops" },
    "52": { id: 46, description: "Damage during ground ops" },
    "55": { id: 48, description: "Departure control" },
    "56": { id: 49, description: "Cargo preparation/documentation" },
    "57": { id: 50, description: "Flight plans" },
    "58": { id: 51, description: "Other automated systems" },
    "59": { id: 103, description: "Operational requirements fuel/load alteration" },
    "60": { id: 104, description: "Late crew boarding/departure procedures" },
    "61": { id: 52, description: "Flight plan/documentation late completion/change" },
    "62": { id: 53, description: "Operational requirements fuel/load alteration" },
    "63": { id: 56, description: "Late crew boarding/departure procedures" },
    "64": { id: 105, description: "Flight deck crew shortage/sickness/FTL" },
    "65": { id: 106, description: "Flight deck crew special request non-operational" },
    "66": { id: 107, description: "Late cabin crew boarding/departure" },
    "67": { id: 119, description: "Cabin crew shortage/sickness/FTL" },
    "71": { id: 62, description: "Departure station below limits" },
    "72": { id: 63, description: "Destination station below limits" },
    "73": { id: 64, description: "Alternate station below limits" },
    "74": { id: 65, description: "Enroute headwind/rerouting/weather avoidance" },
    "75": { id: 66, description: "De-icing/de-snowing aircraft" },
    "76": { id: 67, description: "Runway/taxiway snow/ice/water/sand removal" },
    "77": { id: 68, description: "Ground handling impacted by weather" },
    "81": { id: 7, description: "ATFM due to ATC en-route demand/capacity" },
    "82": { id: 108, description: "ATFM due to ATC staff/equipment en-route" },
    "83": { id: 109, description: "ATFM due to destination restrictions" },
    "84": { id: 110, description: "ATFM due to destination weather" },
    "85": { id: 88, description: "Departure airport restrictions" },
    "86": { id: 89, description: "Immigration/customs/health" },
    "87": { id: 90, description: "Airport facilities/stands/ramp congestion" },
    "88": { id: 91, description: "Destination restrictions with/without ATFM" },
    "89": { id: 111, description: "Departure restrictions ATS/startup/pushback" },
    "91": { id: 112, description: "Load connection awaiting another flight" },
    "92": { id: 113, description: "Through check-in error passenger/baggage" },
    "93": { id: 92, description: "Aircraft rotation late arrival previous sector" },
    "94": { id: 114, description: "Cabin crew rotation awaiting another flight" },
    "95": { id: 115, description: "Crew rotation awaiting another flight" },
    "96": { id: 116, description: "Ops control reroute/diversion/a/c change" },
    "97": { id: 117, description: "Industrial action own airline" },
    "98": { id: 118, description: "Industrial action outside own airline" },
    "99": { id: 93, description: "Other reason not matching above codes" },
  };

  function setBoardLoading(isLoading) {
    if (!boardSpinner) return;
    boardSpinner.hidden = !isLoading;
  }

  function normalizeStationCode(value) {
    return String(value || "").trim().toUpperCase();
  }

  function getVisibleFlights() {
    const code = normalizeStationCode(selectedLocationFilter);
    if (!code) return flights;
    return flights.filter((f) => normalizeStationCode(f.dep) === code || normalizeStationCode(f.ades) === code);
  }

  function populateLocationFilterOptions() {
    if (!locationFilter) return;
    const stations = Array.from(new Set(
      flights.flatMap((f) => [normalizeStationCode(f.dep), normalizeStationCode(f.ades)]).filter(Boolean)
    )).sort((a, b) => a.localeCompare(b));
    const current = normalizeStationCode(selectedLocationFilter);
    locationFilter.innerHTML = ['<option value="">All Stations</option>']
      .concat(stations.map((code) => `<option value="${escapeHtml(code)}">${escapeHtml(code)}</option>`))
      .join("");
    if (current && stations.includes(current)) {
      locationFilter.value = current;
    } else {
      selectedLocationFilter = "";
      locationFilter.value = "";
      localStorage.removeItem(LOCATION_FILTER_STORAGE_KEY);
    }
  }

  function showMessage(text, isError) {
    if (!loadMessage) return;
    if (!text) {
      loadMessage.hidden = true;
      loadMessage.textContent = "";
      loadMessage.classList.remove("error");
      return;
    }
    loadMessage.hidden = false;
    loadMessage.textContent = text;
    loadMessage.classList.toggle("error", !!isError);
  }

  function setActionsEnabled(enabled) {
    [btnPaxList, btnCargo, btnCargoTest, btnPreviewManifest, btnSubmitApg, btnResetApg, btnSeatmap, btnMovementMsg, btnCharterManifest].forEach((b) => {
      if (b) b.disabled = !enabled;
    });
    if (btnCharterManifest && enabled) {
      btnCharterManifest.disabled = !canUseCharterManifest(selectedFlight);
    }
  }

  function withBusy(button, label, fn) {
    return async function () {
      if (!button) return;
      const original = button.textContent;
      button.disabled = true;
      button.textContent = label;
      try {
        await fn();
      } finally {
        button.disabled = false;
        button.textContent = original;
      }
    };
  }

  function getActiveTimeZone() {
    if (currentTimeZone === "__browser__") return Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
    return currentTimeZone || "Pacific/Auckland";
  }

  function getSelectedDayParts() {
    const v = dayInput && dayInput.value ? dayInput.value : app.dataset.day;
    const [y, m, d] = String(v).split("-").map((x) => Number(x));
    return { y, m, d };
  }

  function getRowLabelWidth() {
    const axisLabel = axisEl ? axisEl.querySelector(".axis-label") : null;
    if (axisLabel && axisLabel.offsetWidth) return axisLabel.offsetWidth;
    const rowLabel = rowsEl ? rowsEl.querySelector(".row-label") : null;
    if (rowLabel && rowLabel.offsetWidth) return rowLabel.offsetWidth;
    return 240;
  }

  function getZonedParts(isoString, tz) {
    if (!isoString) return null;
    const d = new Date(isoString);
    if (Number.isNaN(d.getTime())) return null;
    const dtf = new Intl.DateTimeFormat("en-CA", {
      timeZone: tz,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      hourCycle: "h23",
    });
    const p = dtf.formatToParts(d);
    const get = (t) => Number((p.find((x) => x.type === t) || {}).value || 0);
    return { y: get("year"), m: get("month"), d: get("day"), hh: get("hour"), mm: get("minute") };
  }

  function fmtTime(isoString) {
    if (!isoString) return "-";
    const d = new Date(isoString);
    if (Number.isNaN(d.getTime())) return "-";
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hour12: false, timeZone: getActiveTimeZone() });
  }

  function getNowMinuteForSelectedDay() {
    const nowIso = new Date().toISOString();
    const tz = getActiveTimeZone();
    const now = getZonedParts(nowIso, tz);
    const day = getSelectedDayParts();
    if (!now || !day.y || !day.m || !day.d) return null;
    if (now.y !== day.y || now.m !== day.m || now.d !== day.d) return null;
    return now.hh * 60 + now.mm;
  }

  function hideCrosshairs() {
    if (crosshairV) crosshairV.hidden = true;
    if (crosshairH) crosshairH.hidden = true;
  }

  function updateLiveNowBar() {
    if (!liveNowBar || !liveNowLabel || !rowsEl || !boardEl) return;
    const minute = getNowMinuteForSelectedDay();
    const labelWidth = getRowLabelWidth();
    if (minute === null || minute < windowStartMin || minute > windowEndMin) {
      liveNowBar.hidden = true;
      liveNowLabel.hidden = true;
      return;
    }
    const x = labelWidth + minuteToPx(minute) - rowsEl.scrollLeft;
    liveNowBar.style.left = `${x}px`;
    liveNowBar.hidden = false;
    liveNowLabel.hidden = true;
  }

  function flightCode(f) {
    const des = String(f.designator || "").toUpperCase().trim();
    const raw = String(f.flight_number || "").toUpperCase().replace(/\s+/g, "");
    if (!raw) return des;
    if (des && raw.startsWith(des)) return raw;
    const digits = (raw.match(/(\d+)$/) || [null, raw])[1] || raw;
    return des ? `${des}${digits}` : raw;
  }

  function flightNumberOnly(f) {
    const des = String(f.designator || "").toUpperCase().trim();
    const raw = String(f.flight_number || "").toUpperCase().replace(/\s+/g, "");
    if (des && raw.startsWith(des)) return raw.slice(des.length) || raw;
    return (raw.match(/(\d+)$/) || [null, raw])[1] || raw;
  }

  function isCharterFlight(f) {
    const text = `${f?.service_type || ""} ${f?.flight_type || ""}`.toLowerCase();
    return text.includes("charter");
  }

  function applyCabinCrewRestriction(restricted) {
    isCabinCrewRestricted = Boolean(restricted);
    [btnCargo, btnCargoTest, btnCharterManifest, btnResetApg, btnSeatmap, btnMovementMsg, btnSubmitApg]
      .forEach((button) => {
        if (button) button.hidden = isCabinCrewRestricted;
      });
  }

  function isCabinCrewRole(role) {
    const value = String(role || "").trim().toUpperCase();
    return value === "FA" || value.includes("CABIN CREW") || value.includes("FLIGHT ATTENDANT");
  }

  function applySignedInCrewRoleRestriction(items, crewCode) {
    if (!signedInCrewCode || signedInCrewCode !== crewCode) return;
    const signedInRole = (items || []).flatMap((flight) => flight.crew || [])
      .find((crewMember) => String(crewMember.employee_no || "").trim().toUpperCase() === signedInCrewCode)?.position;
    if (isCabinCrewRole(signedInRole)) applyCabinCrewRestriction(true);
  }

  function isFullFreighterFlight(f) {
    const text = `${f?.service_type || ""} ${f?.flight_type || ""}`.trim().toLowerCase();
    return /\bfreight(?:er)?\b/.test(text);
  }

  function cargoStationsForFlight(f, stations) {
    return (Array.isArray(stations) ? stations : [])
      .filter((st) => isApgCargoStationLabel(st.label));
  }

  function canUseCharterManifest(f) {
    return Boolean(f?.envision_flight_id) && isCharterFlight(f);
  }

  function toLocalInputValue(iso) {
    if (!iso) return "";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return "";
    const pad = (n) => String(n).padStart(2, "0");
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }

  function toIsoFromLocalInput(value) {
    if (!value) return null;
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return null;
    return d.toISOString();
  }

  function hmFromIso(iso) {
    if (!iso) return "";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return "";
    const pad = (n) => String(n).padStart(2, "0");
    return `${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }

  function ymdFromIso(iso) {
    if (!iso) return "";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return "";
    const pad = (n) => String(n).padStart(2, "0");
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
  }

  function parseHmToMinutes(hm) {
    if (!hm || !/^\d{1,2}:\d{2}$/.test(hm)) return null;
    const [h, m] = hm.split(":").map(Number);
    if (Number.isNaN(h) || Number.isNaN(m)) return null;
    return h * 60 + m;
  }

  function movementState() {
    return {
      mode: movementMode,
      etd: mvEtd ? mvEtd.value : "",
      eta: mvEta ? mvEta.value : "",
      dep_date: mvDepDate ? mvDepDate.value : "",
      arr_date: mvArrDate ? mvArrDate.value : "",
      offblocks: mvOffblocks ? mvOffblocks.value : "",
      landing: mvLanding ? mvLanding.value : "",
      airborne: mvAirborne ? mvAirborne.value : "",
      onchocks: mvOnchocks ? mvOnchocks.value : "",
      delays: collectMovementDelays().rows,
    };
  }

  function setMovementMode(mode) {
    movementMode = mode === "arr" ? "arr" : "dep";
    if (mvModeDep) mvModeDep.classList.toggle("active", movementMode === "dep");
    if (mvModeArr) mvModeArr.classList.toggle("active", movementMode === "arr");

    const depOnly = [mvEtd, mvDepDate, mvOffblocks, mvAirborne];
    const arrOnly = [mvEta, mvArrDate, mvLanding, mvOnchocks];
    depOnly.forEach((el) => {
      if (!el) return;
      el.disabled = movementMode !== "dep";
      const wrap = el.closest(".ctrl");
      if (wrap) wrap.style.display = movementMode === "dep" ? "" : "none";
    });
    arrOnly.forEach((el) => {
      if (!el) return;
      el.disabled = movementMode !== "arr";
      const wrap = el.closest(".ctrl");
      if (wrap) wrap.style.display = movementMode === "arr" ? "" : "none";
    });
    if (mvDelaySection) mvDelaySection.style.display = movementMode === "dep" ? "" : "none";
    if (movementResult) movementResult.textContent = "";
    if (movementMode === "dep") recalcMovementDelay();
  }

  function addMovementDelayRow(row = {}) {
    if (!mvDelayRows) return;
    const tr = document.createElement("tr");
    tr.dataset.delayId = row.id != null && row.id !== "" ? String(row.id) : "";
    tr.innerHTML = `
      <td><input class="form-control form-control-sm mv-delay-code" type="text" maxlength="2" value="${row.code || row.delayCode || ""}"></td>
      <td><input class="form-control form-control-sm mv-delay-mins" type="number" min="0" step="1" value="${row.delayMinutes || ""}"></td>
      <td class="mv-delay-desc">${row.description || row.delayCodeDescription || ""}</td>
      <td><input class="form-control form-control-sm mv-delay-remark" type="text" value="${row.remarks || row.comment || ""}"></td>
      <td><button type="button" class="btn btn-ghost mv-delay-del">Remove</button></td>
    `;
    const codeInput = tr.querySelector(".mv-delay-code");
    const minsInput = tr.querySelector(".mv-delay-mins");
    const delBtn = tr.querySelector(".mv-delay-del");
    const descEl = tr.querySelector(".mv-delay-desc");

    function syncCode() {
      let code = String(codeInput.value || "").replace(/\D/g, "").slice(0, 2);
      codeInput.value = code;
      const lookup = code.length === 1 ? `0${code}` : code;
      const meta = DELAY_CODE_META[lookup];
      descEl.textContent = meta ? meta.description : (code ? "Unknown delay code" : "");
      recalcMovementDelay();
    }

    codeInput.addEventListener("input", syncCode);
    minsInput.addEventListener("input", recalcMovementDelay);
    delBtn.addEventListener("click", () => { tr.remove(); recalcMovementDelay(); });

    mvDelayRows.appendChild(tr);
    syncCode();
  }

  function collectMovementDelays() {
    const rows = [];
    let total = 0;
    let hasInvalid = false;
    if (!mvDelayRows) return { rows, total, hasInvalid };
    mvDelayRows.querySelectorAll("tr").forEach((tr) => {
      const delayIdRaw = tr.dataset.delayId || "";
      const codeInput = tr.querySelector(".mv-delay-code");
      const minsInput = tr.querySelector(".mv-delay-mins");
      const remarkInput = tr.querySelector(".mv-delay-remark");
      let code = String(codeInput?.value || "").replace(/\D/g, "").slice(0, 2);
      const mins = Number(minsInput?.value || 0);
      const comment = String(remarkInput?.value || "").trim();
      if (!code && !mins) return;
      const lookup = code.length === 1 ? `0${code}` : code;
      const meta = DELAY_CODE_META[lookup];
      if (!meta || !Number.isFinite(mins) || mins <= 0) {
        hasInvalid = true;
        return;
      }
      total += mins;
      let id = null;
      if (delayIdRaw !== "") {
        const parsed = Number(delayIdRaw);
        id = Number.isFinite(parsed) ? parsed : null;
      }
      rows.push({
        id,
        code: lookup,
        delayCodeId: meta.id,
        delayCode: lookup,
        delayCodeDescription: meta.description,
        delayMinutes: mins,
        isArrival: false,
        comment,
        remarks: comment,
      });
    });
    return { rows, total, hasInvalid };
  }

  function requiredMovementDelayMinutes() {
    if (!movementFlight || movementMode !== "dep") return 0;
    const stdHm = hmFromIso(movementFlight.std_sched_nz || movementFlight.std_nz);
    const offHm = mvOffblocks ? mvOffblocks.value : "";
    const stdMin = parseHmToMinutes(stdHm);
    const offMin = parseHmToMinutes(offHm);
    if (stdMin === null || offMin === null) return 0;
    const diff = offMin - stdMin;
    return diff > 15 ? diff : 0;
  }

  function recalcMovementDelay() {
    if (movementMode !== "dep") return;
    const required = requiredMovementDelayMinutes();
    const { total, rows } = collectMovementDelays();
    const remaining = Math.max(0, required - total);
    if (mvDelayRequired) mvDelayRequired.textContent = String(required);
    if (mvDelayAllocated) mvDelayAllocated.textContent = String(total);
    if (mvDelayRemaining) mvDelayRemaining.textContent = String(remaining);
    if (mvAddDelay) mvAddDelay.disabled = required <= 0;
    if (mvDelaySection) mvDelaySection.style.display = (required > 0 || rows.length > 0) ? "" : "none";
    if (movementSubmit) movementSubmit.disabled = required > 0 && total > required;
    if (movementResult && required > 0 && total > required) {
      movementResult.textContent = `Allocated delay (${total}) exceeds required delay (${required}).`;
    } else if (movementResult && movementResult.textContent && movementResult.textContent.startsWith("Allocated delay")) {
      movementResult.textContent = "";
    }
  }

  async function openMovementDialog() {
    if (!selectedFlight || !movementDialog) return;
    movementFlight = selectedFlight;
    if (movementTitle) {
      movementTitle.textContent = `Movement Message - ${flightCode(movementFlight)} (${movementFlight.envision_flight_id})`;
    }

    if (mvEtd) mvEtd.value = hmFromIso(movementFlight.std_nz);
    if (mvEta) mvEta.value = hmFromIso(movementFlight.sta_nz);
    if (mvDepDate) mvDepDate.value = ymdFromIso(movementFlight.std_sched_nz || movementFlight.std_nz) || dayInput.value || "";
    if (mvArrDate) mvArrDate.value = ymdFromIso(movementFlight.sta_sched_nz || movementFlight.sta_nz) || dayInput.value || "";
    if (mvOffblocks) mvOffblocks.value = hmFromIso(movementFlight.dep_actual_nz);
    if (mvLanding) mvLanding.value = hmFromIso(movementFlight.arr_actual_nz);
    if (mvOnchocks) mvOnchocks.value = hmFromIso(movementFlight.arr_actual_nz);
    if (mvAirborne) mvAirborne.value = "";
    if (movementResult) movementResult.textContent = "";
    if (movementSubmit) movementSubmit.disabled = false;
    if (mvDelayRows) mvDelayRows.innerHTML = "";

    if (movementFlight.envision_flight_id) {
      const detail = await fetchEnvisionFlightDetail(movementFlight.envision_flight_id);
      const hm = detail?.local_hm || null;
      if (hm) {
        if (mvOffblocks && hm.departureActual) mvOffblocks.value = hm.departureActual;
        if (mvAirborne && hm.departureTakeOff) mvAirborne.value = hm.departureTakeOff;
        if (mvLanding && hm.arrivalLanded) mvLanding.value = hm.arrivalLanded;
        if (mvOnchocks && hm.arrivalActual) mvOnchocks.value = hm.arrivalActual;
      }
    }

    const existingDelays = Array.isArray(movementFlight.delays)
      ? movementFlight.delays.filter((d) => !d.isArrival)
      : [];
    if (existingDelays.length) {
      existingDelays.forEach((d) => addMovementDelayRow(d));
    } else {
      addMovementDelayRow();
    }
    setMovementMode("dep");
    movementInitial = movementState();
    movementDialog.showModal();
  }

  async function submitMovementMessage() {
    if (!movementFlight || !saveTimesUrl) return;
    const now = movementState();
    if (samePayload(now, movementInitial || {})) {
      if (movementResult) movementResult.textContent = "No changes detected. Nothing sent to Envision.";
      return;
    }

    const depChanged = !samePayload(
      { etd: now.etd, dep_date: now.dep_date, offblocks: now.offblocks, airborne: now.airborne, delays: now.delays },
      { etd: movementInitial?.etd || "", dep_date: movementInitial?.dep_date || "", offblocks: movementInitial?.offblocks || "", airborne: movementInitial?.airborne || "", delays: movementInitial?.delays || [] },
    );
    const arrChanged = !samePayload(
      { eta: now.eta, arr_date: now.arr_date, landing: now.landing, onchocks: now.onchocks },
      { eta: movementInitial?.eta || "", arr_date: movementInitial?.arr_date || "", landing: movementInitial?.landing || "", onchocks: movementInitial?.onchocks || "" },
    );

    const req = requiredMovementDelayMinutes();
    const delayInfo = collectMovementDelays();
    if (movementMode === "dep" && req > 0) {
      if (delayInfo.hasInvalid) {
        if (movementResult) movementResult.textContent = "Invalid delay row(s). Use known 2-digit delay codes and minutes > 0.";
        return;
      }
      if (delayInfo.total > req) {
        if (movementResult) movementResult.textContent = `Allocated delay (${delayInfo.total}) exceeds required delay (${req}).`;
        return;
      }
    }

    if (movementSubmit) {
      movementSubmit.disabled = true;
      movementSubmit.textContent = "Saving...";
    }

    const out = [];
    try {
      if (movementMode === "dep" && depChanged) {
        const depPayload = {
          mode: "dep",
          envision_flight_id: movementFlight.envision_flight_id,
          std_sched: movementFlight.std_sched_nz,
          dep_date: now.dep_date || null,
          etd: now.etd || null,
          offblocks: now.offblocks || null,
          airborne: now.airborne || null,
          delays: delayInfo.rows,
        };
        const depResp = await fetch(saveTimesUrl, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(depPayload),
        });
        const depJson = await depResp.json();
        out.push({ mode: "dep", ok: depResp.ok && depJson.ok, response: depJson });
        if (!depResp.ok || !depJson.ok) throw new Error(depJson.error || "Departure save failed");
      }
      if (movementMode === "arr" && arrChanged) {
        const arrPayload = {
          mode: "arr",
          envision_flight_id: movementFlight.envision_flight_id,
          sta_sched: movementFlight.sta_sched_nz,
          arr_date: now.arr_date || null,
          eta: now.eta || null,
          landing: now.landing || null,
          onchocks: now.onchocks || null,
          delays: [],
        };
        const arrResp = await fetch(saveTimesUrl, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(arrPayload),
        });
        const arrJson = await arrResp.json();
        out.push({ mode: "arr", ok: arrResp.ok && arrJson.ok, response: arrJson });
        if (!arrResp.ok || !arrJson.ok) throw new Error(arrJson.error || "Arrival save failed");
      }
      movementInitial = now;
      if (movementResult) movementResult.textContent = JSON.stringify({ ok: true, updates: out }, null, 2);
      // Do not block button reset on a background refresh request.
      loadData({ showSpinner: false, force: true }).catch((err) => {
        console.warn("Background refresh after movement save failed", err);
      });
    } catch (e) {
      if (movementResult) movementResult.textContent = JSON.stringify({ ok: false, error: e.message, updates: out }, null, 2);
    } finally {
      if (movementSubmit) {
        movementSubmit.disabled = false;
        movementSubmit.textContent = "OK";
      }
    }
  }

  function normalizeForCompare(value) {
    if (Array.isArray(value)) return value.map(normalizeForCompare);
    if (value && typeof value === "object") {
      return Object.keys(value).sort().reduce((acc, k) => {
        acc[k] = normalizeForCompare(value[k]);
        return acc;
      }, {});
    }
    return value;
  }

  function samePayload(a, b) {
    return JSON.stringify(normalizeForCompare(a)) === JSON.stringify(normalizeForCompare(b));
  }

  async function fetchEnvisionFlightDetail(flightId, { force = false } = {}) {
    const key = String(flightId || "");
    if (!key || !envisionFlightDetailUrl) return null;
    if (!force && envisionFlightDetailCache.has(key)) return envisionFlightDetailCache.get(key);
    try {
      const u = `${envisionFlightDetailUrl}?flight_id=${encodeURIComponent(key)}`;
      const resp = await fetch(u, { headers: { Accept: "application/json" } });
      const js = await resp.json();
      if (!resp.ok || !js.ok) return null;
      envisionFlightDetailCache.set(key, js);
      return js;
    } catch (_err) {
      return null;
    }
  }

  function defaultEditState(f, rawFlight) {
    const fid = Number(f?.envision_flight_id || 0);
    const raw = rawFlight || {};
    return {
      update_flight: {
        id: Number(raw.id || fid),
        flightStatusId: Number(raw.flightStatusId || 0),
        departureEstimate: raw.departureEstimate || null,
        departureActual: raw.departureActual || null,
        departureTakeOff: raw.departureTakeOff || null,
        arrivalEstimate: raw.arrivalEstimate || null,
        arrivalLanded: raw.arrivalLanded || null,
        arrivalActual: raw.arrivalActual || null,
        plannedFlightTime: Number(raw.plannedFlightTime || 0),
        calculatedTakeOffTime: raw.calculatedTakeOffTime || null,
      },
      change_registration: {
        ignoreValidations: true,
        flightId: fid,
        lineId: 0,
        crewPositions: [{ id: 0, employeeId: 0, crewPositionId: 0 }],
      },
      cancel: {
        flightId: fid,
        cancelledLineId: 0,
        cancelCodeId: 0,
        remarks: "",
      },
      divert: {
        flightId: fid,
        divertedPlaceId: 0,
        arrivalEstimate: raw.arrivalEstimate || null,
        remarks: "",
      },
      delay_get: {
        delayId: "",
      },
      delay_put: {
        delayId: "",
        id: 0,
        flightId: fid,
        isArrival: true,
        delayCodeId: 0,
        delayCode: "",
        delayCodeDescription: "",
        delayMinutes: 0,
        remarks: "",
      },
      delay_post: {
        delayId: "",
        id: 0,
        flightId: fid,
        isArrival: true,
        delayCodeId: 0,
        delayCode: "",
        delayCodeDescription: "",
        delayMinutes: 0,
        remarks: "",
      },
    };
  }

  function setVisibleActionSection(action) {
    flightEditSections.forEach((sec) => {
      const actions = String(sec.dataset.action || "").split(/\s+/).filter(Boolean);
      sec.classList.toggle("active", actions.includes(action));
    });
  }

  function setFormFromAction(action, payload) {
    if (flightEditResult) flightEditResult.textContent = "";
    setVisibleActionSection(action);
    if (!payload) return;
    if (flightEditDelayId) flightEditDelayId.value = payload.delayId || "";

    if (action === "update_flight") {
      feFlightStatusId.value = payload.flightStatusId ?? 0;
      fePlannedFlightTime.value = payload.plannedFlightTime ?? 0;
      feDepartureEstimate.value = toLocalInputValue(payload.departureEstimate);
      feDepartureActual.value = toLocalInputValue(payload.departureActual);
      feDepartureTakeOff.value = toLocalInputValue(payload.departureTakeOff);
      feArrivalEstimate.value = toLocalInputValue(payload.arrivalEstimate);
      feArrivalLanded.value = toLocalInputValue(payload.arrivalLanded);
      feArrivalActual.value = toLocalInputValue(payload.arrivalActual);
      feCalculatedTakeOffTime.value = toLocalInputValue(payload.calculatedTakeOffTime);
      return;
    }
    if (action === "change_registration") {
      feRegIgnoreValidations.checked = !!payload.ignoreValidations;
      feRegLineId.value = payload.lineId ?? 0;
      feRegCrewPositions.value = JSON.stringify(payload.crewPositions || [], null, 2);
      return;
    }
    if (action === "cancel") {
      feCancelLineId.value = payload.cancelledLineId ?? 0;
      feCancelCodeId.value = payload.cancelCodeId ?? 0;
      feCancelRemarks.value = payload.remarks || "";
      return;
    }
    if (action === "divert") {
      feDivertPlaceId.value = payload.divertedPlaceId ?? 0;
      feDivertArrivalEstimate.value = toLocalInputValue(payload.arrivalEstimate);
      feDivertRemarks.value = payload.remarks || "";
      return;
    }
    if (action === "delay_put" || action === "delay_post") {
      feDelayRecordId.value = payload.id ?? 0;
      feDelayIsArrival.checked = !!payload.isArrival;
      feDelayCodeId.value = payload.delayCodeId ?? 0;
      feDelayCode.value = payload.delayCode || "";
      feDelayCodeDescription.value = payload.delayCodeDescription || "";
      feDelayMinutes.value = payload.delayMinutes ?? 0;
      feDelayRemarks.value = payload.remarks || "";
    }
  }

  function readFormPayload(action) {
    if (!editingFlight) return { payload: {}, delayId: null };
    const fid = Number(editingFlight.envision_flight_id || 0);

    if (action === "update_flight") {
      return {
        delayId: null,
        payload: {
          id: fid,
          flightStatusId: Number(feFlightStatusId.value || 0),
          departureEstimate: toIsoFromLocalInput(feDepartureEstimate.value),
          departureActual: toIsoFromLocalInput(feDepartureActual.value),
          departureTakeOff: toIsoFromLocalInput(feDepartureTakeOff.value),
          arrivalEstimate: toIsoFromLocalInput(feArrivalEstimate.value),
          arrivalLanded: toIsoFromLocalInput(feArrivalLanded.value),
          arrivalActual: toIsoFromLocalInput(feArrivalActual.value),
          plannedFlightTime: Number(fePlannedFlightTime.value || 0),
          calculatedTakeOffTime: toIsoFromLocalInput(feCalculatedTakeOffTime.value),
        },
      };
    }
    if (action === "change_registration") {
      let crewPositions = [];
      try {
        crewPositions = JSON.parse(feRegCrewPositions.value || "[]");
      } catch (e) {
        throw new Error(`Crew Positions JSON is invalid: ${e.message}`);
      }
      return {
        delayId: null,
        payload: {
          ignoreValidations: !!feRegIgnoreValidations.checked,
          flightId: fid,
          lineId: Number(feRegLineId.value || 0),
          crewPositions,
        },
      };
    }
    if (action === "cancel") {
      return {
        delayId: null,
        payload: {
          flightId: fid,
          cancelledLineId: Number(feCancelLineId.value || 0),
          cancelCodeId: Number(feCancelCodeId.value || 0),
          remarks: feCancelRemarks.value || "",
        },
      };
    }
    if (action === "divert") {
      return {
        delayId: null,
        payload: {
          flightId: fid,
          divertedPlaceId: Number(feDivertPlaceId.value || 0),
          arrivalEstimate: toIsoFromLocalInput(feDivertArrivalEstimate.value),
          remarks: feDivertRemarks.value || "",
        },
      };
    }
    if (action === "delay_get") {
      const did = flightEditDelayId && flightEditDelayId.value ? Number(flightEditDelayId.value) : null;
      return { delayId: did, payload: { delayId: did || "" } };
    }
    const did = flightEditDelayId && flightEditDelayId.value ? Number(flightEditDelayId.value) : null;
    return {
      delayId: did,
      payload: {
        id: Number(feDelayRecordId.value || 0),
        flightId: fid,
        isArrival: !!feDelayIsArrival.checked,
        delayCodeId: Number(feDelayCodeId.value || 0),
        delayCode: feDelayCode.value || "",
        delayCodeDescription: feDelayCodeDescription.value || "",
        delayMinutes: Number(feDelayMinutes.value || 0),
        remarks: feDelayRemarks.value || "",
        delayId: did || "",
      },
    };
  }

  function refreshEditFormFromAction() {
    if (!editingFlight || !flightEditAction) return;
    const action = flightEditAction.value;
    setFormFromAction(action, editInitialByAction[action]);
  }

  async function openFlightEditDialog(f) {
    if (!flightEditDialog || !flightEditAction) return;
    editingFlight = f || null;
    if (!editingFlight) return;
    if (flightEditTitle) {
      flightEditTitle.textContent = `Envision Flight Update - ${flightCode(editingFlight)} (${editingFlight.envision_flight_id})`;
    }
    if (flightEditResult) flightEditResult.textContent = "Loading existing Envision data...";
    const detail = await fetchEnvisionFlightDetail(editingFlight.envision_flight_id);
    const raw = detail?.raw || null;
    editInitialByAction = defaultEditState(editingFlight, raw);
    flightEditAction.value = "update_flight";
    refreshEditFormFromAction();
    flightEditDialog.showModal();
  }

  async function openModifyLegDialog(f) {
    if (!modifyLegDialog) return;
    modifyLegFlight = f || null;
    modifyLegNote = null;
    modifyLegFlightTypeOriginalId = null;
    const code = flightCode(f);
    const day = String(dayInput?.value || app.dataset.day || "");
    const toHm = (iso) => hmFromIso(iso) || "";
    const toYmd = (iso) => ymdFromIso(iso) || day;
    const startIso = f.dep_actual_nz || f.std_nz || f.std_sched_nz || null;
    const endIso = f.arr_actual_nz || f.sta_nz || f.sta_sched_nz || null;
    const formatMinutesAsBlock = (mins) => {
      if (!Number.isFinite(mins) || mins <= 0) return "";
      return `${String(Math.floor(mins / 60)).padStart(2, "0")}:${String(Math.round(mins % 60)).padStart(2, "0")}`;
    };
    let actualBlockText = "";
    if (startIso && endIso) {
      const ms = (new Date(endIso)).getTime() - (new Date(startIso)).getTime();
      if (Number.isFinite(ms) && ms > 0) {
        actualBlockText = formatMinutesAsBlock(Math.round(ms / 60000));
      }
    }
    if (modifyLegTitle) {
      modifyLegTitle.textContent = `Modify Leg - ${code} (${f.envision_flight_id || "-"})`;
    }
    updateModifyLegNavButtons();
    const detail = await fetchEnvisionFlightDetail(f.envision_flight_id);
    const hm = detail?.local_hm || null;
    const rawFlight = detail?.raw || null;
    modifyLegRawFlight = rawFlight || null;
    const plannedBlockText = formatMinutesAsBlock(Number(rawFlight?.plannedFlightTime || f.planned_block || 0));

    if (mlReg) {
      populateLineRegistrations(f.reg || "");
    }
    if (mlAirline) mlAirline.value = "Air Chathams";
    if (mlFlightNo) mlFlightNo.value = code;
    if (mlDate) mlDate.value = day;
    await populateFlightTypes({
      selectedId: rawFlight?.flightTypeId,
      selectedText: rawFlight?.flightTypeDescription || rawFlight?.flightType || f.service_type || "Scheduled",
    });

    if (mlSchedDate) mlSchedDate.value = toYmd(f.std_sched_nz || f.std_nz);
    if (mlDep) mlDep.value = f.dep || "";
    if (mlStd) mlStd.value = toHm(f.std_sched_nz);
    if (mlArr) mlArr.value = f.ades || "";
    if (mlSta) mlSta.value = toHm(f.sta_sched_nz);

    if (mlOpDate) mlOpDate.value = toYmd(f.std_nz || f.std_sched_nz);
    if (mlOut) mlOut.value = toHm(f.std_nz);
    if (mlOff) mlOff.value = toHm(rawFlight?.calculatedTakeOffTime);
    if (mlEnroute) mlEnroute.value = plannedBlockText;
    if (mlOn) mlOn.value = toHm(f.sta_nz);
    if (mlIn) mlIn.value = `${toHm(f.dep_actual_nz) || "-"} / ${toHm(f.arr_actual_nz) || "-"}`;
    if (mlCtot) mlCtot.value = "";

    if (mlActDate) mlActDate.value = toYmd(f.dep_actual_nz || f.std_nz || f.std_sched_nz);
    if (mlActOut) mlActOut.value = (hm && hm.departureActual) || toHm(f.dep_actual_nz);
    if (mlActOff) mlActOff.value = (hm && hm.departureTakeOff) || toHm(f.dep_actual_nz);
    if (mlActOn) mlActOn.value = (hm && hm.arrivalLanded) || toHm(f.arr_actual_nz);
    if (mlActIn) mlActIn.value = (hm && hm.arrivalActual) || toHm(f.arr_actual_nz);
    if (mlBlock) mlBlock.value = actualBlockText || plannedBlockText;

    if (mlEpax) mlEpax.value = String(f.pax_count || 0);
    if (mlApax) mlApax.value = String(f.pax_count || 0);
    if (mlCargo) mlCargo.value = String(Math.round(Number(f.bags_kg || 0)));
    if (mlRemark) mlRemark.value = "";

    const notes = await fetchFlightNotes(f.envision_flight_id);
    if (notes.length) {
      const preferred = notes.find((n) => String(n.noteType || "").toUpperCase().includes("TOCC")) || notes[0];
      modifyLegNote = preferred;
      if (mlRemark) mlRemark.value = preferred.text || "";
    }

    if (mlApiResponses) {
      mlApiResponses.textContent = JSON.stringify({
        flight: {
          id: f.envision_flight_id,
          reg: f.reg,
          dep: f.dep,
          ades: f.ades,
          std_sched_nz: f.std_sched_nz,
          sta_sched_nz: f.sta_sched_nz,
          etd_eta: { etd: f.std_nz, eta: f.sta_nz },
          actuals: { atd: f.dep_actual_nz, ata: f.arr_actual_nz },
        },
        delays: Array.isArray(f.delays) ? f.delays : [],
        notes,
        flight_raw: rawFlight,
      }, null, 2);
    }

    modifyLegDialog.showModal();
  }

  async function populateLineRegistrations(selectedReg = "") {
    if (!mlReg) return;
    const target = String(selectedReg || "").toUpperCase();

    function setOptions(items) {
      const opts = Array.isArray(items) ? items : [];
      const normalized = opts.map((it) => {
        const text = String(
          it.flightRegistrationDescription
          || it.registration
          || it.description
          || it.code
          || it.name
          || ""
        ).trim();
        const value = text || String(
          it.registration
          || it.code
          || it.name
          || it.id
          || ""
        ).trim();
        return { value, text: text || value };
      }).filter((x) => x.value);

      mlReg.innerHTML = "";
      if (!normalized.length) {
        const single = target || "";
        mlReg.innerHTML = `<option value="${single}">${single || "No registrations available"}</option>`;
        return;
      }

      normalized.forEach((opt) => {
        const o = document.createElement("option");
        o.value = opt.value;
        o.textContent = opt.text;
        if (target && opt.value.toUpperCase() === target) o.selected = true;
        mlReg.appendChild(o);
      });

      if (target && !normalized.some((o) => o.value.toUpperCase() === target)) {
        const fallback = document.createElement("option");
        fallback.value = selectedReg;
        fallback.textContent = selectedReg;
        fallback.selected = true;
        mlReg.insertBefore(fallback, mlReg.firstChild);
      }
    }

    if (lineRegistrationCache) {
      setOptions(lineRegistrationCache);
      return;
    }

    if (!envisionLineRegistrationsUrl) {
      setOptions([]);
      return;
    }

    mlReg.innerHTML = '<option value="">Loading...</option>';
    try {
      const resp = await fetch(envisionLineRegistrationsUrl, { headers: { Accept: "application/json" } });
      const js = await resp.json();
      const items = (js && (js.items || js.results || js.data)) || [];
      lineRegistrationCache = Array.isArray(items) ? items : [];
      setOptions(lineRegistrationCache);
    } catch (_err) {
      setOptions([]);
    }
  }

  function normalizeRegistrationCatalog(items) {
    const out = [];
    for (const it of Array.isArray(items) ? items : []) {
      const reg = String(
        it.flightRegistrationDescription
        || it.registration
        || it.description
        || it.code
        || it.name
        || "",
      ).trim().toUpperCase();
      const regIdRaw = it.flightRegistrationId ?? it.registrationId ?? it.regId ?? it.id;
      let regId = null;
      try {
        regId = Number(regIdRaw);
      } catch (_e) {
        regId = null;
      }
      if (!reg || !Number.isFinite(regId) || regId <= 0) continue;
      out.push({ reg, regId: Number(regId) });
    }
    const seen = new Set();
    return out.filter((x) => {
      const key = `${x.regId}:${x.reg}`;
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });
  }

  async function fetchRegistrationCatalog() {
    if (registrationCatalogCache) return registrationCatalogCache;
    if (Array.isArray(lineRegistrationCache) && lineRegistrationCache.length) {
      registrationCatalogCache = normalizeRegistrationCatalog(lineRegistrationCache);
      return registrationCatalogCache;
    }
    if (!envisionLineRegistrationsUrl) return [];
    try {
      const resp = await fetch(envisionLineRegistrationsUrl, { headers: { Accept: "application/json" } });
      const js = await resp.json();
      const items = (js && (js.items || js.results || js.data)) || [];
      lineRegistrationCache = Array.isArray(items) ? items : [];
      registrationCatalogCache = normalizeRegistrationCatalog(lineRegistrationCache);
      return registrationCatalogCache;
    } catch (_err) {
      return [];
    }
  }

  async function populateFlightTypes({ selectedId = null, selectedText = "" } = {}) {
    if (!mlFlightType) return;
    const targetId = Number(selectedId);
    const hasTargetId = Number.isFinite(targetId) && targetId > 0;
    const targetText = String(selectedText || "").trim().toLowerCase();

    function asOptions(items) {
      const mapped = (Array.isArray(items) ? items : []).map((it) => {
        const id = Number(it.id);
        const type = String(it.type || "").trim();
        const description = String(it.description || "").trim();
        const label = description ? `${type} - ${description}` : type;
        return {
          id,
          type,
          description,
          label: label || String(it.id || ""),
        };
      }).filter((x) => Number.isFinite(x.id) && x.id > 0 && x.label);
      return mapped;
    }

    function setOptions(items) {
      const options = asOptions(items);
      mlFlightType.innerHTML = "";
      if (!options.length) {
        const fallback = document.createElement("option");
        fallback.value = "";
        fallback.textContent = selectedText || "No flight types available";
        mlFlightType.appendChild(fallback);
        modifyLegFlightTypeOriginalId = null;
        return;
      }

      let selectedValue = null;
      for (const item of options) {
        const opt = document.createElement("option");
        opt.value = String(item.id);
        opt.textContent = item.label;
        opt.dataset.type = item.type;
        opt.dataset.description = item.description;
        if (hasTargetId && item.id === targetId) {
          opt.selected = true;
          selectedValue = item.id;
        }
        mlFlightType.appendChild(opt);
      }

      if (!selectedValue && targetText) {
        const match = options.find((o) => {
          const t = o.type.toLowerCase();
          const d = o.description.toLowerCase();
          return t === targetText || d === targetText || `${t} - ${d}` === targetText;
        });
        if (match) {
          mlFlightType.value = String(match.id);
          selectedValue = match.id;
        }
      }

      if (!selectedValue && options.length) {
        mlFlightType.selectedIndex = 0;
        selectedValue = Number(mlFlightType.value || 0) || null;
      }
      modifyLegFlightTypeOriginalId = selectedValue;
    }

    if (flightTypeCache) {
      setOptions(flightTypeCache);
      return;
    }

    if (!envisionFlightTypesUrl) {
      setOptions([]);
      return;
    }

    mlFlightType.innerHTML = '<option value="">Loading...</option>';
    try {
      const resp = await fetch(envisionFlightTypesUrl, { headers: { Accept: "application/json" } });
      const js = await resp.json();
      const items = (js && (js.items || js.results || js.data)) || [];
      flightTypeCache = Array.isArray(items) ? items : [];
      setOptions(flightTypeCache);
    } catch (_err) {
      setOptions([]);
    }
  }

  async function fetchFlightNotes(flightId) {
    const key = String(flightId || "");
    if (!key || !envisionFlightNotesUrl) return [];
    try {
      const u = `${envisionFlightNotesUrl}?flight_id=${encodeURIComponent(key)}&crew_view=false`;
      const resp = await fetch(u, { headers: { Accept: "application/json" } });
      const js = await resp.json();
      if (!resp.ok || !js.ok || !Array.isArray(js.notes)) return [];
      return js.notes;
    } catch (_err) {
      return [];
    }
  }

  function flightsForSameRegistration(flight) {
    if (!flight) return [];
    const reg = String(flight.reg || "").trim().toUpperCase();
    if (!reg) return [];
    return flights
      .filter((f) => !isCancelledFlight(f) && String(f.reg || "").trim().toUpperCase() === reg)
      .sort((a, b) => (flightStartMinutes(a) ?? 99999) - (flightStartMinutes(b) ?? 99999));
  }

  function adjacentFlightForModifyLeg(offset) {
    if (!modifyLegFlight) return null;
    const list = flightsForSameRegistration(modifyLegFlight);
    if (!list.length) return null;
    const idx = list.findIndex((f) => String(f.envision_flight_id) === String(modifyLegFlight.envision_flight_id));
    if (idx < 0) return null;
    const target = idx + offset;
    if (target < 0 || target >= list.length) return null;
    return list[target];
  }

  function updateModifyLegNavButtons() {
    if (mlPrev) mlPrev.disabled = !adjacentFlightForModifyLeg(-1);
    if (mlNext) mlNext.disabled = !adjacentFlightForModifyLeg(1);
  }

  async function saveModifyLegRemark({ closeOnDone = false } = {}) {
    if (!modifyLegFlight) return;
    const text = String(mlRemark.value || "").trim();
    const selectedFlightTypeId = Number(mlFlightType?.value || 0) || null;
    const depDate = String(mlActDate?.value || mlOpDate?.value || ymdFromIso(modifyLegFlight.std_nz || modifyLegFlight.std_sched_nz) || "");
    const arrDate = String(mlActDate?.value || mlOpDate?.value || ymdFromIso(modifyLegFlight.sta_nz || modifyLegFlight.sta_sched_nz) || "");
    const etd = String(mlOut?.value || "").trim();
    const eta = String(mlOn?.value || "").trim();
    const atd = String(mlActOut?.value || "").trim();
    const off = String(mlActOff?.value || "").trim();
    const on = String(mlActOn?.value || "").trim();
    const ata = String(mlActIn?.value || "").trim();
    const originalEtd = hmFromIso(modifyLegFlight.std_nz) || "";
    const originalEta = hmFromIso(modifyLegFlight.sta_nz) || "";
    const originalAtd = hmFromIso(modifyLegFlight.dep_actual_nz) || "";
    const originalOff = hmFromIso(modifyLegRawFlight?.departureTakeOff || modifyLegFlight.dep_actual_nz) || "";
    const originalOn = hmFromIso(modifyLegRawFlight?.arrivalLanded || modifyLegFlight.arr_actual_nz) || "";
    const originalAta = hmFromIso(modifyLegFlight.arr_actual_nz) || "";
    const shouldSaveTimes = (
      etd !== originalEtd
      || eta !== originalEta
      || atd !== originalAtd
      || off !== originalOff
      || on !== originalOn
      || ata !== originalAta
    );
    const shouldChangeType = !!(
      selectedFlightTypeId
      && (modifyLegFlightTypeOriginalId === null || Number(modifyLegFlightTypeOriginalId) !== Number(selectedFlightTypeId))
    );

    const output = { ok: true, updates: {} };
    if (!text && !shouldChangeType && !shouldSaveTimes) {
      output.updates = { message: "No remark, flight type or time change detected. Nothing saved." };
      if (mlApiResponses) mlApiResponses.textContent = JSON.stringify(output, null, 2);
      if (closeOnDone && modifyLegDialog?.open) modifyLegDialog.close();
      return;
    }

    const btns = [mlOk].filter(Boolean);
    btns.forEach((b) => { b.disabled = true; });
    try {
      if (shouldSaveTimes && saveTimesUrl) {
        const depResp = await fetch(saveTimesUrl, {
          method: "POST",
          headers: { "Content-Type": "application/json", Accept: "application/json" },
          body: JSON.stringify({
            mode: "dep",
            envision_flight_id: modifyLegFlight.envision_flight_id,
            std_sched: modifyLegFlight.std_sched_nz || null,
            dep_date: depDate || null,
            etd: etd || null,
            offblocks: atd || null,
            airborne: off || null,
          }),
        });
        const depJs = await depResp.json();
        output.updates.departure_times = depJs;
        if (!depResp.ok || !depJs.ok) output.ok = false;

        const arrResp = await fetch(saveTimesUrl, {
          method: "POST",
          headers: { "Content-Type": "application/json", Accept: "application/json" },
          body: JSON.stringify({
            mode: "arr",
            envision_flight_id: modifyLegFlight.envision_flight_id,
            sta_sched: modifyLegFlight.sta_sched_nz || null,
            arr_date: arrDate || null,
            eta: eta || null,
            landing: on || null,
            onchocks: ata || null,
          }),
        });
        const arrJs = await arrResp.json();
        output.updates.arrival_times = arrJs;
        if (!arrResp.ok || !arrJs.ok) output.ok = false;
      }

      if (shouldChangeType && envisionActionUrl) {
        const changeTypePayload = {
          action: "change_type",
          flight_id: modifyLegFlight.envision_flight_id,
          payload: {
            flightId: Number(modifyLegFlight.envision_flight_id),
            typeId: Number(selectedFlightTypeId),
          },
        };
        const typeResp = await fetch(envisionActionUrl, {
          method: "POST",
          headers: { "Content-Type": "application/json", Accept: "application/json" },
          body: JSON.stringify(changeTypePayload),
        });
        const typeJs = await typeResp.json();
        output.updates.flight_type = typeJs;
        if (!typeResp.ok || !typeJs.ok) output.ok = false;
        if (typeResp.ok && typeJs.ok) {
          modifyLegFlightTypeOriginalId = Number(selectedFlightTypeId);
          if (modifyLegFlight) {
            const selectedOpt = mlFlightType?.selectedOptions?.[0];
            if (selectedOpt?.dataset?.type) modifyLegFlight.service_type = selectedOpt.dataset.type;
          }
        }
      }

      if (text && envisionFlightNotesUpsertUrl) {
        const notesPayload = {
          flight_id: modifyLegFlight.envision_flight_id,
          note_id: modifyLegNote?.id ?? null,
          note_type_id: modifyLegNote?.noteTypeId ?? null,
          text,
          is_important: !!(modifyLegNote?.isImportant),
        };
        const notesResp = await fetch(envisionFlightNotesUpsertUrl, {
          method: "POST",
          headers: { "Content-Type": "application/json", Accept: "application/json" },
          body: JSON.stringify(notesPayload),
        });
        const notesJs = await notesResp.json();
        output.updates.remark = notesJs;
        if (!notesResp.ok || !notesJs.ok) output.ok = false;
        if (notesResp.ok && notesJs.ok && notesJs.note) {
          modifyLegNote = notesJs.note;
        }
      } else {
        output.updates.remark = { ok: true, skipped: true, reason: "Empty remark" };
      }

      if (mlApiResponses) mlApiResponses.textContent = JSON.stringify(output, null, 2);
      if (output.ok) {
        await loadData({ showSpinner: false, force: true });
      }
      if (output.ok && closeOnDone && modifyLegDialog?.open) modifyLegDialog.close();
    } catch (err) {
      if (mlApiResponses) mlApiResponses.textContent = JSON.stringify({ ok: false, error: err.message, updates: output.updates }, null, 2);
    } finally {
      btns.forEach((b) => { b.disabled = false; });
    }
  }

  async function submitFlightEdit() {
    if (!editingFlight || !envisionActionUrl || !flightEditAction) return;
    const action = flightEditAction.value;
    let read;
    try {
      read = readFormPayload(action);
    } catch (e) {
      if (flightEditResult) flightEditResult.textContent = e.message;
      return;
    }

    const currentForCompare = action === "delay_get"
      ? { delayId: read.delayId || "" }
      : Object.assign({}, read.payload, { delayId: read.delayId || "" });
    const initialForCompare = editInitialByAction[action] || {};
    if (samePayload(currentForCompare, initialForCompare)) {
      if (flightEditResult) flightEditResult.textContent = "No changes detected. Nothing sent to Envision.";
      return;
    }

    const body = {
      action,
      flight_id: Number(editingFlight.envision_flight_id),
      delay_id: read.delayId,
      payload: read.payload,
    };
    if (flightEditSubmit) {
      flightEditSubmit.disabled = true;
      flightEditSubmit.textContent = "Sending...";
    }
    try {
      const resp = await fetch(envisionActionUrl, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      const json = await resp.json();
      if (flightEditResult) flightEditResult.textContent = JSON.stringify(json, null, 2);
      if (resp.ok && json.ok) {
        editInitialByAction[action] = currentForCompare;
        await loadData({ showSpinner: false, force: true });
      }
    } catch (e) {
      if (flightEditResult) flightEditResult.textContent = `Request failed: ${e.message}`;
    } finally {
      if (flightEditSubmit) {
        flightEditSubmit.disabled = false;
        flightEditSubmit.textContent = "OK";
      }
    }
  }

  function classifyPaxStatus(p) {
    const raw = String(
      p.DCSStatus || p.DcsStatus || p.Status || p.status || p.CheckInStatus || p.checkInStatus || p.BoardingStatus || p.boardingStatus || ""
    ).toUpperCase();
    if (p.Flown === true || p.flown === true || raw.includes("FLOWN") || raw === "FLWN") return "FLOWN";
    if (p.Boarded === true || p.boarded === true || raw.includes("BOARD") || raw === "BD" || raw === "BRD") return "BOARDED";
    if (p.CheckedIn === true || p.checkedIn === true || raw.includes("CHECK") || raw === "CI" || raw === "CKI" || raw === "CKIN") return "CHECKED";
    return "BOOKED";
  }

  function paxTypeBreakdown(list) {
    const out = { ad: 0, chd: 0, inf: 0 };
    (list || []).forEach((p) => {
      const t = String(p.PassengerType || p.passengerType || "").toUpperCase();
      if (t === "INF" || t === "IN" || t === "INFANT") out.inf += 1;
      else if (t === "CHD" || t === "CH" || t === "C" || t === "CNN" || t === "CHILD") out.chd += 1;
      else out.ad += 1;
    });
    return out;
  }

  function normalizeDelays(list) {
    if (!Array.isArray(list)) return [];
    return list.map((d) => {
      const code = String(d.delayCode || d.code || d.delay_code || "").trim();
      const mins = Number(d.delayMinutes ?? d.delay_minutes ?? 0);
      const remarks = String(d.remarks || d.remark || d.comment || "").trim();
      return { code, mins, remarks };
    }).filter((d) => d.code || d.mins > 0 || d.remarks);
  }

  function minutesFromMidnight(isoString) {
    const tz = getActiveTimeZone();
    const zp = getZonedParts(isoString, tz);
    if (!zp) return null;
    const sd = getSelectedDayParts();
    const dateA = Date.UTC(zp.y, zp.m - 1, zp.d);
    const dateB = Date.UTC(sd.y, sd.m - 1, sd.d);
    const dayOffset = Math.round((dateA - dateB) / 86400000);
    return dayOffset * minuteInDay + zp.hh * 60 + zp.mm;
  }

  function flightStartMinutes(f) {
    return (
      minutesFromMidnight(f.dep_actual_nz) ??
      minutesFromMidnight(f.std_nz) ??
      minutesFromMidnight(f.std_sched_nz)
    );
  }

  function flightEndMinutes(f) {
    return (
      minutesFromMidnight(f.arr_actual_nz) ??
      minutesFromMidnight(f.sta_nz) ??
      minutesFromMidnight(f.sta_sched_nz)
    );
  }

  function flightMainStartIso(f) {
    return f.dep_actual_nz || f.std_nz || f.std_sched_nz || null;
  }

  function flightMainEndIso(f) {
    return f.arr_actual_nz || f.sta_nz || f.sta_sched_nz || null;
  }

  function updateTimeWindowFromFlights() {
    const starts = [];
    const ends = [];
    for (const f of flights) {
      const s = minutesFromMidnight(f.std_sched_nz) ?? flightStartMinutes(f);
      const e = flightEndMinutes(f) ?? (s !== null ? s + 45 : null);
      if (s !== null) starts.push(s);
      if (e !== null) ends.push(e);
    }
    if (!starts.length || !ends.length) {
      windowStartMin = 0;
      windowEndMin = minuteInDay;
      return;
    }
    const minStd = Math.min(...starts);
    const maxEta = Math.max(...ends);
    windowStartMin = Math.max(0, minStd - 120);
    windowEndMin = Math.min(minuteInDay, maxEta + 120);
    if (windowEndMin - windowStartMin < 240) {
      windowEndMin = Math.min(minuteInDay, windowStartMin + 240);
    }
  }

  function minuteToPx(minute) {
    return (minute - windowStartMin) * pxPerMinute;
  }

  function rangeToPixels(startMin, endMin) {
    if (startMin === null || endMin === null) return null;
    const startPxRaw = minuteToPx(startMin);
    const endPxRaw = minuteToPx(endMin);
    const timelinePx = Math.max(1, (windowEndMin - windowStartMin) * pxPerMinute);
    if (endPxRaw <= 0 || startPxRaw >= timelinePx) return null;
    const left = Math.max(0, startPxRaw);
    const right = Math.min(timelinePx, endPxRaw);
    return { left, width: Math.max(1, right - left) };
  }

  function assignLanes(flightList) {
    const laneEnds = [];
    const output = [];
    const sorted = [...flightList].sort((a, b) => {
      const as = flightStartMinutes(a) ?? 9999;
      const bs = flightStartMinutes(b) ?? 9999;
      return as - bs;
    });
    for (const f of sorted) {
      const start = flightStartMinutes(f);
      const end = flightEndMinutes(f) ?? (start !== null ? start + 45 : null);
      if (start === null || end === null) {
        output.push({ f, lane: 0, start, end });
        continue;
      }
      let lane = laneEnds.findIndex((laneEnd) => start >= laneEnd + 6);
      if (lane < 0) {
        lane = laneEnds.length;
        laneEnds.push(end);
      } else {
        laneEnds[lane] = end;
      }
      output.push({ f, lane, start, end });
    }
    return { items: output, laneCount: Math.max(1, laneEnds.length) };
  }

  function isCancelledFlight(f) {
    const s = String(f.flight_status || "").toLowerCase();
    return s.includes("cancel");
  }

  function barColor(status) {
    const s = String(status || "").toLowerCase();
    if (s.includes("planning")) return "#00b43f";
    if (s.includes("onblock")) return "#111111";
    if (s.includes("offblock")) return "#e56c6c";
    if (s.includes("takeoff") || s.includes("depart") || s.includes("airborne")) return "#0078ff";
    if (s.includes("land")) return "#00d8d0";
    if (s.includes("divert")) return "#ffab00";
    if (s.includes("return")) return "#ff8f00";
    if (s.includes("delay")) return "#f57f17";
    if (s.includes("cancel")) return "#d73a49";
    return "#52627a";
  }

  function applyTimelineScale() {
    const span = Math.max(60, windowEndMin - windowStartMin);
    const width = Math.round(span * pxPerMinute);
    app.style.setProperty("--timeline-width", `${width}px`);
  }

  function fitPxPerMinuteToViewport() {
    const board = document.querySelector(".board");
    const span = Math.max(60, windowEndMin - windowStartMin);
    if (!board) return;
    const available = Math.max(480, board.clientWidth - 260); // minus label col + padding
    const fitted = available / span;
    pxPerMinute = Math.max(0.7, Math.min(3.8, Number(fitted.toFixed(2))));
  }

  function buildAxis() {
    axisEl.innerHTML = '<div class="axis-label"></div><div class="axis-scroll"><div class="ticks"></div></div>';
    axisScrollEl = axisEl.querySelector(".axis-scroll");
    const ticks = axisEl.querySelector(".ticks");
    const firstHour = Math.floor(windowStartMin / 60);
    const lastHour = Math.ceil(windowEndMin / 60);
    const fmtHour = (minute) => {
      const dayOffset = Math.floor(minute / minuteInDay);
      const norm = ((minute % minuteInDay) + minuteInDay) % minuteInDay;
      const hh = Math.floor(norm / 60);
      const base = `${String(hh).padStart(2, "0")}:00`;
      if (!dayOffset) return base;
      return `${base} D${dayOffset > 0 ? `+${dayOffset}` : dayOffset}`;
    };
    for (let hour = firstHour; hour <= lastHour; hour += 1) {
      const minute = hour * 60;
      if (minute < windowStartMin || minute > windowEndMin) continue;
      const tick = document.createElement("div");
      tick.className = "tick";
      tick.style.left = `${minuteToPx(minute)}px`;
      tick.textContent = fmtHour(minute);
      ticks.appendChild(tick);
    }
    if (axisScrollEl) axisScrollEl.scrollLeft = rowsEl.scrollLeft || 0;
  }

  function findSelectedFlight() {
    if (!selectedId) return null;
    return flights.find((f) => String(f.envision_flight_id) === String(selectedId)) || null;
  }

  function escapeHtml(value) {
    return String(value ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function showApgStatusModal(title, lines) {
    const safeLines = Array.isArray(lines) ? lines.filter(Boolean) : [];
    if (!apgStatusDialog || !apgStatusTitle || !apgStatusBody || typeof apgStatusDialog.showModal !== "function") {
      alert([title].concat(safeLines).join("\n"));
      return;
    }
    apgStatusTitle.textContent = title || "APG Submission";
    apgStatusBody.innerHTML = safeLines
      .map((line) => `<div>${escapeHtml(String(line))}</div>`)
      .join("");
    apgStatusDialog.showModal();
  }

  function showApgConfirmModal(title, lines, confirmLabel = "Submit Anyway") {
    const safeLines = Array.isArray(lines) ? lines.filter(Boolean) : [];
    if (!apgConfirmDialog || !apgConfirmTitle || !apgConfirmBody || typeof apgConfirmDialog.showModal !== "function") {
      return Promise.resolve(window.confirm([title].concat(safeLines).join("\n")));
    }
    const confirmBtn = apgConfirmDialog.querySelector("#apgConfirmOk");
    if (confirmBtn) confirmBtn.textContent = confirmLabel;
    apgConfirmTitle.textContent = title || "Confirm";
    apgConfirmBody.innerHTML = safeLines
      .map((line) => `<div>${escapeHtml(String(line))}</div>`)
      .join("");
    return new Promise((resolve) => {
      const handleClose = () => {
        apgConfirmDialog.removeEventListener("close", handleClose);
        resolve(apgConfirmDialog.returnValue === "confirm");
      };
      apgConfirmDialog.addEventListener("close", handleClose);
      apgConfirmDialog.showModal();
    });
  }

  function renderApgSubmitSteps(steps) {
    if (!apgSubmitBody) return;
    apgSubmitBody.innerHTML = steps.map((step) => {
      const state = String(step?.state || "pending");
      const dot = state === "done" ? "Done" : state === "error" ? "Issue" : state === "active" ? "Sending" : "Waiting";
      return `
        <div class="submit-step ${state}">
          <div class="submit-step-main">
            <div class="submit-step-label">${escapeHtml(String(step?.label || ""))}</div>
            <div class="submit-step-state ${state}">
              ${state === "active" ? '<span class="submit-dots"><span></span><span></span><span></span></span>' : ""}
              <span>${dot}</span>
            </div>
          </div>
          ${step?.detail ? `<div class="submit-step-detail">${escapeHtml(String(step.detail))}</div>` : ""}
        </div>
      `;
    }).join("");
  }

  function openApgSubmitModal(title, steps) {
    if (!apgSubmitDialog || !apgSubmitTitle || !apgSubmitBody || typeof apgSubmitDialog.showModal !== "function") return;
    apgSubmitTitle.textContent = title || "Submitting to APG";
    if (apgSubmitClose) {
      apgSubmitClose.disabled = true;
      apgSubmitClose.textContent = "Working...";
    }
    renderApgSubmitSteps(steps);
    if (!apgSubmitDialog.open) apgSubmitDialog.showModal();
  }

  function updateApgSubmitModal(title, steps, done = false) {
    if (!apgSubmitDialog || !apgSubmitTitle || !apgSubmitBody) return;
    apgSubmitTitle.textContent = title || "Submitting to APG";
    renderApgSubmitSteps(steps);
    if (apgSubmitClose) {
      apgSubmitClose.disabled = !done;
      apgSubmitClose.textContent = done ? "Close" : "Working...";
    }
  }

  function closeApgSubmitModal() {
    if (apgSubmitDialog?.open) apgSubmitDialog.close();
  }

  function isApgCargoStationLabel(label) {
    const txt = String(label || "").trim().toLowerCase();
    if (!txt) return false;
    if (txt.startsWith("passenger ")) return false;
    if (/^zone\s*a$/.test(txt)) return true;
    return txt.includes("cargo") || txt.includes("hold") || txt.includes("baggage");
  }

  function isApgRowStationLabel(label) {
    return /^row\s+\d+$/i.test(String(label || "").trim());
  }

  function isAtrRowFreightFlight(f) {
    const reg = String(f?.reg || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
    const type = String(f?.aircraft_type || "").toUpperCase();
    const hasRows = Array.isArray(f?.apgAtrRowFreightAllocations) && f.apgAtrRowFreightAllocations.length > 0;
    return hasRows || reg.endsWith("MCO") || reg.endsWith("MCU") || type.includes("ATR");
  }

  function normalizeSeatCode(value) {
    const s = String(value || "").trim().toUpperCase().replace(/[-/\s]+/g, "");
    const m = s.match(/^0*(\d+)([A-Z]+)$/);
    return m ? `${Number(m[1])}${m[2]}` : "";
  }

  function seatCodeForPax(p) {
    return normalizeSeatCode(p?.Seat || p?.SeatNumber || p?.SeatNo || "");
  }

  function isOperationalCargoPax(p) {
    return ["CHECKED", "BOARDED", "FLOWN"].includes(classifyPaxStatus(p));
  }

  function atrRowSideOccupants(f, rowNumber, side) {
    const cols = side === "left" ? ["A", "B"] : ["C", "D"];
    const wanted = new Set(cols.map((col) => `${rowNumber}${col}`));
    return (Array.isArray(f?.pax_list) ? f.pax_list : [])
      .filter((p) => isOperationalCargoPax(p) && wanted.has(seatCodeForPax(p)))
      .map((p) => seatCodeForPax(p));
  }

  function getApgPlanId(value) {
    const id = Number(value || 0);
    return Number.isFinite(id) && id > 0 ? id : 0;
  }

  function apgRouteUrl(f, planId) {
    const status = String(f?.flight_status || "").trim().toLowerCase();
    const routePath = status === "post flight complete" ? "route/details" : "route";
    return `https://fly.rocketroute.com/${routePath}/${encodeURIComponent(planId)}`;
  }

  function buildApgPlanUrl(template, planId) {
    const resolvedPlanId = getApgPlanId(planId);
    if (!template || !resolvedPlanId) return "";
    return String(template).replace(/\/0(\/|$)/, `/${encodeURIComponent(String(resolvedPlanId))}$1`);
  }

  async function fetchApgCargoStations(planId) {
    const resolvedPlanId = getApgPlanId(planId);
    if (!resolvedPlanId || !apgPlanUrlTemplate) return [];
    const url = buildApgPlanUrl(apgPlanUrlTemplate, resolvedPlanId);
    const resp = await fetch(url, { headers: { Accept: "application/json" } });
    const js = await resp.json();
    if (!resp.ok || !js.ok) throw new Error(js.error || `APG plan request failed (${resp.status})`);
    const loading = Array.isArray(js.plan?.massAndBalance?.loading) ? js.plan.massAndBalance.loading : [];
    const stations = loading
      .map((st) => {
        const label = String(st?.label || "").trim();
        const currentMass = Number(st?.customLoad?.mass || 0);
        return { label, current_mass: Number.isFinite(currentMass) ? currentMass : 0 };
      })
      .filter((st) => isApgCargoStationLabel(st.label) || isApgRowStationLabel(st.label));
    const cargoStations = stations.filter((st) => isApgCargoStationLabel(st.label));
    const rowStations = stations.filter((st) => isApgRowStationLabel(st.label));
    const specificStations = cargoStations.filter((st) => {
      const txt = st.label.toLowerCase();
      return txt.includes("hold") || txt.includes("cargo") || /^zone\s*a$/.test(txt);
    });
    const preferredCargo = specificStations.length ? specificStations : cargoStations;
    return preferredCargo.concat(rowStations);
  }

  function cacheCargoAllocationsForFlight(f) {
    const planId = getApgPlanId(f?.apg_plan_id);
    const planKey = String(planId);
    if (!planId) return;
    if (Array.isArray(f.apgCargoStations) && f.apgCargoStations.length) {
      apgCargoStationsCache.set(planKey, f.apgCargoStations.map((row) => ({
        label: String(row.label || ""),
        current_mass: Number(row.current_mass || 0),
      })));
    }
    if (Array.isArray(f.apgCargoAllocations) && f.apgCargoAllocations.length) {
      apgCargoAllocationsCache.set(planKey, f.apgCargoAllocations.map((row) => ({
        label: String(row.label || ""),
        baggage_kg: Number(row.baggage_kg || 0),
        freight_kg: Number(row.freight_kg || 0),
        current_mass: Number(row.current_mass || 0),
      })));
    }
    if (Array.isArray(f.apgAtrRowFreightAllocations) && f.apgAtrRowFreightAllocations.length) {
      apgAtrRowFreightCache.set(planKey, f.apgAtrRowFreightAllocations.map((row) => ({
        label: String(row.label || ""),
        row_number: Number(row.row_number || 0),
        left_freight_kg: Number(row.left_freight_kg || 0),
        right_freight_kg: Number(row.right_freight_kg || 0),
        current_mass: Number(row.current_mass || 0),
      })));
    }
    if (f.apgCargoWeightSummary) {
      apgCargoWeightSummaryCache.set(planKey, JSON.parse(JSON.stringify(f.apgCargoWeightSummary)));
    }
  }

  function hydrateCargoCacheForFlight(f) {
    const planId = getApgPlanId(f?.apg_plan_id);
    const planKey = String(planId);
    if (!planId) return;
    const cachedStations = apgCargoStationsCache.get(planKey);
    if (Array.isArray(cachedStations) && cachedStations.length) {
      f.apgCargoStations = cachedStations.map((row) => ({
        label: String(row.label || ""),
        current_mass: Number(row.current_mass || 0),
      }));
      f.apgCargoStationsLoaded = true;
    }
    const cachedAllocations = apgCargoAllocationsCache.get(planKey);
    if (Array.isArray(cachedAllocations) && cachedAllocations.length) {
      f.apgCargoAllocations = cachedAllocations.map((row) => ({
        label: String(row.label || ""),
        baggage_kg: Number(row.baggage_kg || 0),
        freight_kg: Number(row.freight_kg || 0),
        current_mass: Number(row.current_mass || 0),
      }));
    }
    const cachedRowFreight = apgAtrRowFreightCache.get(planKey);
    if (Array.isArray(cachedRowFreight) && cachedRowFreight.length) {
      f.apgAtrRowFreightAllocations = cachedRowFreight.map((row) => ({
        label: String(row.label || ""),
        row_number: Number(row.row_number || 0),
        left_freight_kg: Number(row.left_freight_kg || 0),
        right_freight_kg: Number(row.right_freight_kg || 0),
        current_mass: Number(row.current_mass || 0),
      }));
    }
    const cachedSummary = apgCargoWeightSummaryCache.get(planKey);
    if (cachedSummary) {
      f.apgCargoWeightSummary = JSON.parse(JSON.stringify(cachedSummary));
    }
  }

  async function fetchApgCargoSummary(planId) {
    const resolvedPlanId = getApgPlanId(planId);
    if (!resolvedPlanId || !apgCargoSummaryUrlTemplate) return null;
    const url = buildApgPlanUrl(apgCargoSummaryUrlTemplate, resolvedPlanId);
    const resp = await fetch(url, { headers: { Accept: "application/json" } });
    const js = await resp.json();
    if (!resp.ok || !js.ok) throw new Error(js.error || `APG cargo summary failed (${resp.status})`);
    return js;
  }

  function ensureCargoAllocations(f, stations) {
    const cargoStations = cargoStationsForFlight(f, stations);
    ensureAtrRowFreightAllocations(f, stations);
    const priorRows = (
      Array.isArray(f.apgCargoAllocations) && f.apgCargoAllocations.length
        ? f.apgCargoAllocations
        : (apgCargoAllocationsCache.get(String(getApgPlanId(f?.apg_plan_id))) || [])
    );
    const prev = new Map(priorRows.map((row) => [String(row.label || ""), row]));
    const hasManualSplit = priorRows.some((row) => (
      Number(row?.baggage_kg || 0) > 0 || Number(row?.freight_kg || 0) > 0
    ));
    f.apgCargoAllocations = cargoStations.map((st) => {
      const existing = prev.get(st.label) || {};
      const currentMass = Number.isFinite(Number(st.current_mass)) ? Number(st.current_mass) : 0;
      const existingBaggage = Number(existing.baggage_kg || 0);
      const existingFreight = Number(existing.freight_kg || 0);
      const restoreFromApg = !hasManualSplit && currentMass > 0 && existingBaggage <= 0 && existingFreight <= 0;
      return {
        label: st.label,
        baggage_kg: restoreFromApg ? currentMass : existingBaggage,
        freight_kg: existingFreight,
        current_mass: currentMass,
      };
    });
    cacheCargoAllocationsForFlight(f);
  }

  function ensureAtrRowFreightAllocations(f, stations) {
    const rowStations = (Array.isArray(stations) ? stations : [])
      .filter((st) => isApgRowStationLabel(st.label))
      .map((st) => {
        const m = String(st.label || "").match(/\d+/);
        return {
          label: st.label,
          row_number: m ? Number(m[0]) : 0,
          current_mass: Number(st.current_mass || 0),
        };
      })
      .filter((st) => st.row_number > 0)
      .sort((a, b) => a.row_number - b.row_number);
    if (!rowStations.length) return;
    const priorRows = (
      Array.isArray(f.apgAtrRowFreightAllocations) && f.apgAtrRowFreightAllocations.length
        ? f.apgAtrRowFreightAllocations
        : (apgAtrRowFreightCache.get(String(getApgPlanId(f?.apg_plan_id))) || [])
    );
    const prev = new Map(priorRows.map((row) => [String(row.label || ""), row]));
    f.apgAtrRowFreightAllocations = rowStations.map((st) => {
      const existing = prev.get(st.label) || {};
      return {
        label: st.label,
        row_number: st.row_number,
        left_freight_kg: Number(existing.left_freight_kg || 0),
        right_freight_kg: Number(existing.right_freight_kg || 0),
        current_mass: st.current_mass,
      };
    });
  }

  function normalizeAtrRowFreightForOccupancy(f) {
    const rows = Array.isArray(f?.apgAtrRowFreightAllocations) ? f.apgAtrRowFreightAllocations : [];
    rows.forEach((row) => {
      if (atrRowSideOccupants(f, row.row_number, "left").length) row.left_freight_kg = 0;
      if (atrRowSideOccupants(f, row.row_number, "right").length) row.right_freight_kg = 0;
    });
  }

  function atrRowFreightRowsForSubmit(f) {
    normalizeAtrRowFreightForOccupancy(f);
    const rows = Array.isArray(f?.apgAtrRowFreightAllocations) ? f.apgAtrRowFreightAllocations : [];
    return rows.map((row) => ({
      label: row.label,
      baggage_kg: 0,
      freight_kg: Math.max(0, Number(row.left_freight_kg || 0)) + Math.max(0, Number(row.right_freight_kg || 0)),
    }));
  }

  function cargoTotalsForFlight(f) {
    const rows = Array.isArray(f?.apgCargoAllocations) ? f.apgCargoAllocations : [];
    const atrRows = Array.isArray(f?.apgAtrRowFreightAllocations) ? f.apgAtrRowFreightAllocations : [];
    const baggageTotal = rows.reduce((sum, row) => sum + (Number(row.baggage_kg) || 0), 0);
    const holdFreightTotal = rows.reduce((sum, row) => sum + (Number(row.freight_kg) || 0), 0);
    const rowFreightTotal = atrRows.reduce((sum, row) => (
      sum + (Number(row.left_freight_kg) || 0) + (Number(row.right_freight_kg) || 0)
    ), 0);
    const seatBagFreightTotal = Number(f?.freightAllocation?.total_kg || 0);
    const freightTotal = holdFreightTotal + rowFreightTotal + seatBagFreightTotal;
    const plannedCargoTotal = rows.reduce((sum, row) => sum + (Number(row.baggage_kg) || 0) + (Number(row.freight_kg) || 0), 0) + rowFreightTotal + seatBagFreightTotal;
    const currentCargoTotal = rows.reduce((sum, row) => sum + (Number(row.current_mass) || 0), 0);
    const dcsBaggage = Number(f?.bags_kg || 0);
    const remaining = dcsBaggage - baggageTotal;
    return { baggageTotal, freightTotal, holdFreightTotal, rowFreightTotal, seatBagFreightTotal, plannedCargoTotal, currentCargoTotal, dcsBaggage, remaining };
  }

  function estimateDcsPassengerMass(f) {
    return Object.values(f?.apg_passenger_seat_loads || {}).reduce(
      (sum, mass) => sum + Math.max(0, Number(mass || 0)), 0
    );
  }

  function estimatedPassengerMass(p) {
    const t = String(p?.PassengerType || p?.passengerType || "").toUpperCase();
    if (t === "INF" || t === "IN" || t === "INFANT") return 15;
    if (t === "CHD" || t === "CH" || t === "C" || t === "CNN" || t === "CHILD") return 46;
    return 86;
  }

  function automaticEquipmentLoads(f) {
    const config = equipmentSettings || {};
    const result = {};
    const reg = String(f?.reg || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
    const raft = config.rafts?.[reg];
    const cht = [f?.dep, f?.ades || f?.dest].some((a) => ["CHT", "NZCI"].includes(String(a || "").trim().toUpperCase()));
    if (raft && cht) result["Life Rafts"] = Number(raft.quantity) * Number(raft.weight_kg);
    if (config.emk_weight_kg != null) {
      const departure = Date.parse(f?.std_nz || "");
      const arrival = Date.parse(f?.sta_nz || "");
      if (!Number.isFinite(departure) || !Number.isFinite(arrival) || arrival < departure) return null;
      result.EMK = arrival - departure > Number(config.emk_threshold_minutes ?? 120) * 60000 ? Number(config.emk_weight_kg) : 0;
    }
    return result;
  }

  function estimateOperationalWeights(f, summary) {
    const cargoTotals = cargoTotalsForFlight(f);
    const dow = Number(summary?.weights?.dow?.current || 0);
    const bow = Number(summary?.weights?.bow?.current || 0);
    const fixedOperationalMass = Number(summary?.fixed_operational_mass || 0);
    const selected = f.jumpseatPassenger && (f.pax_list || []).find((p) => ["BookingReferenceID", "NamePrefix", "GivenName", "Surname", "DateOfBirth"].every((k) => !f.jumpseatPassenger[k] || String(p[k] || "").trim().toUpperCase() === f.jumpseatPassenger[k]));
    const selectedSeat = String(selected?.Seat || selected?.SeatNumber || selected?.SeatNo || "").trim().toUpperCase();
    const selectedMass = selectedSeat ? Number(f.apg_passenger_seat_loads?.[selectedSeat] || 0) : 0;
    const dcsPaxMass = estimateDcsPassengerMass(f) - selectedMass + (f.jumpseatOccupied ? Number(f.jumpseatWeightKg ?? 86) : 0);
    const allocatedBaggage = cargoTotals.baggageTotal;
    const freight = cargoTotals.freightTotal;
    const apgZfw = Number(summary?.weights?.zfw?.current || 0);
    const apgTow = Number(summary?.weights?.tow?.current || 0);
    const apgLdw = Number(summary?.weights?.ldw?.current || 0);
    const taxiFuel = Number(summary?.fuel?.taxi || 0);
    const landingFuel = Number(summary?.fuel?.landing || 0);
    const operatingBase = dow > 0 ? dow : (bow + fixedOperationalMass);
    const equipment = automaticEquipmentLoads(f);
    const stationLoads = summary?.loaded_trim?.station_loads || [];
    let equipmentAdjustment = 0;
    if (equipment) Object.entries(equipment).forEach(([label, mass]) => {
      const station = stationLoads.find((item) => String(item.label || "").trim().toLowerCase() === label.toLowerCase());
      equipmentAdjustment += mass - (dow > 0 ? 0 : Number(station?.mass || 0));
    });
    const zfw = operatingBase + dcsPaxMass + allocatedBaggage + freight + equipmentAdjustment;
    const takeoffFuelAllowance = apgTow > 0 && apgZfw > 0
      ? Math.max(0, apgTow - apgZfw)
      : Math.max(0, Number(summary?.fuel?.block || 0) - taxiFuel);
    const landingFuelAllowance = apgLdw > 0 && apgZfw > 0
      ? Math.max(0, apgLdw - apgZfw)
      : landingFuel;
    const tow = zfw + takeoffFuelAllowance;
    const ldw = zfw + landingFuelAllowance;
    return {
      dcsPaxMass,
      operatingBase,
      fixedOperationalMass,
      allocatedBaggage,
      freight,
      takeoffFuelAllowance,
      landingFuelAllowance,
      zfw,
      tow,
      ldw,
    };
  }

  function buildWeightMetrics(f, summary) {
    const warningThresholdKg = 200;
    const estimates = estimateOperationalWeights(f, summary);
    const metricMeta = {
      zfw: { title: "Loaded Weight", help: "People, bags and cargo before fuel" },
      tow: { title: "Takeoff Weight", help: "Weight at departure" },
      ldw: { title: "Landing Weight", help: "Expected weight on arrival" },
    };
    const metrics = ["zfw", "tow", "ldw"]
      .map((key) => summary?.weights?.[key] ? { ...summary.weights[key], _key: key } : null)
      .filter(Boolean)
      .map((m) => {
        const code = m._key;
        const meta = metricMeta[code];
        const current = code === "zfw" ? estimates.zfw : code === "tow" ? estimates.tow : estimates.ldw;
        const limit = Number(m.limit || 0);
        const remaining = limit > 0 ? (limit - current) : null;
        const pct = limit > 0 ? ((current / limit) * 100.0) : null;
        let statusClass = "is-ok";
        let statusText = "Safe";
        if (remaining != null) {
          if (remaining < 0) {
            statusClass = "is-over";
            statusText = "Over max";
          } else if (remaining < warningThresholdKg) {
            statusClass = "is-near";
            statusText = "Close to max";
          }
        }
        return {
          code,
          title: meta.title,
          help: meta.help,
          current,
          limit,
          remaining,
          pct,
          statusClass,
          statusText,
          limitSource: m.limit_source || "structural",
          structuralLimit: Number(m.structural_limit || 0),
          runwayLimit: Number(m.runway_limit || 0),
        };
      });
    return { estimates, metrics };
  }

  function summarizeWeightBalance(metrics) {
    const limited = metrics.filter((m) => m.remaining != null).sort((a, b) => a.remaining - b.remaining);
    const tightest = limited[0] || null;
    if (!tightest) {
      return {
        cls: "is-ok",
        title: "Safe to load",
        text: "APG limits loaded.",
        subtext: "No max-weight comparison available.",
      };
    }
    if (tightest.remaining < 0) {
      return {
        cls: "is-over",
        title: "Stop: aircraft would be overweight",
        text: "Reduce baggage or cargo before sending to APG.",
        subtext: `${tightest.title} is over by ${Math.abs(tightest.remaining).toFixed(0)} kg.`,
      };
    }
    if (tightest.statusClass === "is-near") {
      return {
        cls: "is-near",
        title: "Warning: close to aircraft maximum",
        text: "Double-check any extra bags or cargo before sending.",
        subtext: `About ${tightest.remaining.toFixed(0)} kg left to ${tightest.title.toLowerCase()} max.`,
      };
    }
    return {
      cls: "is-ok",
      title: "Safe to load",
      text: "All checked weights are within the APG maximums.",
      subtext: `${tightest.remaining.toFixed(0)} kg left to the nearest max.`,
    };
  }

  function updateCargoEditorSummary(f) {
    const host = cargoEditor;
    if (!host) return;
    const totals = cargoTotalsForFlight(f);
    host.querySelectorAll("[data-cargo-total]").forEach((node) => {
      const label = node.getAttribute("data-cargo-total") || "";
      const row = (f.apgCargoAllocations || []).find((item) => item.label === label);
      const total = (Number(row?.baggage_kg) || 0) + (Number(row?.freight_kg) || 0);
      node.textContent = `${total.toFixed(1)} kg`;
    });
    host.querySelectorAll("[data-atr-row-total]").forEach((node) => {
      const label = node.getAttribute("data-atr-row-total") || "";
      const row = (f.apgAtrRowFreightAllocations || []).find((item) => item.label === label);
      const total = (Number(row?.left_freight_kg) || 0) + (Number(row?.right_freight_kg) || 0);
      node.textContent = `${total.toFixed(1)} kg`;
    });
    const allocatedEl = host.querySelector("#cargoAllocatedKg");
    const freightEl = host.querySelector("#cargoFreightKg");
    const remainingEl = host.querySelector("#cargoRemainingKg");
    const statusEl = host.querySelector("#cargoRemainingStatus");
    const badgeEl = host.querySelector("#cargoRemainingBadge");
    if (allocatedEl) allocatedEl.textContent = `${totals.baggageTotal.toFixed(1)} kg`;
    if (freightEl) freightEl.textContent = `${totals.freightTotal.toFixed(1)} kg`;
    if (remainingEl) remainingEl.textContent = `${Math.abs(totals.remaining).toFixed(1)} kg`;
    if (statusEl) {
      if (Math.abs(totals.remaining) < 0.05) {
        statusEl.textContent = "All DCS baggage allocated";
        statusEl.style.color = "";
      } else if (totals.remaining > 0) {
        statusEl.textContent = "Baggage remaining";
        statusEl.style.color = "#b45309";
      } else {
        statusEl.textContent = "Over allocated";
        statusEl.style.color = "#b91c1c";
      }
    }
    if (badgeEl) {
      badgeEl.className = "weight-status-pill";
      if (Math.abs(totals.remaining) < 0.05) {
        badgeEl.textContent = "Baggage complete";
        badgeEl.classList.add("is-ok");
      } else if (totals.remaining > 0) {
        badgeEl.textContent = "Baggage remaining";
        badgeEl.classList.add("is-near");
      } else {
        badgeEl.textContent = "Over allocated";
        badgeEl.classList.add("is-over");
      }
    }
  }

  function seatBagPassengerConflicts(f, seats) {
    const occupied = new Set((f?.pax_list || []).map((p) => String(p.Seat || p.SeatNumber || p.SeatNo || "").trim().toUpperCase()).filter(Boolean));
    return (seats || []).filter((seat) => occupied.has(String(seat).toUpperCase()));
  }
  function seatBagRestrictedPax(f, seats) {
    const wanted = new Set((seats || []).map((seat) => String(seat).toUpperCase()));
    return (f?.pax_list || []).flatMap((p) => {
      const seat = String(p.Seat || p.SeatNumber || p.SeatNo || "").trim().toUpperCase();
      if (!wanted.has(seat)) return [];
      const type = String(p.PassengerType || p.passengerType || "").toUpperCase();
      const ssrs = Array.isArray(p.Ssrs) ? p.Ssrs : [];
      const restricted = type === "CH" || type === "CHD" || type === "INF" || hasUmnrSSR(ssrs) || hasInfantSSR(ssrs);
      return restricted ? [seat] : [];
    });
  }
  function seatBagFrontConflicts(f, seats) {
    const occupied = new Set((f?.pax_list || []).map((p) => String(p.Seat || p.SeatNumber || p.SeatNo || "").trim().toUpperCase()).filter(Boolean));
    return seats.map((seat) => { const m = String(seat).match(/^(\d+)([A-Z])$/); return m && Number(m[1]) > 1 ? `${Number(m[1]) - 1}${m[2]}` : ""; }).filter((seat) => seat && occupied.has(seat));
  }

  function updateSeatBagModalCalculation() {
    if (!seatBagWeightFlight) return;
    const freight = Math.max(0, Number(seatBagFreightKg?.value || 0));
    if (seatBagWeightMode === "hold") {
      if (seatBagWeightCalculation) seatBagWeightCalculation.textContent = `Hold cargo: ${freight.toFixed(1)} kg`;
      return;
    }
    const tare = Number(seatBagWeightFlight.freightAllocation?.tare_kg ?? 7);
    const total = freight + tare;
    if (seatBagWeightCalculation) seatBagWeightCalculation.textContent = `${freight.toFixed(1)} kg cargo + ${tare.toFixed(1)} kg tare = ${total.toFixed(1)} kg total, ${(total / 2).toFixed(1)} kg per seat`;
  }

  function openSeatBagWeightModal(f, seats) {
    if (!f || !seatBagWeightDialog) return;
    seatBagWeightFlight = f;
    seatBagWeightMode = "seatbag";
    freightHoldWeightRow = null;
    seatBagWeightSeatCodes = [...seats];
    const saved = (f.freightAllocation?.allocations || []).find((item) => item.seats.length === 2 && item.seats.every((seat) => seats.includes(seat)));
    const editingSaved = Boolean(saved);
    seatBagEditingId = saved?.id || "";
    const conflicts = seatBagPassengerConflicts(f, seats);
    const restricted = seatBagRestrictedPax(f, seats);
    seatBagWeightTitle.textContent = editingSaved ? "Edit Seat Bag Weight" : "Convert to Seat Bag";
    seatBagWeightSeats.textContent = `Seats ${seats.join(" + ")}`;
    seatBagFreightKg.value = Number(saved?.freight_kg || 0).toFixed(1);
    seatBagConflictWarning.hidden = !conflicts.length;
    seatBagConflictWarning.textContent = restricted.length ? `Child, UMNR, or infant assigned to ${restricted.join(", ")}. Seat bags are not permitted in this row.` : (conflicts.length ? `Passenger assigned to ${conflicts.join(", ")}. Remove or move this seat bag before submitting to APG.` : "");
    saveSeatBagWeight.disabled = conflicts.length > 0 || restricted.length > 0;
    const front = seatBagFrontConflicts(f, seats);
    seatBagOverrideWrap.hidden = !front.length;
    seatBagOverride.checked = Boolean(saved?.override);
    if (!conflicts.length && front.length) { seatBagConflictWarning.hidden = false; seatBagConflictWarning.textContent = `Passenger seated immediately in front at ${front.join(", ")}. Override is required to save this position.`; }
    removeSeatBag.hidden = !editingSaved;
    updateSeatBagModalCalculation();
    seatBagWeightDialog.showModal();
    queueMicrotask(() => { seatBagFreightKg.focus(); seatBagFreightKg.select(); });
  }

  function openFreightHoldWeightModal(f, row) {
    if (!f || !row || !seatBagWeightDialog) return;
    seatBagWeightFlight = f;
    seatBagWeightMode = "hold";
    freightHoldWeightRow = row;
    seatBagWeightSeatCodes = [];
    seatBagWeightTitle.textContent = `${row.label} Cargo`;
    seatBagWeightSeats.textContent = "Enter the cargo carried in this hold.";
    seatBagFreightKg.value = Number(row.freight_kg || 0).toFixed(1);
    seatBagConflictWarning.hidden = true;
    seatBagOverrideWrap.hidden = true;
    saveSeatBagWeight.disabled = false;
    removeSeatBag.hidden = true;
    updateSeatBagModalCalculation();
    seatBagWeightDialog.showModal();
    queueMicrotask(() => { seatBagFreightKg.focus(); seatBagFreightKg.select(); });
  }

  function renderCargoEditor(f) {
    const host = cargoEditor;
    if (!host) return;
    if (!getApgPlanId(f.apg_plan_id)) {
      host.innerHTML = '<div class="muted">No APG plan linked, so cargo holds cannot be loaded.</div>';
      return;
    }
    if (f.apgCargoLoading) {
      host.innerHTML = '<div class="muted">Loading APG cargo stations...</div>';
      return;
    }
    const rows = Array.isArray(f.apgCargoAllocations) ? f.apgCargoAllocations : [];
    const atrRows = Array.isArray(f.apgAtrRowFreightAllocations) ? f.apgAtrRowFreightAllocations : [];
    const isFullFreighter = isFullFreighterFlight(f);
    const isTestLayout = Boolean(f.cargoTestMode);
    normalizeAtrRowFreightForOccupancy(f);
    const showAtrRows = false;
    const totals = cargoTotalsForFlight(f);
    const renderHoldPanel = () => rows.length ? `
      <div class="cargo-hold-grid">
        ${rows.map((row) => `
          <section class="cargo-hold-card" data-cargo-row="${escapeHtml(row.label)}">
            <div class="cargo-hold-top">
              <div class="cargo-hold-name">${escapeHtml(row.label)}</div>
              <div class="cargo-hold-total" data-cargo-total="${escapeHtml(row.label)}">${(Number(row.baggage_kg || 0) + Number(row.freight_kg || 0)).toFixed(1)} kg</div>
            </div>
            <div class="cargo-hold-fields">
              <label class="cargo-field">
                <span>Baggage Kg</span>
                <input type="number" min="0" step="0.1" class="form-control cargo-baggage-input" data-label="${escapeHtml(row.label)}" value="${Number(row.baggage_kg || 0).toFixed(1)}">
              </label>
              <label class="cargo-field">
                <span>Cargo Kg</span>
                <input type="number" min="0" step="0.1" class="form-control cargo-freight-input" data-label="${escapeHtml(row.label)}" value="${Number(row.freight_kg || 0).toFixed(1)}">
              </label>
            </div>
          </section>
        `).join("")}
      </div>
    ` : '<div class="muted">No APG hold stations found on this plan.</div>';
    const renderCargoTestPanel = () => rows.length ? `
      <section class="cargo-test-workspace" aria-label="Cargo test loading workspace">
        <header class="cargo-test-intro">
          <div>
            <span class="cargo-test-eyebrow">Loadmaster workspace</span>
            <h4>Hold loading plan</h4>
            <p>Enter the physical load by hold. The live weight and balance check above updates as you work.</p>
          </div>
          <div class="cargo-test-total">
            <span>Total hold load</span>
            <strong>${(totals.baggageTotal + totals.holdFreightTotal).toFixed(0)} <small>kg</small></strong>
          </div>
        </header>
        <div class="cargo-test-checklist" aria-label="Loading steps">
          <span><b>1</b> Confirm baggage</span>
          <span><b>2</b> Load C1 and C2</span>
          <span><b>3</b> Check live limits</span>
        </div>
        <div class="cargo-test-holds">
          ${rows.map((row, index) => `
            <section class="cargo-test-hold" data-cargo-row="${escapeHtml(row.label)}">
              <div class="cargo-test-hold-head">
                <span class="cargo-test-hold-number">${String(index + 1).padStart(2, "0")}</span>
                <div><span>Aircraft hold</span><h5>${escapeHtml(row.label)}</h5></div>
                <strong data-cargo-total="${escapeHtml(row.label)}">${(Number(row.baggage_kg || 0) + Number(row.freight_kg || 0)).toFixed(1)} kg</strong>
              </div>
              <div class="cargo-test-fields">
                <label><span>Baggage</span><div><input type="number" min="0" step="0.1" inputmode="decimal" class="form-control cargo-baggage-input" data-label="${escapeHtml(row.label)}" value="${Number(row.baggage_kg || 0).toFixed(1)}"><em>kg</em></div></label>
                <label><span>Cargo</span><div><input type="number" min="0" step="0.1" inputmode="decimal" class="form-control cargo-freight-input" data-label="${escapeHtml(row.label)}" value="${Number(row.freight_kg || 0).toFixed(1)}"><em>kg</em></div></label>
              </div>
            </section>
          `).join("")}
        </div>
        <footer class="cargo-test-footnote">Test layout: values use the flight’s normal saved cargo allocation.</footer>
      </section>
    ` : '<div class="muted">No C1 or C2 hold stations found on this plan.</div>';
    const sideInput = (row, side) => {
      const rowNumber = Number(row.row_number || 0);
      const seats = side === "left" ? [`${rowNumber}A`, `${rowNumber}B`] : [`${rowNumber}C`, `${rowNumber}D`];
      const occupied = atrRowSideOccupants(f, rowNumber, side);
      const locked = occupied.length > 0;
      const value = side === "left" ? row.left_freight_kg : row.right_freight_kg;
      const label = side === "left" ? "A/B" : "C/D";
      const detail = locked ? `Occupied ${occupied.join(", ")}` : seats.join(" ");
      return `
        <label class="cargo-field cargo-row-side ${locked ? "is-locked" : ""}">
          <span>${label}</span>
          <input type="number" min="0" step="0.1" class="form-control atr-row-freight-input" data-label="${escapeHtml(row.label)}" data-side="${side}" value="${Number(value || 0).toFixed(1)}" ${locked ? "disabled" : ""}>
          <small>${escapeHtml(detail)}</small>
        </label>
      `;
    };
    const renderRowFreightPanel = () => showAtrRows ? `
      <div class="cargo-row-freight-grid">
        ${atrRows.map((row) => `
          <section class="cargo-row-freight-card" data-atr-row="${escapeHtml(row.label)}">
            <div class="cargo-hold-top">
              <div class="cargo-hold-name">${escapeHtml(row.label)}</div>
              <div class="cargo-hold-total" data-atr-row-total="${escapeHtml(row.label)}">${((Number(row.left_freight_kg) || 0) + (Number(row.right_freight_kg) || 0)).toFixed(1)} kg</div>
            </div>
            <div class="cargo-row-side-grid">
              ${sideInput(row, "left")}
              ${sideInput(row, "right")}
            </div>
          </section>
        `).join("")}
      </div>
    ` : '<div class="muted">Row cargo is only available when APG exposes row loading stations.</div>';
    const allocations = f.freightAllocation?.allocations || [];
    const allocatedFreightSeats = new Set(allocations.flatMap((item) => item.seats || []));
    const occupiedSeats = new Set((f.pax_list || []).map((p) => String(p.Seat || p.SeatNumber || p.SeatNo || "").trim().toUpperCase()).filter(Boolean));
    const cfg = seatmapConfigForFlight(f) || { rows: [], left: [], right: [], jumpSeat: true };
    const freightPairs = [];
    const freightRows = [];
    if (cfg) {
      cfg.rows.forEach((rowNumber) => {
        let left = [...cfg.left];
        let right = [...cfg.right];
        if (cfg.rowSeats?.[rowNumber]) { left = [...cfg.rowSeats[rowNumber].left]; right = [...cfg.rowSeats[rowNumber].right]; }
        else if (cfg.hasRow0C && rowNumber === 0) { left = []; right = ["C"]; }
        if (!cfg.rowSeats && cfg.lastRowMode === "4-inline" && rowNumber === cfg.rows[cfg.rows.length - 1]) { left = ["A", "B"]; right = ["C", "D"]; }
        if (!cfg.rowSeats && cfg.lastRowSeats && rowNumber === cfg.rows[cfg.rows.length - 1]) { left = [...cfg.lastRowSeats.left]; right = [...cfg.lastRowSeats.right]; }
        const leftSeats = left.map((column) => `${rowNumber}${column}`);
        const rightSeats = right.map((column) => `${rowNumber}${column}`);
        if (leftSeats.length === 2) freightPairs.push(leftSeats);
        if (rightSeats.length === 2) freightPairs.push(rightSeats);
        freightRows.push({ rowNumber, leftSeats, rightSeats });
      });
    }
    const selectedFreightPairs = (seats) => freightPairs.filter((pair) => pair.every((seat) => seats.includes(seat)));
    const isCompleteFreightPairSelection = (seats) => {
      if (!seats.length || seats.length % 2) return false;
      const pairedSeats = new Set(selectedFreightPairs(seats).flat());
      return pairedSeats.size === seats.length && seats.every((seat) => pairedSeats.has(seat));
    };
    const renderFreightSeat = (seat) => {
      const occupied = occupiedSeats.has(seat);
      return `<button type="button" class="seat freight-seat ${occupied ? "seat-adult" : "seat-empty"}" data-freight-seat="${escapeHtml(seat)}" ${occupied || allocatedFreightSeats.has(seat) ? "disabled" : ""}>${escapeHtml(seat.replace(/^\d+/, ""))}</button>`;
    };
    const renderFreightBlock = (seats) => {
      const allocation = allocations.find((item) => item.seats.length === 2 && item.seats.every((seat) => seats.includes(seat)));
      if (allocation) {
        const conflicts = seatBagPassengerConflicts(f, seats);
        const restricted = seatBagRestrictedPax(f, seats);
        const front = seatBagFrontConflicts(f, seats);
        const warning = conflicts.length || restricted.length || (front.length && !allocation.override);
        return `<button type="button" class="freight-seatbag ${warning ? "has-conflict" : ""}" data-edit-seatbag="${escapeHtml(allocation.id)}">
          <span>${restricted.length ? "⚠ Restricted pax" : conflicts.length ? "⚠ Occupied" : front.length ? "⚠ In front" : "Seat Bag"}</span>
          <strong>${Number(allocation.freight_kg || 0) > 0 ? `${Number(allocation.freight_kg).toFixed(1)} kg` : "Add weight"}</strong>
        </button>`;
      }
      return seats.map(renderFreightSeat).join("");
    };
    const freightAircraftMap = freightRows.map(({ rowNumber, leftSeats, rightSeats }) => `
      <div class="seat-row freight-seat-row">
        <div class="seat-label">${rowNumber}</div>
        <div class="seat-block">${leftSeats.length ? renderFreightBlock(leftSeats) : '<span class="seat seat-placeholder"></span>'}</div>
        <div class="seat-aisle"></div>
        <div class="seat-block">${rightSeats.length ? renderFreightBlock(rightSeats) : '<span class="seat seat-placeholder"></span>'}</div>
      </div>`).join("");
    const isAtrFreightMap = Boolean(cfg && (String(f.aircraft_type || "").toUpperCase().includes("ATR") || String(f.reg || "").toUpperCase().startsWith("ZK-MC")));
    const isSaabFreightMap = Boolean(cfg && !isAtrFreightMap);
    const normalizedReg = String(f.reg || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
    const cargoDisplayLabel = (label) => {
      const text = String(label || "");
      if (normalizedReg === "ZKCIZ") {
        if (/^HOLD\s*3\b/i.test(text)) return "C1";
        if (/^HOLD\s*4\b/i.test(text)) return "C2";
      }
      return text;
    };
    const mapHold = (row, compact = false) => {
      const label = String(row.label || "");
      const displayLabel = cargoDisplayLabel(label);
      if (compact) return `<button type="button" class="freight-map-hold-compact" data-compact-hold="${escapeHtml(label)}" title="${escapeHtml(label)} — ${Number(row.freight_kg || 0).toFixed(1)} kg cargo"><strong>${escapeHtml(label.replace(/^HOLD\s*/i, ""))}</strong><small>${Number(row.freight_kg || 0).toFixed(0)}</small></button>`;
      return `<div class="freight-map-hold" title="${escapeHtml(displayLabel)}">
        <strong>${escapeHtml(displayLabel)}</strong>
        <label>
          <span>Cargo kg</span>
          <input type="number" min="0" step="0.1" class="freight-map-hold-input" data-label="${escapeHtml(label)}" value="${Number(row.freight_kg || 0).toFixed(1)}">
        </label>
        <label>
          <span>Baggage kg</span>
          <input type="number" min="0" step="0.1" class="freight-map-baggage-input" data-label="${escapeHtml(label)}" value="${Number(row.baggage_kg || 0).toFixed(1)}">
        </label>
        <small>Total ${((Number(row.baggage_kg) || 0) + (Number(row.freight_kg) || 0)).toFixed(1)} kg</small>
      </div>`;
    };
    const holdLocation = (row) => {
      const label = String(row.label || "").trim().toUpperCase();
      const side = /(^|\s)(RH|RIGHT)($|\s)/.test(label) ? "right" : /(^|\s)(LH|LEFT)($|\s)/.test(label) ? "left" : "center";
      const end = /AFT|REAR/.test(label) ? "aft" : /FWD|FORWARD|FRONT/.test(label) ? "forward" : "aft";
      return `${end}-${side}`;
    };
    const holdsByLocation = new Map();
    const saabZoneRows = [];
    rows.forEach((row) => {
      const label = String(row.label || "").trim().toUpperCase();
      if (normalizedReg === "ZKCIZ" && /REAR\s+CARGO\s+IN\s+AFT\s+GALLEY/.test(label)) return;
      if (isSaabFreightMap && (/^(?:CARGO\s*)?(?:A|[BC]\s*\d+)$/.test(label) || /^ZONE\s*A$/.test(label) || /^(?:CARGO\s*)?0$/.test(label))) {
        saabZoneRows.push(row);
        return;
      }
      const key = holdLocation(row);
      if (!holdsByLocation.has(key)) holdsByLocation.set(key, []);
      holdsByLocation.get(key).push(row);
    });
    const holdsAt = (key) => (holdsByLocation.get(key) || []).map((row) => mapHold(row)).join("");
    const saabZoneSort = (row) => {
      const label = String(row.label || "").toUpperCase();
      if (/^(?:(?:CARGO|ZONE)\s*)?A$/.test(label)) return -1;
      const match = label.match(/^(?:CARGO\s*)?([BC])\s*(\d+)$/);
      if (match) return (match[1] === "B" ? 0 : 2000) + Number(match[2]);
      return 1000; // Cargo 0: after B zones and before C zones.
    };
    const saabZonesHtml = saabZoneRows.sort((a, b) => saabZoneSort(a) - saabZoneSort(b)).map((row) => `<div class="freight-saab-hold">${mapHold(row, isFullFreighter)}</div>`).join("");
    const atrHoldRow = (end) => {
      const left = holdsAt(`${end}-left`);
      const center = holdsAt(`${end}-center`);
      const right = holdsAt(`${end}-right`);
      if (!left && !center && !right) return "";
      return `<div class="freight-hold-deck freight-hold-deck-${end}">
        <div class="freight-hold-side">${left}</div>
        <div class="freight-hold-centre">${center}</div>
        <div class="freight-hold-side">${right}</div>
      </div>`;
    };
    const jumpSeatHtml = `<div class="freight-map-jump"><button type="button" class="seat seat-jump ${f.jumpseatOccupied ? "seat-adult" : "seat-empty"}" data-edit-jumpseat aria-label="Edit jumpseat passenger">JS</button><small>${f.jumpseatName ? escapeHtml(f.jumpseatName) : (f.jumpseatOccupied ? "Occupied (name needed)" : "Jump Seat")}</small></div>`;
    const forwardAircraftLoads = isAtrFreightMap ? `${jumpSeatHtml}${atrHoldRow("forward")}` : jumpSeatHtml;
    const aftAircraftLoads = isAtrFreightMap
      ? atrHoldRow("aft")
      : `${saabZonesHtml}${holdsAt("aft-left")}${holdsAt("aft-center")}${holdsAt("aft-right")}`;
    const cargoSummaryHtml = isFullFreighter ? `
      <div class="cargo-summary-strip is-freighter">
        <div class="cargo-summary-item cargo-summary-item-emphasis">
          <span>Total cargo</span>
          <strong id="cargoFreightKg">${totals.freightTotal.toFixed(1)} kg</strong>
        </div>
      </div>
    ` : `
      <div class="cargo-summary-strip">
        <div class="cargo-summary-item"><span>DCS baggage total</span><strong>${totals.dcsBaggage.toFixed(1)} kg</strong></div>
        <div class="cargo-summary-item"><span>Allocated baggage</span><strong id="cargoAllocatedKg">${totals.baggageTotal.toFixed(1)} kg</strong></div>
        <div class="cargo-summary-item"><span>Cargo added</span><strong id="cargoFreightKg">${totals.freightTotal.toFixed(1)} kg</strong></div>
        <div class="cargo-summary-item cargo-summary-item-emphasis"><span id="cargoRemainingStatus">Baggage remaining</span><strong id="cargoRemainingKg">${Math.abs(totals.remaining).toFixed(1)} kg</strong></div>
      </div>
    `;
    const renderFreightPanel = () => cfg ? `
      <div class="freight-editor ${isFullFreighter ? "is-full-freighter" : ""} ${isSaabFreightMap ? "is-saab-map" : ""}" data-freight-editor>
        <div class="cargo-editor-head freight-editor-head">
          <div><div class="card-title">${isFullFreighter ? "Cargo Aircraft Zones" : "Seat-bag Cargo"}</div><div class="card-sub">${isFullFreighter ? "This is a cargo aircraft. Only the APG cargo zones are shown." : "Select one or more adjacent seat pairs, convert them together, then click each seat bag to enter its weight."}</div></div>
          ${isFullFreighter ? "" : '<div class="freight-header-actions"><span data-freight-selection>Select one or more adjacent pairs.</span><button type="button" class="btn btn-ghost" data-freight-settings>Settings</button><button type="button" class="btn btn-primary" data-convert-freight disabled>Convert to Seat Bags</button></div>'}
        </div>
        <div class="freight-aircraft-with-trim">
          <div class="freight-aircraft">
            <div class="freight-aircraft-nose" aria-hidden="true"></div>
            <div class="freight-aircraft-map seatmap-grid">
              ${forwardAircraftLoads}
              ${isFullFreighter ? "" : freightAircraftMap}
              ${aftAircraftLoads}
            </div>
            <div class="freight-aircraft-tail" aria-hidden="true"></div>
          </div>
          ${renderCargoTrimBar(f)}
        </div>
        ${cargoSummaryHtml}
      </div>
    ` : '<div class="muted">A cargo seat map is not available for this aircraft type.</div>';
    host.innerHTML = `
      <div class="cargo-editor-shell">
        <div class="cargo-editor-panel"><strong>Automatic equipment</strong><p>${(() => { const loads = automaticEquipmentLoads(f); return loads ? (Object.entries(loads).map(([label, mass]) => `${escapeHtml(label)}: ${Number(mass).toFixed(1)} kg`).join(" | ") || "No automatic equipment configured") : "EMK could not be calculated from the flight times."; })()}</p></div>
        ${f.cargoAllocationStale ? `<div class="cargo-stale-warning"><div><strong>Out of date</strong><span>Cargo or seat-bag weights were updated on another device.</span></div><button type="button" class="btn btn-primary" data-refresh-saved-cargo>Refresh</button></div>` : ""}
        <div class="cargo-editor-panel" data-cargo-panel="${isTestLayout ? "test" : "freight"}">
          ${isTestLayout ? renderCargoTestPanel() : renderFreightPanel()}
        </div>
      </div>
    `;
    host.querySelector("[data-edit-jumpseat]")?.addEventListener("click", () => openJumpseatPassenger(f));
    host.querySelectorAll("[data-cargo-tab]").forEach((btn) => {
      btn.addEventListener("click", () => {
        f.apgCargoEditorTab = btn.getAttribute("data-cargo-tab") || "holds";
        renderCargoEditor(f);
      });
    });
    host.querySelectorAll(".cargo-baggage-input, .cargo-freight-input").forEach((input) => {
      input.addEventListener("input", () => {
        const label = input.getAttribute("data-label") || "";
        const row = (f.apgCargoAllocations || []).find((item) => item.label === label);
        if (!row) return;
        const baggageInput = host.querySelector(`.cargo-baggage-input[data-label="${CSS.escape(label)}"]`);
        const freightInput = host.querySelector(`.cargo-freight-input[data-label="${CSS.escape(label)}"]`);
        row.baggage_kg = Math.max(0, Number(baggageInput?.value || 0));
        row.freight_kg = Math.max(0, Number(freightInput?.value || 0));
        cacheCargoAllocationsForFlight(f);
        updateCargoEditorSummary(f);
        renderCargoWeightsSummary(f);
      });
      input.addEventListener("change", () => persistCargoAllocation(f).catch((err) => alert(err.message || String(err))));
    });
    host.querySelectorAll(".atr-row-freight-input").forEach((input) => {
      input.addEventListener("input", () => {
        const label = input.getAttribute("data-label") || "";
        const side = input.getAttribute("data-side") || "";
        const row = (f.apgAtrRowFreightAllocations || []).find((item) => item.label === label);
        if (!row) return;
        if (side === "left") row.left_freight_kg = Math.max(0, Number(input.value || 0));
        if (side === "right") row.right_freight_kg = Math.max(0, Number(input.value || 0));
        normalizeAtrRowFreightForOccupancy(f);
        cacheCargoAllocationsForFlight(f);
        updateCargoEditorSummary(f);
        renderCargoWeightsSummary(f);
      });
      input.addEventListener("change", () => persistCargoAllocation(f).catch((err) => alert(err.message || String(err))));
    });
    host.querySelectorAll(".freight-map-hold-input").forEach((input) => {
      input.addEventListener("input", () => {
        const label = input.getAttribute("data-label") || "";
        const row = (f.apgCargoAllocations || []).find((item) => item.label === label);
        if (!row) return;
        row.freight_kg = Math.max(0, Number(input.value || 0));
        const holdsTabInput = host.querySelector(`.cargo-freight-input[data-label="${CSS.escape(label)}"]`);
        if (holdsTabInput) holdsTabInput.value = row.freight_kg.toFixed(1);
        cacheCargoAllocationsForFlight(f);
        updateCargoEditorSummary(f);
        renderCargoWeightsSummary(f);
        const card = input.closest(".freight-map-hold");
        const total = card?.querySelector("small");
        if (total) total.textContent = `Total ${((Number(row.baggage_kg) || 0) + row.freight_kg).toFixed(1)} kg`;
      });
      input.addEventListener("change", () => persistCargoAllocation(f).catch((err) => alert(err.message || String(err))));
    });
    host.querySelectorAll(".freight-map-baggage-input").forEach((input) => {
      input.addEventListener("input", () => {
        const label = input.getAttribute("data-label") || "";
        const row = (f.apgCargoAllocations || []).find((item) => item.label === label);
        if (!row) return;
        row.baggage_kg = Math.max(0, Number(input.value || 0));
        const holdsTabInput = host.querySelector(`.cargo-baggage-input[data-label="${CSS.escape(label)}"]`);
        if (holdsTabInput) holdsTabInput.value = row.baggage_kg.toFixed(1);
        cacheCargoAllocationsForFlight(f);
        updateCargoEditorSummary(f);
        renderCargoWeightsSummary(f);
        const card = input.closest(".freight-map-hold");
        const total = card?.querySelector("small");
        if (total) total.textContent = `Total ${(row.baggage_kg + (Number(row.freight_kg) || 0)).toFixed(1)} kg`;
      });
      input.addEventListener("change", () => persistCargoAllocation(f).catch((err) => alert(err.message || String(err))));
    });
    host.querySelector("[data-refresh-saved-cargo]")?.addEventListener("click", async (event) => {
      const button = event.currentTarget;
      button.disabled = true;
      button.textContent = "Refreshing...";
      try {
        await Promise.all([fetchPersistedCargoAllocation(f, { apply: true }), populateFreightAllocation(f, true)]);
        if (selectedFlight === f) renderCargoEditor(f);
      } catch (err) {
        alert(err.message || String(err));
        button.disabled = false;
        button.textContent = "Refresh";
      }
    });
    host.querySelectorAll("[data-compact-hold]").forEach((button) => button.addEventListener("click", () => {
      const row = (f.apgCargoAllocations || []).find((item) => item.label === button.dataset.compactHold);
      if (row) openFreightHoldWeightModal(f, row);
    }));
    const updateFreightCalculation = () => {
      const editor = host.querySelector("[data-freight-editor]");
      if (!editor) return;
      const seats = [...editor.querySelectorAll("[data-freight-seat].selected")].map((node) => node.dataset.freightSeat);
      const pairs = selectedFreightPairs(seats);
      const selection = editor.querySelector("[data-freight-selection]");
      const convert = editor.querySelector("[data-convert-freight]");
      if (selection) selection.textContent = seats.length ? `Selected: ${seats.join(" + ")} (${pairs.length} seat bag${pairs.length === 1 ? "" : "s"})` : "Select one or more adjacent pairs.";
      if (convert) convert.disabled = !isCompleteFreightPairSelection(seats);
    };
    host.querySelectorAll("[data-freight-seat]:not(:disabled)").forEach((button) => button.addEventListener("click", () => {
      const selected = [...host.querySelectorAll("[data-freight-seat].selected")].map((node) => node.dataset.freightSeat);
      if (button.classList.contains("selected")) button.classList.remove("selected");
      else button.classList.add("selected");
      updateFreightCalculation();
    }));
    host.querySelector("[data-freight-settings]")?.addEventListener("click", openCargoSettings);
    host.querySelector("[data-convert-freight]")?.addEventListener("click", async (event) => {
      const seats = [...host.querySelectorAll("[data-freight-seat].selected")].map((node) => node.dataset.freightSeat);
      if (!isCompleteFreightPairSelection(seats)) return;
      const pairs = selectedFreightPairs(seats);
      const frontSeats = [...new Set(pairs.flatMap((pair) => seatBagFrontConflicts(f, pair)))];
      const override = frontSeats.length
        ? confirm(`Passenger seated immediately in front at ${frontSeats.join(", ")}. Convert these seat bags with an override?`)
        : false;
      if (frontSeats.length && !override) return;
      const convertButton = event.currentTarget;
      convertButton.disabled = true;
      try {
        const allocations = (f.freightAllocation?.allocations || []).map((item) => ({ seats: item.seats, freight_kg: item.freight_kg, override: item.override }));
        pairs.forEach((pair) => allocations.push({ seats: pair, freight_kg: 0, override }));
        const resp = await fetch(freightUrl(f), { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ allocations, aircraft_type: f.aircraft_type || "", reg: f.reg || "", expected_revision: Number(f.freightAllocation?.revision || 0) }) });
        const data = await resp.json();
        if (resp.status === 409 || data.stale) {
          f.cargoAllocationStale = true;
          if (selectedFlight === f) renderCargoEditor(f);
          throw new Error(data.error || "Seat-bag data was updated on another device. Refresh before saving.");
        }
        if (!resp.ok || data.ok === false) throw new Error(data.error || "Unable to convert selected seats");
        f.freightAllocation = data;
        if (selectedFlight === f) {
          renderCargoEditor(f);
          renderCargoWeightsSummary(f);
        }
      } catch (err) {
        alert(err.message || String(err));
        convertButton.disabled = false;
      }
    });
    host.querySelectorAll("[data-edit-seatbag]").forEach((button) => button.addEventListener("click", () => {
      const item = (f.freightAllocation?.allocations || []).find((row) => row.id === button.dataset.editSeatbag);
      if (item) openSeatBagWeightModal(f, [...item.seats]);
    }));
    updateFreightCalculation();
    updateCargoEditorSummary(f);
  }

  async function populateCargoEditor(f) {
    const host = cargoEditor;
    if (!host || !f) return;
    try {
      const response = await fetch(freightSettingsUrl);
      const settings = await response.json();
      if (!response.ok || !settings.ok) throw new Error(settings.error || "Unable to load equipment settings");
      equipmentSettings = settings.equipment || {};
    } catch (err) {
      host.textContent = `Unable to load equipment settings: ${err.message || err}`;
      return;
    }
    if (!getApgPlanId(f.apg_plan_id)) {
      renderCargoEditor(f);
      return;
    }
    if (f.apgCargoStationsLoaded) {
      ensureCargoAllocations(f, f.apgCargoStations);
      if (f.cargoAllocationRevision === undefined) {
        await fetchPersistedCargoAllocation(f, { apply: true });
      }
      renderCargoEditor(f);
      renderCargoWeightsSummary(f);
      return;
    }
    f.apgCargoLoading = true;
    renderCargoEditor(f);
    try {
      const stations = await fetchApgCargoStations(getApgPlanId(f.apg_plan_id));
      if (selectedFlight !== f) return;
      f.apgCargoStations = stations;
      f.apgCargoStationsLoaded = true;
      ensureCargoAllocations(f, stations);
      await fetchPersistedCargoAllocation(f, { apply: true });
    } catch (err) {
      if (selectedFlight !== f) return;
      host.innerHTML = `<div class="muted">Failed to load APG cargo stations: ${escapeHtml(err.message || String(err))}</div>`;
      return;
    } finally {
      f.apgCargoLoading = false;
    }
    if (selectedFlight === f) {
      renderCargoEditor(f);
      // The weight/trim card may have rendered while allocations were still
      // loading. Re-render it now so hold baggage and freight are included.
      renderCargoWeightsSummary(f);
    }
  }

  function projectedLoadedTrim(f, apgTrim) {
    if (!apgTrim?.available || !Array.isArray(apgTrim.station_loads)) return apgTrim;
    const loads = new Map(apgTrim.station_loads.map((row) => [String(row.label || "").trim().toLowerCase(), {
      label: String(row.label || ""), mass: Number(row.mass || 0), arm: Number(row.arm),
    }]));
    const equipment = automaticEquipmentLoads(f);
    if (!equipment) return { available: false, reason: "Cannot calculate EMK from flight times; confirm in APG." };
    for (const [label, mass] of Object.entries(equipment)) {
      const load = loads.get(label.toLowerCase());
      if (!load && mass) return { available: false, reason: `${label} station is unavailable; confirm in APG.` };
      if (load) load.mass = mass;
    }
    loads.forEach((load, key) => {
      if (key.startsWith("passenger ") || /^row\s+\d+$/.test(key)) load.mass = 0;
    });
    let selectedSeat = "";
    if (f?.jumpseatStateSet) {
      const jumpStations = apgTrim.station_loads.filter((row) => ["jumpseat", "observer"].includes(String(row.label || "").trim().toLowerCase()));
      if (jumpStations.length !== 1) return { available: false, reason: "APG must have exactly one Jumpseat or Observer station; confirm trim in APG." };
      const jumpLoad = loads.get(String(jumpStations[0].label).trim().toLowerCase());
      if (!jumpLoad || !Number.isFinite(jumpLoad.arm)) return { available: false, reason: "APG jumpseat station arm is unavailable; confirm trim in APG." };
      jumpLoad.mass = f.jumpseatOccupied ? Math.max(0, Number(f.jumpseatWeightKg ?? 86)) : 0;
      if (f.jumpseatOccupied && f.jumpseatPassenger) {
        const keys = ["BookingReferenceID", "NamePrefix", "GivenName", "Surname", "DateOfBirth"];
        const matches = (f.pax_list || []).filter((p) => keys.every((k) => !f.jumpseatPassenger[k] || String(p[k] || "").trim().toUpperCase() === f.jumpseatPassenger[k]));
        if (matches.length !== 1) return { available: false, reason: "Jumpseat passenger cannot be uniquely matched; confirm trim in APG." };
        selectedSeat = normalizeSeatCode(matches[0].Seat || matches[0].SeatNumber || matches[0].SeatNo || "");
        if (selectedSeat && (f.pax_list || []).filter((p) => normalizeSeatCode(p.Seat || p.SeatNumber || p.SeatNo || "") === selectedSeat).length > 1) return { available: false, reason: "A cabin seat has multiple passenger loads; confirm trim in APG." };
        if (selectedSeat && (f.pax_list || []).some((p) => ["INF", "IN", "INFANT"].includes(String(p.PassengerType || p.passengerType || "").toUpperCase()) && !normalizeSeatCode(p.Seat || p.SeatNumber || p.SeatNo || ""))) return { available: false, reason: "An infant may share a passenger load; confirm trim in APG." };
      }
    }
    Object.entries(f?.apg_passenger_seat_loads || {}).forEach(([rawSeat, rawMass]) => {
      const seat = normalizeSeatCode(rawSeat);
      const passengerMass = seat === selectedSeat ? 0 : Math.max(0, Number(rawMass || 0));
      if (!seat || passengerMass <= 0) return;
      const individualLoad = loads.get(`passenger ${seat.toLowerCase()}`);
      if (individualLoad) {
        individualLoad.mass += passengerMass;
        return;
      }
      const rowMatch = seat.match(/^(\d+)/);
      const rowLoad = rowMatch ? loads.get(`row ${rowMatch[1]}`) : null;
      if (rowLoad) rowLoad.mass += passengerMass;
    });
    (f?.apgCargoAllocations || []).forEach((row) => {
      const load = loads.get(String(row.label || "").trim().toLowerCase());
      if (load) load.mass = Math.max(0, Number(row.baggage_kg || 0) + Number(row.freight_kg || 0));
    });
    const atrSeatBagMassByRow = new Map();
    (f?.freightAllocation?.allocations || []).forEach((allocation) => {
      const seats = allocation.seats || [];
      const perSeat = Number(allocation.per_seat_kg || 0);
      let usedIndividualStations = false;
      seats.forEach((seat) => {
        const load = loads.get(`passenger ${String(seat).trim().toLowerCase()}`);
        if (load) {
          // A seat bag is an additional load at the passenger station.  The
          // passenger mass has already been rebuilt from DCS above, so
          // replacing it here made the trim and weight cards disagree.
          load.mass += perSeat;
          usedIndividualStations = true;
        }
      });
      if (!usedIndividualStations && seats.length) {
        const match = String(seats[0]).match(/^(\d+)/);
        if (match) atrSeatBagMassByRow.set(match[1], (atrSeatBagMassByRow.get(match[1]) || 0) + Number(allocation.total_kg || 0));
      }
    });
    atrSeatBagMassByRow.forEach((mass, rowNumber) => {
      const load = loads.get(`row ${rowNumber}`);
      if (load) load.mass += mass;
    });
    let mass = 0;
    let moment = 0;
    loads.forEach((load) => {
      if (!Number.isFinite(load.arm) || load.mass <= 0) return;
      mass += load.mass;
      moment += load.mass * load.arm;
    });
    if (mass <= 0) return apgTrim;
    const cgArm = moment / mass;
    const lemac = Number(apgTrim.lemac);
    const mac = Number(apgTrim.mac);
    const forwardArm = Number(apgTrim.scale_forward_arm);
    const aftArm = Number(apgTrim.scale_aft_arm);
    const envelope = saabOperationalTrimEnvelope(f, apgTrim)
      || longitudinalEnvelopeAtMass(apgTrim.envelope_points, mass);
    const withinEnvelope = envelope.available
      ? Boolean(envelope.massInRange && cgArm >= envelope.forwardArm && cgArm <= envelope.aftArm)
      : null;
    return {
      ...apgTrim,
      mass,
      moment,
      cg_arm: cgArm,
      percent_mac: Number.isFinite(lemac) && mac > 0 ? ((cgArm - lemac) / mac) * 100 : apgTrim.percent_mac,
      position_percent: aftArm > forwardArm ? Math.max(0, Math.min(100, ((cgArm - forwardArm) / (aftArm - forwardArm)) * 100)) : 50,
      envelope,
      within_envelope: withinEnvelope,
      projected: true,
    };
  }

  function longitudinalEnvelopeAtMass(rawPoints, mass) {
    const points = (Array.isArray(rawPoints) ? rawPoints : []).map((point) => ({
      mass: Number(point?.mass), arm: Number(point?.arm),
    })).filter((point) => Number.isFinite(point.mass) && Number.isFinite(point.arm));
    if (points.length < 3 || !Number.isFinite(mass)) return { available: false };
    const masses = points.map((point) => point.mass);
    const minMass = Math.min(...masses);
    const maxMass = Math.max(...masses);
    const intersections = [];
    points.forEach((a, index) => {
      const b = points[(index + 1) % points.length];
      if (a.mass === b.mass) {
        if (Math.abs(mass - a.mass) < 0.001) intersections.push(a.arm, b.arm);
        return;
      }
      if (mass < Math.min(a.mass, b.mass) || mass > Math.max(a.mass, b.mass)) return;
      const ratio = (mass - a.mass) / (b.mass - a.mass);
      intersections.push(a.arm + ratio * (b.arm - a.arm));
    });
    const overallForwardArm = Math.min(...points.map((point) => point.arm));
    const overallAftArm = Math.max(...points.map((point) => point.arm));
    if (intersections.length < 2) return {
      available: true, massInRange: false, minMass, maxMass, overallForwardArm, overallAftArm,
    };
    return {
      available: true, massInRange: mass >= minMass && mass <= maxMass,
      minMass, maxMass, forwardArm: Math.min(...intersections), aftArm: Math.max(...intersections),
      overallForwardArm, overallAftArm,
    };
  }

  function saabOperationalTrimEnvelope(f, trim) {
    const reg = String(f?.reg || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
    const type = String(f?.aircraft_type || "").toUpperCase();
    const isSaab = type.includes("SAAB") || type.includes("SF3") || reg.startsWith("ZKCI") || reg.startsWith("ZKKR");
    if (!isSaab) return null;
    // Registration is authoritative for our Saab fleet. Envision's generic
    // type text can say 340B for ZK-CIT even though its loading sheet is 340A.
    const is340B = reg === "ZKCIZ" || (!reg && type.includes("340B"));
    const forwardPercent = is340B ? 15.82592593 : 17.38719646;
    const landingForwardPercent = is340B ? 14.81759259 : 16.34048775;
    const aftPercent = is340B ? 37.4 : 33.52538774;
    const lemac = Number(trim?.lemac);
    const mac = Number(trim?.mac);
    if (!Number.isFinite(lemac) || !Number.isFinite(mac) || mac <= 0) return null;
    return {
      available: true,
      massInRange: true,
      forwardArm: lemac + (forwardPercent / 100) * mac,
      aftArm: lemac + (aftPercent / 100) * mac,
      overallForwardArm: lemac + (landingForwardPercent / 100) * mac,
      overallAftArm: lemac + (aftPercent / 100) * mac,
      forwardPercent,
      landingForwardPercent,
      aftPercent,
      source: is340B ? "SF340B" : "SF340A",
    };
  }

  function trimDisplayState(trim) {
    const envelope = trim?.envelope || {};
    if (!envelope.available) return { key: "unknown", label: "Envelope unavailable", detail: "Confirm trim in APG." };
    const rangeLabel = envelope.source
      ? `${envelope.source} ${Number(envelope.forwardPercent).toFixed(1)}-${Number(envelope.aftPercent).toFixed(1)}% MAC. `
      : "";
    if (!envelope.massInRange) return {
      key: "outside", label: "Outside trim envelope",
      detail: `${rangeLabel}Loaded mass is outside the APG envelope range ${Number(envelope.minMass).toFixed(0)}-${Number(envelope.maxMass).toFixed(0)} kg.`,
    };
    const cg = Number(trim.cg_arm);
    const forward = Number(envelope.forwardArm);
    const aft = Number(envelope.aftArm);
    if (cg < forward) return { key: "outside", label: "Outside trim - nose heavy", detail: `${rangeLabel}${(forward - cg).toFixed(1)} cm forward of the limit.` };
    if (cg > aft) return { key: "outside", label: "Outside trim - tail heavy", detail: `${rangeLabel}${(cg - aft).toFixed(1)} cm aft of the limit.` };
    const nearest = Math.min(cg - forward, aft - cg);
    const span = Math.max(0.1, aft - forward);
    if (nearest / span <= 0.1) return { key: "near", label: "Near trim limit", detail: `${rangeLabel}${nearest.toFixed(1)} cm to the nearest limit.` };
    return { key: "within", label: "Within trim envelope", detail: `${rangeLabel}${nearest.toFixed(1)} cm to the nearest limit.` };
  }

  function renderCargoTrimBar(f) {
    const summary = f?.apgCargoWeightSummary;
    if (!summary) return '<aside class="cargo-trim-bar is-loading" aria-label="Loaded aircraft trim">Loading trim...</aside>';
    const trim = projectedLoadedTrim(f, summary.loaded_trim || null);
    if (!trim?.available) return `<aside class="cargo-trim-bar is-unavailable" aria-label="Loaded aircraft trim">Trim unavailable: ${escapeHtml(trim?.reason || "APG aircraft station arms are unavailable")}</aside>`;
    const trimState = trimDisplayState(trim);
    const envelope = trim.envelope || {};
    const scaleMin = envelope.available
      ? Math.min(Number(envelope.forwardArm ?? envelope.overallForwardArm), Number(trim.cg_arm))
      : Number(trim.scale_forward_arm);
    const scaleMax = envelope.available
      ? Math.max(Number(envelope.aftArm ?? envelope.overallAftArm), Number(trim.cg_arm))
      : Number(trim.scale_aft_arm);
    const scaleSpan = Math.max(0.1, scaleMax - scaleMin);
    const markerPosition = ((Number(trim.cg_arm) - scaleMin) / scaleSpan) * 100;
    const forwardPosition = envelope.forwardArm !== undefined ? ((Number(envelope.forwardArm) - scaleMin) / scaleSpan) * 100 : 0;
    const aftPosition = envelope.aftArm !== undefined ? ((Number(envelope.aftArm) - scaleMin) / scaleSpan) * 100 : 100;
    const massUnit = summary.units?.mass || "kg";
    const lengthUnit = summary.units?.length || "cm";
    return `
      <aside class="cargo-trim-bar trim-${trimState.key}" aria-label="Loaded aircraft trim">
        <div class="cargo-trim-bar-heading"><strong>Loaded Trim</strong><b>${Number(trim.percent_mac).toFixed(1)}% MAC</b></div>
        <div class="cargo-trim-bar-status" title="${escapeHtml(trimState.detail)}">${escapeHtml(trimState.label)}</div>
        <div class="cargo-trim-vertical-scale" aria-label="Nose to tail trim scale">
          <span class="cargo-trim-vertical-valid-range" style="top:${Math.max(0, forwardPosition).toFixed(1)}%;bottom:${Math.max(0, 100 - aftPosition).toFixed(1)}%" aria-hidden="true"></span>
          <span class="cargo-trim-vertical-marker" style="top:${Math.max(0, Math.min(100, markerPosition)).toFixed(1)}%" title="Current loaded CG"></span>
        </div>
        <div class="cargo-trim-bar-labels"><span>Nose</span><strong>CG ${Number(trim.cg_arm).toFixed(1)} ${escapeHtml(lengthUnit)}</strong><span>Tail</span></div>
        <small>${Number(trim.mass).toFixed(0)} ${escapeHtml(massUnit)} loaded</small>
      </aside>
    `;
  }

  function renderCargoWeightsSummary(f) {
    if (!cargoWeightsSummary) return;
    if (!getApgPlanId(f?.apg_plan_id)) {
      cargoWeightsSummary.innerHTML = '<div class="muted">No APG plan linked, so weight summary is unavailable.</div>';
      return;
    }
    const summary = f.apgCargoWeightSummary;
    if (f.apgCargoSummaryLoading && !summary) {
      cargoWeightsSummary.innerHTML = '<div class="muted">Loading APG weight summary...</div>';
      return;
    }
    if (!summary) {
      cargoWeightsSummary.innerHTML = '<div class="muted">APG weight summary not loaded yet.</div>';
      return;
    }
    const massUnit = summary.units?.mass || "kg";
    const { estimates, metrics: computed } = buildWeightMetrics(f, summary);
    const dow = summary.weights?.dow || null;
    const runway = summary.runway_analysis || {};
    const depRunway = runway.departure || null;
    const arrRunway = runway.arrival || null;
    const runwayCard = (item, label) => item ? `
      <div class="cargo-reference-card">
        <span>${escapeHtml(label)}</span>
        <strong>${escapeHtml([item.airport, item.runway].filter(Boolean).join(" ") || "Selected")}</strong>
        <small>${[
          item.max_weight ? `Max ${Number(item.max_weight).toFixed(0)} ${massUnit}` : "",
          item.plan_weight ? `Plan ${Number(item.plan_weight).toFixed(0)} ${massUnit}` : "",
          item.limit_code ? `Limit ${item.limit_code}` : "",
          item.limit_reason ? item.limit_reason : "",
          item.procedure ? item.procedure : "",
          item.eop ? `EOP ${item.eop}` : "",
          item.flaps ? item.flaps : "",
        ].filter(Boolean).map(escapeHtml).join(" / ") || "Runway analysis"}</small>
      </div>
    ` : "";
    const overallState = summarizeWeightBalance(computed);
    const detailsOpen = Boolean(f.apgCargoWeightDetailsOpen);
    const trim = projectedLoadedTrim(f, summary.loaded_trim || null);
    const trimState = trim?.available ? trimDisplayState(trim) : null;
    const trimEnvelope = trim?.envelope || {};
    const trimScaleMin = trimEnvelope.available
      ? Math.min(Number(trimEnvelope.forwardArm ?? trimEnvelope.overallForwardArm), Number(trim.cg_arm))
      : Number(trim?.scale_forward_arm);
    const trimScaleMax = trimEnvelope.available
      ? Math.max(Number(trimEnvelope.aftArm ?? trimEnvelope.overallAftArm), Number(trim.cg_arm))
      : Number(trim?.scale_aft_arm);
    const trimScaleSpan = Math.max(0.1, trimScaleMax - trimScaleMin);
    const trimMarkerPosition = ((Number(trim?.cg_arm) - trimScaleMin) / trimScaleSpan) * 100;
    const trimForwardPosition = trimEnvelope.forwardArm !== undefined ? ((Number(trimEnvelope.forwardArm) - trimScaleMin) / trimScaleSpan) * 100 : 0;
    const trimAftPosition = trimEnvelope.aftArm !== undefined ? ((Number(trimEnvelope.aftArm) - trimScaleMin) / trimScaleSpan) * 100 : 100;
    const trimHtml = trim?.available ? `
      <section class="cargo-trim-card trim-${trimState.key}" aria-label="Loaded aircraft trim">
        <div class="cargo-trim-heading">
          <div><strong>Loaded Trim</strong><span>Live calculation from the weights entered below and APG station arms</span></div>
          <div class="cargo-trim-value">${Number(trim.percent_mac).toFixed(1)}% MAC</div>
        </div>
        <div class="cargo-trim-status"><strong>${escapeHtml(trimState.label)}</strong><span>${escapeHtml(trimState.detail)}</span></div>
        <div class="cargo-trim-scale">
          <span class="cargo-trim-valid-range" style="left:${Math.max(0, trimForwardPosition).toFixed(1)}%;right:${Math.max(0, 100 - trimAftPosition).toFixed(1)}%" aria-hidden="true"></span>
          <span class="cargo-trim-marker" style="left:${Math.max(0, Math.min(100, trimMarkerPosition)).toFixed(1)}%" title="Current loaded CG"></span>
        </div>
        <div class="cargo-trim-labels"><span>Nose</span><strong>CG arm ${Number(trim.cg_arm).toFixed(1)} ${escapeHtml(summary.units?.length || "cm")}</strong><span>Tail</span></div>
        <div class="cargo-trim-meta">Loaded mass ${Number(trim.mass).toFixed(0)} ${massUnit} · Moment ${Number(trim.moment).toFixed(0)} ${massUnit}·${escapeHtml(summary.units?.length || "cm")}</div>
        <div class="cargo-trim-advisory">Loader guidance only — the operational weight and balance check must be completed in APG.</div>
      </section>
    ` : `<div class="cargo-trim-unavailable">Trim unavailable: ${escapeHtml(trim?.reason || "APG aircraft station arms are unavailable")}</div>`;
    const weightCardsHtml = computed.map((m) => `
      <div class="cargo-weight-card ${m.statusClass}">
        <div class="cargo-weight-card-top">
          <div>
            <div class="cargo-weight-title">${escapeHtml(m.title)}</div>
            <div class="cargo-weight-help">${escapeHtml(m.help)}</div>
          </div>
          <div class="weight-status-pill ${m.statusClass}">${m.statusText}</div>
        </div>
        <div class="cargo-weight-main">${m.current.toFixed(0)} <span>${massUnit}</span></div>
        <div class="cargo-weight-bar"><div class="cargo-weight-bar-fill ${m.statusClass}" style="width:${Math.max(0, Math.min(100, m.pct || 0)).toFixed(1)}%"></div></div>
        <div class="cargo-weight-meta">
          <div><span>${m.limitSource === "runway" ? "Runway max" : "Max"}</span><strong>${m.limit.toFixed(0)} ${massUnit}</strong></div>
          <div><span>Remaining</span><strong>${m.remaining.toFixed(0)} ${massUnit}</strong></div>
          <div><span>Used</span><strong>${m.pct.toFixed(0)}%</strong></div>
        </div>
        ${m.limitSource === "runway" && m.structuralLimit ? `<div class="cargo-weight-note">Structural max ${m.structuralLimit.toFixed(0)} ${massUnit}</div>` : ""}
        ${m.runwayLimit && m.limitSource !== "runway" ? `<div class="cargo-weight-note">Runway max ${m.runwayLimit.toFixed(0)} ${massUnit}</div>` : ""}
      </div>
    `).join("");
    cargoWeightsSummary.innerHTML = `
      <div class="cargo-safety-banner ${overallState.cls}">
        <div class="cargo-safety-title">${overallState.title}</div>
        <div class="cargo-safety-text">${overallState.text}</div>
        <div class="cargo-safety-focus">${overallState.subtext}</div>
      </div>
      <div class="cargo-weight-grid cargo-weight-rail">${weightCardsHtml}</div>
      <details class="cargo-weight-accordion" ${detailsOpen ? "open" : ""}>
        <summary>
          <span>Weight and estimate details</span>
          <small>${f.apgCargoSummaryLoading ? "Refreshing estimates..." : "Loaded, takeoff, landing and APG planning values"}</small>
        </summary>
        <div class="cargo-weight-accordion-body">
      <div class="cargo-reference-panel">
        <div class="cargo-reference-heading">Estimate Breakdown</div>
        <div class="cargo-reference-grid">
          ${dow ? `
            <div class="cargo-reference-card">
              <span>Operational empty weight</span>
              <strong>${Number(dow.current || 0).toFixed(0)} ${massUnit}</strong>
              <small>DOW</small>
            </div>
          ` : ""}
          <div class="cargo-reference-card">
            <span>Passenger estimate</span>
            <strong>${estimates.dcsPaxMass.toFixed(0)} ${massUnit}</strong>
            <small>From checked-in manifest</small>
          </div>
          <div class="cargo-reference-card">
            <span>Manual baggage</span>
            <strong>${estimates.allocatedBaggage.toFixed(0)} ${massUnit}</strong>
            <small>Entered by check-in</small>
          </div>
          <div class="cargo-reference-card">
            <span>Manual cargo</span>
            <strong>${estimates.freight.toFixed(0)} ${massUnit}</strong>
            <small>Entered by check-in</small>
          </div>
          <div class="cargo-reference-card cargo-reference-card-wide">
            <span>Fuel reference</span>
            <strong>Block ${Number(summary.fuel?.block || 0).toFixed(0)} / Taxi ${Number(summary.fuel?.taxi || 0).toFixed(0)} / Landing ${Number(summary.fuel?.landing || 0).toFixed(0)} ${massUnit}</strong>
            <small>APG planning values</small>
          </div>
          ${runwayCard(depRunway, "Departure runway")}
          ${runwayCard(arrRunway, "Arrival runway")}
        </div>
      </div>
      ${summary.aircraft_error ? `<div class="muted">Aircraft limits fallback warning: ${escapeHtml(summary.aircraft_error)}</div>` : ""}
      ${summary.ofp_error ? `<div class="muted">OFP warning: ${escapeHtml(summary.ofp_error)}</div>` : ""}
      ${summary.runway_analysis_error ? `<div class="muted">Runway analysis warning: ${escapeHtml(summary.runway_analysis_error)}</div>` : ""}
        </div>
      </details>
    `;
    const accordion = cargoWeightsSummary.querySelector(".cargo-weight-accordion");
    accordion?.addEventListener("toggle", () => {
      f.apgCargoWeightDetailsOpen = accordion.open;
    });
    const trimBar = cargoEditor?.querySelector(".cargo-trim-bar");
    if (trimBar) trimBar.outerHTML = renderCargoTrimBar(f);
  }

  function renderDetailWeightBalanceSummary(f, summary) {
    const host = document.getElementById("detailWeightBalanceBody");
    if (!host) return;
    const { metrics } = buildWeightMetrics(f, summary);
    const overall = summarizeWeightBalance(metrics);
    host.innerHTML = `
      <div class="wb-inline-status ${overall.cls}">
        <div class="wb-inline-title">${overall.title}</div>
        <div class="wb-inline-text">${overall.subtext}</div>
      </div>
    `;
  }

  async function populateDetailWeightBalance(f) {
    const host = document.getElementById("detailWeightBalanceBody");
    if (!host || !f) return;
    const planId = getApgPlanId(f.apg_plan_id);
    if (!planId) {
      host.innerHTML = '<div class="muted">No APG plan linked, so W&B limits are unavailable.</div>';
      return;
    }
    if (f.apgCargoWeightSummary) {
      renderDetailWeightBalanceSummary(f, f.apgCargoWeightSummary);
      return;
    }
    host.innerHTML = '<div class="muted">Checking APG weight limits...</div>';
    try {
      const summary = await fetchApgCargoSummary(planId);
      if (selectedFlight !== f) return;
      f.apgCargoWeightSummary = summary;
      apgCargoWeightSummaryCache.set(String(planId), JSON.parse(JSON.stringify(summary)));
      renderDetailWeightBalanceSummary(f, summary);
    } catch (err) {
      if (selectedFlight !== f) return;
      host.innerHTML = `<div class="muted">Unable to check W&B right now: ${escapeHtml(err.message || String(err))}</div>`;
    }
  }

  async function populateCargoWeightsSummary(f) {
    if (!cargoWeightsSummary || !f) return;
    if (!getApgPlanId(f.apg_plan_id)) {
      renderCargoWeightsSummary(f);
      return;
    }
    if (f.apgCargoWeightSummary) {
      renderCargoWeightsSummary(f);
      return;
    }
    f.apgCargoSummaryLoading = true;
    renderCargoWeightsSummary(f);
    try {
      const summary = await fetchApgCargoSummary(getApgPlanId(f.apg_plan_id));
      if (selectedFlight !== f) return;
      f.apgCargoWeightSummary = summary;
      apgCargoWeightSummaryCache.set(String(getApgPlanId(f.apg_plan_id)), JSON.parse(JSON.stringify(summary)));
    } catch (err) {
      if (selectedFlight !== f) return;
      cargoWeightsSummary.innerHTML = `<div class="muted">Failed to load APG weight summary: ${escapeHtml(err.message || String(err))}</div>`;
      return;
    } finally {
      f.apgCargoSummaryLoading = false;
    }
    if (selectedFlight === f) {
      renderCargoWeightsSummary(f);
      // The trim bar lives beside the aircraft map, so repaint the editor
      // once APG's loaded-trim summary arrives.
      if (cargoDialog?.open && f.apgCargoStationsLoaded) renderCargoEditor(f);
    }
  }

  async function openCargoDialog(testMode = false) {
    const f = selectedFlight;
    if (!f || !cargoDialog) return;
    if (cargoSaveStatus) cargoSaveStatus.textContent = "";
    f.cargoTestMode = testMode;
    const planId = getApgPlanId(f.apg_plan_id);
    cargoTitle.textContent = `${testMode ? "Cargo (Test)" : "Cargo"} - ${flightCode(f)} ${f.dep || ""}-${f.ades || ""}${planId ? ` - APG ${planId}` : ""}`;
    renderCargoWeightsSummary(f);
    if (f.apgCargoStationsLoaded) {
      renderCargoEditor(f);
    } else if (cargoEditor) {
      cargoEditor.innerHTML = '<div class="muted">Loading APG cargo stations and cargo allocation...</div>';
    }
    cargoDialog.showModal();
    await populateFreightAllocation(f).catch((err) => { console.warn(err); });
    await Promise.allSettled([populateCargoWeightsSummary(f), populateCargoEditor(f)]);
  }

  function setCargoDialogFullscreen(maximised) {
    if (!cargoDialog) return;
    cargoDialog.classList.toggle("is-maximised", maximised);
    if (btnCargoFullscreen) {
      btnCargoFullscreen.textContent = maximised ? "Minimise" : "Maximise";
      btnCargoFullscreen.setAttribute("aria-pressed", String(maximised));
    }
  }

  async function openCargoTestDialog() {
    return openCargoDialog(true);
  }

  async function refreshCargoDialog() {
    const f = selectedFlight;
    if (!f || !cargoDialog?.open) return;
    const planId = getApgPlanId(f.apg_plan_id);
    if (planId) {
      apgCargoWeightSummaryCache.delete(String(planId));
      f.apgCargoWeightSummary = null;
    }
    await loadData({ showSpinner: false });
    const refreshed = findSelectedFlight();
    if (!refreshed) throw new Error("Selected flight is no longer available.");
    selectedFlight = refreshed;
    const refreshedPlanId = getApgPlanId(refreshed.apg_plan_id);
    cargoTitle.textContent = `Cargo - ${flightCode(refreshed)} ${refreshed.dep || ""}-${refreshed.ades || ""}${refreshedPlanId ? ` - APG ${refreshedPlanId}` : ""}`;
    renderCargoWeightsSummary(refreshed);
    renderCargoEditor(refreshed);
    await Promise.allSettled([populateCargoWeightsSummary(refreshed), populateCargoEditor(refreshed)]);
  }

  async function saveCargoDialog() {
    const f = selectedFlight;
    if (!f || !cargoDialog?.open) return;
    if (cargoSaveStatus) cargoSaveStatus.textContent = "Saving…";
    try {
      await persistCargoAllocation(f);
      cacheCargoAllocationsForFlight(f);
      if (cargoSaveStatus) cargoSaveStatus.textContent = "Saved";
    } catch (err) {
      if (cargoSaveStatus) cargoSaveStatus.textContent = "Not saved";
      throw err;
    }
  }

  function updateEnvisionEnvPill(env) {
    if (!envisionEnvPill || !env) return;
    const key = String(env.key || "base").toLowerCase();
    envisionEnvPill.classList.remove("envision-env-base", "envision-env-test", "envision-env-prod");
    envisionEnvPill.classList.add(`envision-env-${key}`);
    envisionEnvPill.textContent = `Envision: ${env.name || key.toUpperCase()}${env.host ? ` - ${env.host}` : ""}`;
  }

  async function setEnvisionEnvironment(envKey) {
    if (!envisionEnvironmentUrl) return null;
    const resp = await fetch(envisionEnvironmentUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ environment: envKey }),
    });
    const data = await resp.json();
    if (!resp.ok || !data.ok) throw new Error(data.error || `Environment switch failed (${resp.status})`);
    activeEnvisionEnv = String(data.environment?.key || envKey || "base").toLowerCase();
    sessionStorage.setItem(ENV_STORAGE_KEY, activeEnvisionEnv);
    updateEnvisionEnvPill(data.environment);
    return data.environment || null;
  }

  function chooseEnvisionEnvironment() {
    return new Promise((resolve) => {
      if (!envPickerDialog || typeof envPickerDialog.showModal !== "function") {
        resolve(activeEnvisionEnv || "base");
        return;
      }

      const finish = (choice) => {
        if (envBaseBtn) envBaseBtn.removeEventListener("click", onBase);
        if (envTestBtn) envTestBtn.removeEventListener("click", onTest);
        if (envPickerDialog.open) envPickerDialog.close();
        resolve(choice);
      };
      const onBase = () => finish("base");
      const onTest = () => finish("test");

      if (envBaseBtn) envBaseBtn.addEventListener("click", onBase);
      if (envTestBtn) envTestBtn.addEventListener("click", onTest);
      envPickerDialog.showModal();
    });
  }

  async function ensureEnvisionEnvironment() {
    // Standard users always use the server's live/default environment.  They
    // must not POST an environment change simply by opening a workspace.
    if (!canSwitchEnvisionEnvironment) {
      activeEnvisionEnv = "base";
      sessionStorage.removeItem(ENV_STORAGE_KEY);
      return;
    }

    if (isBriefingView) {
      // AC Crew Brief is deliberately live-only.  Do not reuse a test choice
      // left in browser storage by the operational Gantt.
      activeEnvisionEnv = "base";
      sessionStorage.setItem(ENV_STORAGE_KEY, "base");
      await setEnvisionEnvironment("base");
      return;
    }

    // Each page load begins on live. An administrator can switch to test for
    // the current open page only.
    activeEnvisionEnv = "base";
    sessionStorage.removeItem(ENV_STORAGE_KEY);
    await setEnvisionEnvironment("base");
  }

  envSwitchBtn?.addEventListener("click", async () => {
    const choice = await chooseEnvisionEnvironment();
    if (!choice) return;
    await setEnvisionEnvironment(choice);
    await loadData();
  });

  async function fetchEnvisionCrew(envisionFlightId) {
    if (!envisionFlightId || !envisionCrewUrl) return null;
    try {
      const compact = isBriefingView ? "&compact=1" : "";
      const resp = await fetch(`${envisionCrewUrl}?flight_id=${encodeURIComponent(envisionFlightId)}${compact}`, {
        headers: { Accept: "application/json" },
      });
      const data = await resp.json();
      if (!resp.ok || !data.ok) return null;
      return Array.isArray(data.crew) ? data.crew : [];
    } catch (err) {
      console.warn("Crew fetch failed", err);
      return null;
    }
  }

  async function setEnvisionPilotFlying(envisionFlightId, crewId) {
    if (!envisionCrewPfUrl) throw new Error("Pilot flying endpoint not configured.");
    const resp = await fetch(envisionCrewPfUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/json" },
      body: JSON.stringify({ flight_id: envisionFlightId, crew_id: crewId }),
    });
    const data = await resp.json();
    if (!resp.ok || !data.ok) throw new Error(data.error || `Pilot flying update failed (${resp.status})`);
    return Array.isArray(data.crew) ? data.crew : [];
  }

  function fmtDefectDate(value) {
    if (!value) return "-";
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return "-";
    return d.toLocaleString([], {
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
      timeZone: getActiveTimeZone(),
    });
  }

  function parseEnvisionUtcDate(value) {
    if (!value) return null;
    if (value instanceof Date) {
      return Number.isNaN(value.getTime()) ? null : value;
    }
    let s = String(value).trim();
    if (!s) return null;
    // Envision fields are UTC; when timezone suffix is missing, force UTC.
    if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d{1,7})?)?$/.test(s)) {
      s += "Z";
    }
    const d = new Date(s);
    return Number.isNaN(d.getTime()) ? null : d;
  }

  function fmtDateTimeInSelectedTz(value) {
    const d = parseEnvisionUtcDate(value);
    if (!d) return "-";
    return d.toLocaleString([], {
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
      timeZone: getActiveTimeZone(),
    });
  }

  function renderDefects(reg, regId, payload) {
    if (!defectsDialog || !defectsTitle || !defectsSummary || !defectsTbody) return;
    const defects = Array.isArray(payload?.defects) ? payload.defects : [];
    const openCount = Number(payload?.open_count || 0);
    const totalCount = Number(payload?.total_count || defects.length);

    defectsTitle.textContent = `Aircraft Defects - ${reg || "Unknown"}`;
    defectsSummary.textContent = `Registration ID: ${regId || "-"} | Open: ${openCount} | Total: ${totalCount}`;

    if (!defects.length) {
      defectsTbody.innerHTML = '<tr><td colspan="6" class="muted">No defects returned for this aircraft.</td></tr>';
      return;
    }

    defectsTbody.innerHTML = defects.map((d) => `
      <tr>
        <td>${escapeHtml(d.defectItemNo || d.defectSequenceNo || d.id || "-")}</td>
        <td>${escapeHtml(d.defectStatus || "-")}</td>
        <td>${escapeHtml(d.defect || "-")}</td>
        <td>${fmtDefectDate(d.openDate)}</td>
        <td>${fmtDefectDate(d.closeDate)}</td>
        <td>${escapeHtml(d.melReference || d.melCategory || d.melPriority || "-")}</td>
      </tr>
    `).join("");
  }

  async function openRegistrationDefects(reg, regId) {
    if (!defectsDialog || !envisionRegDefectsUrl) return;
    if (!regId) {
      alert("No Envision registration ID is available for this aircraft.");
      return;
    }

    const cacheKey = String(regId);
    let payload = regDefectsCache.get(cacheKey);
    if (!payload) {
      const resp = await fetch(`${envisionRegDefectsUrl}?registration_id=${encodeURIComponent(regId)}`, {
        headers: { Accept: "application/json" },
      });
      const data = await resp.json();
      if (!resp.ok || !data.ok) {
        throw new Error(data.error || `Defects fetch failed (${resp.status})`);
      }
      payload = data;
      regDefectsCache.set(cacheKey, data);
    }

    renderDefects(reg, regId, payload);
    defectsDialog.showModal();
  }

  function maintenanceMinute(item) {
    if (!item || typeof item !== "object") return null;
    const d = parseEnvisionUtcDate(
      item.plannedStartDate
      || item.actualStartDate
      || item.openDate
      || null,
    );
    return d ? minutesFromMidnight(d.toISOString()) : null;
  }

  function maintenanceTitle(item) {
    const workOrder = String(item.orderNo || item.workOrderNo || "").trim();
    const title = String(item.description || item.title || "Work Order").trim();
    const status = String(item.workOrderStatus || "").trim();
    const plannedStart = fmtDateTimeInSelectedTz(item.plannedStartDate);
    const plannedFinish = fmtDateTimeInSelectedTz(item.plannedFinishDate);
    const start = fmtDateTimeInSelectedTz(item.plannedStartDate || item.actualStartDate || item.openDate || null);
    const end = fmtDateTimeInSelectedTz(item.plannedFinishDate || item.actualFinishDate || item.closeDate || null);
    return [
      workOrder ? `WO ${workOrder}` : "",
      title,
      status,
      `Planned ${plannedStart} -> ${plannedFinish}`,
      `Window ${start} -> ${end}`,
    ]
      .filter(Boolean)
      .join(" | ");
  }

  function maintenanceRange(item) {
    if (!item || typeof item !== "object") return null;
    const startDate = parseEnvisionUtcDate(item.plannedStartDate || item.actualStartDate || item.openDate || null);
    const endDate = parseEnvisionUtcDate(item.plannedFinishDate || item.actualFinishDate || item.closeDate || null);
    let start = startDate ? minutesFromMidnight(startDate.toISOString()) : null;
    let end = endDate ? minutesFromMidnight(endDate.toISOString()) : null;
    if (start === null && end === null) return null;
    if (start === null && end !== null) start = end - 120;
    if (end === null && start !== null) end = start + 120;
    if (end !== null && start !== null && end <= start) end = start + 60;
    return { start, end };
  }

  function renderMaintenanceBars(track, topPx, items) {
    if (!showMaintenance || !track || !Array.isArray(items) || !items.length) return;
    const visibleItems = items
      .map((item) => ({ item, range: maintenanceRange(item) }))
      .filter((x) => x.range && rangeToPixels(x.range.start, x.range.end));
    const maxBars = Math.min(3, visibleItems.length);
    for (let i = 0; i < maxBars; i += 1) {
      const { item, range } = visibleItems[i];
      const px = rangeToPixels(range.start, range.end);
      if (!px) continue;
      const bar = document.createElement("div");
      bar.className = "maintenance-bar";
      bar.style.left = `${px.left}px`;
      bar.style.width = `${Math.max(18, px.width)}px`;
      bar.style.top = `${topPx + i * 22}px`;
      bar.title = maintenanceTitle(item);
      const title = String(item.description || item.title || "Work Order").trim();
      const wo = String(item.orderNo || item.workOrderNo || "").trim();
      bar.textContent = wo ? `${title} (${wo})` : title;
      track.appendChild(bar);
    }
    if (visibleItems.length > maxBars) {
      const more = document.createElement("div");
      more.className = "maintenance-more";
      more.style.top = `${topPx + maxBars * 22}px`;
      more.textContent = `+${visibleItems.length - maxBars} more maintenance item(s)`;
      more.title = visibleItems.slice(maxBars).map((x) => maintenanceTitle(x.item)).join("\n");
      track.appendChild(more);
    }
  }

  async function fetchRegistrationMaintenance(regId) {
    const key = String(regId || "");
    if (!key || !envisionRegMaintenanceUrl) return [];
    if (regMaintenanceCache.has(key)) return regMaintenanceCache.get(key) || [];
    const resp = await fetch(`${envisionRegMaintenanceUrl}?registration_id=${encodeURIComponent(key)}`, {
      headers: { Accept: "application/json" },
    });
    const js = await resp.json();
    if (!resp.ok || !js.ok) throw new Error(js.error || `Maintenance request failed (${resp.status})`);
    const items = Array.isArray(js.maintenance) ? js.maintenance : [];
    regMaintenanceCache.set(key, items);
    return items;
  }

  async function preloadRegistrationMaintenance() {
    if (!envisionRegMaintenanceUrl) return;
    const catalog = await fetchRegistrationCatalog();
    const ids = Array.from(new Set([
      ...flights
        .map((f) => Number(f.registration_id || 0))
        .filter((id) => Number.isFinite(id) && id > 0),
      ...catalog
        .map((c) => Number(c.regId || 0))
        .filter((id) => Number.isFinite(id) && id > 0),
    ]));
    const missing = ids.filter((id) => !regMaintenanceCache.has(String(id)));
    if (!missing.length) return;
    await Promise.all(missing.map(async (regId) => {
      try {
        await fetchRegistrationMaintenance(regId);
      } catch (_err) {
        regMaintenanceCache.set(String(regId), []);
      }
    }));
    if (showMaintenance) renderRows();
  }

  function renderCrewInDetail(f, crew) {
    const host = detailList.querySelector("#detailCrewBody");
    if (!host) return;
    if (!Array.isArray(crew) || !crew.length) {
      host.innerHTML = '<div class="muted">No operating crew found in Envision.</div>';
      return;
    }
    const pfGroup = `pf-${escapeHtml(String(f.envision_flight_id || ""))}`;
    host.innerHTML = crew.map((c) => {
      const role = escapeHtml(c.position || c.role || c.crewPosition || "Crew");
      const name = escapeHtml(c.name || c.fullName || c.employeeName || "-");
      const empNo = c.employee_no ? `<div class="crew-meta-line">EMP ${escapeHtml(String(c.employee_no))}</div>` : "";
      const pfControl = c.is_pilot
        ? `
          <label class="crew-pf-toggle ${c.is_pilot_flying ? "is-selected" : ""}">
            <input type="radio" name="${pfGroup}" data-pf-crew-id="${escapeHtml(String(c.id || ""))}" ${c.is_pilot_flying ? "checked" : ""}>
            <span>Pilot flying</span>
          </label>
        `
        : `<div class="crew-meta-line">Cabin crew</div>`;
      return `
        <div class="crew-card ${c.is_pilot ? "is-pilot" : ""}">
          <div class="crew-card-main">
            <div>
              <div class="crew-role">${role}</div>
              <div class="crew-name">${name}</div>
              ${empNo}
            </div>
            <div class="crew-actions">${pfControl}</div>
          </div>
        </div>
      `;
    }).join("");

    host.querySelectorAll("input[data-pf-crew-id]").forEach((input) => {
      input.addEventListener("change", async () => {
        if (!input.checked) return;
        const crewId = Number(input.getAttribute("data-pf-crew-id") || 0);
        if (!crewId || !f?.envision_flight_id) return;
        const previousCrew = Array.isArray(f.crew) ? JSON.parse(JSON.stringify(f.crew)) : [];
        host.querySelectorAll("input[data-pf-crew-id]").forEach((el) => { el.disabled = true; });
        try {
          const updatedCrew = await setEnvisionPilotFlying(f.envision_flight_id, crewId);
          f.crewLoaded = true;
          f.crew = updatedCrew;
          renderCrewInDetail(f, updatedCrew);
          showApgStatusModal("Pilot Flying Updated", ["Envision pilot flying selection saved for this sector."]);
        } catch (err) {
          f.crew = previousCrew;
          renderCrewInDetail(f, previousCrew);
          showApgStatusModal("Pilot Flying Update Failed", [err.message || "Unable to save pilot flying selection."]);
        }
      });
    });
  }

  async function populateDetailCrew(f) {
    const host = detailList.querySelector("#detailCrewBody");
    if (!host) return;
    if (!f || !f.envision_flight_id) {
      host.innerHTML = '<div class="muted">No Envision flight ID linked - crew not available.</div>';
      return;
    }
    if (f.crewLoaded) {
      renderCrewInDetail(f, f.crew || []);
      return;
    }
    host.innerHTML = '<div class="muted">Loading crew from Envision...</div>';
    const crew = await fetchEnvisionCrew(f.envision_flight_id);
    if (String(selectedId) !== String(f.envision_flight_id)) return;
    if (crew === null) {
      host.innerHTML = '<div class="muted">Unable to load crew right now.</div>';
      return;
    }
    f.crewLoaded = true;
    f.crew = crew;
    renderCrewInDetail(f, f.crew);
  }

  function setDetail(f) {
    selectedFlight = f || null;
    detailCard?.classList.toggle("has-flight", !!f);
    document.querySelector(".layout")?.classList.toggle("has-detail", !!f);
    if (!f) {
      detailMuted.style.display = "";
      detailList.innerHTML = "";
      setActionsEnabled(false);
      if (btnCharterManifest) btnCharterManifest.hidden = true;
      return;
    }
    detailMuted.style.display = "none";
    setActionsEnabled(true);
    if (btnCharterManifest) {
      const charter = canUseCharterManifest(f);
      btnCharterManifest.hidden = !charter;
      btnCharterManifest.disabled = !charter;
    }
    if (isCabinCrewRestricted) {
      detailList.innerHTML = '<p class="muted">Choose Passenger List or Preview Manifest for this flight.</p>';
      return;
    }
    const pax = Array.isArray(f.pax_list) ? f.pax_list : [];
    const booked = pax.filter((p) => classifyPaxStatus(p) === "BOOKED").length;
    const checked = pax.filter((p) => classifyPaxStatus(p) === "CHECKED").length;
    const boarded = pax.filter((p) => classifyPaxStatus(p) === "BOARDED").length;
    const flown = pax.filter((p) => classifyPaxStatus(p) === "FLOWN").length;
    const total = pax.length || Number(f.pax_count || 0);
    const pt = paxTypeBreakdown(pax);
    const delays = normalizeDelays(f.delays);
    const delayRowsHtml = delays.length
      ? delays.map((d, idx) => `
          <div class="delay-row">
            <span class="delay-row-code">${escapeHtml(d.code || `#${idx + 1}`)}</span>
            <span class="delay-row-mins">${Number.isFinite(d.mins) ? `${d.mins}m` : "-"}</span>
            <span class="delay-row-remark">${escapeHtml(d.remarks || "No remark")}</span>
          </div>
        `).join("")
      : '<div class="muted">No delay remarks available.</div>';
    const defectCount = Number.isFinite(Number(f.defect_count)) ? Number(f.defect_count) : 0;
    const defectTotal = Number.isFinite(Number(f.defect_total)) ? Number(f.defect_total) : defectCount;

    const apgPlanId = getApgPlanId(f.apg_plan_id);
    const planStatusLoading = '<span class="fp-status-loading" role="status"><span class="fp-status-spinner" aria-hidden="true"></span>Loading</span>';
    const apgLinkedHtml = f.apg_presence_pending
      ? '<span title="Checking APG for this flight">Checking APG?</span>'
      : apgPlanId
      ? `<a class="apg-route-link" href="${apgRouteUrl(f, apgPlanId)}" target="_blank" rel="noopener noreferrer" title="Open APG route ${apgPlanId}">APG Linked</a>`
      : `<span title="No APG plan">No APG</span>${canManualLink && f.envision_flight_id ? ` <button class="detail-manual-link" type="button" data-manual-apg-link="${escapeHtml(String(f.envision_flight_id))}">Manual link</button>` : ""}`;
    const dcsLinked = Boolean(f.dcs_linked);
    const dcsLinkedHtml = dcsLinked
      ? "DCS Linked"
      : `No DCS${canManualLink && f.envision_flight_id ? ` <button class="detail-manual-link" type="button" data-manual-dcs-link="${escapeHtml(String(f.envision_flight_id))}">Manual link</button>` : ""}`;

    detailList.innerHTML = `
      <div class="detail-grid">
        <div class="detail-card">
          <div class="card-title">Flight</div>
          <div class="card-main">${flightCode(f)}</div>
          <div class="card-sub">${f.dep || ""} -> ${f.ades || ""} | ${f.reg || "-"}</div>
          <div class="kv"><span>Type</span><strong>${f.service_type || f.flight_type || "-"}</strong></div>
          <div class="kv"><span>Status</span><strong>${f.flight_status || "-"}</strong></div>
          <div class="kv"><span>FP Status</span><strong>${apgPlanId && f.envision_flight_id ? `<button class="detail-manual-link" type="button" data-flight-plan-history>${planStatusLoading}</button>` : (f.apg_presence_pending ? planStatusLoading : "No plan")}</strong></div>
          <div class="kv"><span>Defects</span><strong title="Open defects ${defectCount}, total records ${defectTotal}">${defectCount} open</strong></div>
          <div class="kv">
            <span>Links</span>
            <strong>
              <span title="DCS ${dcsLinked ? "linked" : "not linked"}">${dcsLinkedHtml}</span>
              |
              ${apgLinkedHtml}
            </strong>
          </div>
        </div>

        <div class="detail-card">
          <div class="card-title">Times</div>
          <div class="kv"><span>STD/STA</span><strong>${fmtTime(f.std_sched_nz)} / ${fmtTime(f.sta_sched_nz)}</strong></div>
          <div class="kv"><span>ETD/ETA</span><strong>${fmtTime(f.std_nz)} / ${fmtTime(f.sta_nz)}</strong></div>
          ${f.dep_actual_nz || f.arr_actual_nz ? `<div class="kv"><span>ATD/ATA</span><strong>${fmtTime(f.dep_actual_nz)} / ${fmtTime(f.arr_actual_nz)}</strong></div>` : ""}
          <div class="card-sub" style="margin-top:8px;">Delays</div>
          <div class="delay-detail-list">${delayRowsHtml}</div>
        </div>

        <div class="detail-card">
          <div class="card-title">Passengers</div>
          <div class="kv"><span>Booked</span><strong>${booked}</strong></div>
          <div class="kv"><span>Checked-in</span><strong>${checked}</strong></div>
          <div class="kv"><span>Boarded</span><strong>${boarded}</strong></div>
          <div class="kv"><span>Flown</span><strong>${flown}</strong></div>
          <div class="kv"><span>Total</span><strong>${total}</strong></div>
          <div class="kv"><span>DCS baggage</span><strong>${Number(f.bags_kg || 0).toFixed(1)} kg</strong></div>
          <div class="card-sub">AD ${pt.ad} / CHD ${pt.chd} / INF ${pt.inf}</div>
          <div class="wb-inline-shell">
            <div class="card-sub">Weight & Balance</div>
            <div id="detailWeightBalanceBody" class="detail-weight-balance-body">
              <div class="muted">Checking APG weight limits...</div>
            </div>
          </div>
        </div>

        <div class="detail-card">
          <div class="card-title">Crew</div>
          <div id="detailCrewBody" class="detail-crew-body"></div>
        </div>
      </div>
    `;
    populateDetailCrew(f);
    populateDetailWeightBalance(f);
    detailList.querySelector("[data-manual-apg-link]")?.addEventListener("click", () => openManualApgLink(f));
    detailList.querySelector("[data-manual-dcs-link]")?.addEventListener("click", () => openManualDcsLink(f));
    detailList.querySelector("[data-flight-plan-history]")?.addEventListener("click", () => openFlightPlanHistory(f));
    if (apgPlanId && f.envision_flight_id) updateFlightPlanStatus(f);
  }

  const flightPlanSnapshots = new Map();
  function flightPlanSnapshot(f) {
    const id = getApgPlanId(f.apg_plan_id);
    const key = `${id}:${f.envision_flight_id}`;
    const cached = flightPlanSnapshots.get(key);
    if (cached && Date.now() - cached.time < 30000) return cached.promise;
    const url = apgHistoryUrlTemplate.replace("/0/", `/${id}/`).replace("__FLIGHT__", encodeURIComponent(String(f.envision_flight_id)));
    const promise = fetch(url, { headers: { Accept: "application/json" } }).then(async (response) => {
      if (!response.ok) throw new Error(`Request failed (${response.status}).`);
      const data = await response.json();
      if (!data.ok) throw new Error(data.error || "Unable to load flight plan history.");
      return data;
    }).catch((error) => { flightPlanSnapshots.delete(key); throw error; });
    flightPlanSnapshots.set(key, { time: Date.now(), promise });
    return promise;
  }

  function flightPlanStatus(plan) {
    const delay = plan.delay;
    if (delay === true || (delay !== null && delay !== "" && Number.isFinite(Number(delay)) && Number(delay) > 0)) return "Delayed";
    const status = String(plan.status || "").toLowerCase();
    return ({ draft: "Draft", active: "Active", historic: "Historic", closed: "Closed" })[status] || "Unknown";
  }

  function flightPlanDisplayStatus(plan, submission) {
    const status = flightPlanStatus(plan);
    if (!submission) return status;
    const target = Date.parse(submission.target_eobt || "");
    const eobt = Date.parse(plan.eobt || "");
    const reflected = Number.isFinite(target) && Number.isFinite(eobt) && target === eobt;
    if (submission.state === "verified" && reflected) return `${status} · Delayed`;
    if (submission.state !== "verified") return `${status} · ${reflected ? "Delay review required" : "Delay pending review"}`;
    return status;
  }

  async function updateFlightPlanStatus(f) {
    if (!apgHistoryUrlTemplate) return;
    try {
      const data = await flightPlanSnapshot(f);
      if (String(selectedFlight?.envision_flight_id) !== String(f.envision_flight_id) || getApgPlanId(selectedFlight?.apg_plan_id) !== getApgPlanId(f.apg_plan_id)) return;
      const button = detailList.querySelector("[data-flight-plan-history]");
      if (button) button.textContent = flightPlanDisplayStatus(data.plan || {}, data.delay_submission);
    } catch (_err) {
      if (String(selectedFlight?.envision_flight_id) !== String(f.envision_flight_id) || getApgPlanId(selectedFlight?.apg_plan_id) !== getApgPlanId(f.apg_plan_id)) return;
      const button = detailList.querySelector("[data-flight-plan-history]");
      if (button) button.textContent = "Unavailable";
    }
  }

  async function openFlightPlanHistory(f) {
    if (!flightPlanHistoryDialog || !flightPlanHistoryBody || !apgHistoryUrlTemplate) return;
    const id = getApgPlanId(f.apg_plan_id);
    if (!id || !f.envision_flight_id) return;
    flightPlanHistoryBody.textContent = "Loading flight plan and sync history…";
    flightPlanHistoryDialog.showModal();
    try {
      const data = await flightPlanSnapshot(f);
      const plan = data.plan || {};
      const status = flightPlanStatus(plan);
      const dateTime = (value) => {
        if (!value) return "Not available";
        const parsed = new Date(value);
        return Number.isNaN(parsed.getTime()) ? String(value) : parsed.toLocaleString("en-NZ", { timeZone: "Pacific/Auckland", dateStyle: "medium", timeStyle: "short" }) + " NZ";
      };
      const events = Array.isArray(data.events) ? data.events : [];
      const submission = data.delay_submission;
      flightPlanHistoryBody.innerHTML = `<div class="kv"><span>APG status</span><strong>${escapeHtml(status)}</strong></div>
        <div class="kv"><span>APG stage</span><strong>${escapeHtml(String(plan.stage || "Not available"))}</strong></div>
        <div class="kv"><span>APG EOBT</span><strong>${escapeHtml(dateTime(plan.eobt))}</strong></div>
        <div class="kv"><span>APG delay</span><strong>${escapeHtml(plan.delay == null ? "Not reported" : String(plan.delay))}</strong></div>
        ${submission ? `<div class="kv"><span>Delay submission</span><strong>${escapeHtml(submission.state === "verified" ? "Acknowledged and EOBT verified" : "Review required")}</strong></div><div class="kv"><span>Requested EOBT</span><strong>${escapeHtml(dateTime(submission.target_eobt))}</strong></div>` : ""}
        ${submission && submission.state !== "verified" ? '<p class="muted">APG shows the plan status separately from the delay message. Check the message outcome in APG before treating it as accepted.</p>' : ""}
        <h4>Sync history</h4><p class="muted">These are integration events, including failed attempts. APG's full message history is not available here.</p>
        ${events.length ? events.map((event) => `<div class="detail-card"><strong>${escapeHtml(String(event.result || "Event"))}</strong> · ${escapeHtml(dateTime(event.time))}<p>${escapeHtml(String(event.reason || "No details"))}</p>${event.warnings ? `<p>${escapeHtml(String(event.warnings))}</p>` : ""}</div>`).join("") : '<p class="muted">No sync history recorded for this flight.</p>'}`;
    } catch (err) {
      flightPlanHistoryBody.textContent = err.message || "Unable to load flight plan history.";
    }
  }

  function manualApgLinkUrl(f) {
    return manualApgLinkUrlTemplate.replace("__FLIGHT__", encodeURIComponent(String(f?.envision_flight_id || "")));
  }

  function manualDcsLinkUrl(f, values = {}) {
    const defaultFlight = f?.designator && f?.flight_number ? `${f.designator}${f.flight_number}` : (f?.flight || "");
    const fullFlight = String(values.flight || defaultFlight).replace(/\s+/g, "").toUpperCase();
    const match = fullFlight.match(/^([A-Z0-9]{2})(\d+)$/);
    const params = new URLSearchParams({ dep: String(values.dep || f?.dep || "").toUpperCase(), date: String(values.date || dayInput?.value || app.dataset.day || ""), designator: match?.[1] || "", flight_number: match?.[2] || "" });
    return `${manualDcsLinkUrlTemplate.replace("__FLIGHT__", encodeURIComponent(String(f?.envision_flight_id || "")))}?${params}`;
  }

  async function openManualDcsLink(f) {
    if (!manualApgLinkDialog || !manualDcsLinkUrlTemplate || !f?.envision_flight_id) return;
    manualApgLinkTitle.textContent = `Manually Link ${flightCode(f)} to DCS`;
    manualApgLinkOptions.innerHTML = "";
    manualApgLinkSearch.hidden = true;
    manualDcsSearchFields.hidden = false;
    manualDcsLinkDate.value = String(dayInput?.value || app.dataset.day || "");
    manualDcsLinkFlight.value = `${f.designator || ""}${f.flight_number || f.flight || ""}`.replace(/\s+/g, "");
    manualDcsLinkDeparture.value = String(f.dep || "").toUpperCase();
    manualApgLinkDialog.showModal();
    const search = async () => {
      const values = { date: manualDcsLinkDate.value, flight: manualDcsLinkFlight.value, dep: manualDcsLinkDeparture.value };
      if (!/^([A-Z0-9]{2})(\d+)$/.test(String(values.flight || "").replace(/\s+/g, "").toUpperCase()) || !String(values.dep || "").trim() || !values.date) {
        manualApgLinkStatus.textContent = "Enter a date, flight number (e.g. L818), and departure airport.";
        return;
      }
      manualApgLinkStatus.textContent = "Loading DCS flights...";
      try {
      const response = await fetch(manualDcsLinkUrl(f, values));
      const data = await response.json();
      if (!response.ok || data.ok === false) throw new Error(data.error || "Unable to load DCS flights");
      const choices = Array.isArray(data.flights) ? data.flights : [];
      manualApgLinkOptions.innerHTML = choices.length ? choices.map((item) => `<button type="button" class="manual-apg-link-option" data-dcs-index="${Number(item.index)}"><strong>${escapeHtml(item.flight)}</strong><span>${escapeHtml(`${item.origin} → ${item.destination}`)}</span><small>${Number(item.passengers)} passenger${Number(item.passengers) === 1 ? "" : "s"}</small></button>`).join("") : `<div class="muted">No DCS flights were returned for this flight number, departure station, and date.</div>`;
      manualApgLinkOptions.querySelectorAll("[data-dcs-index]").forEach((button) => button.addEventListener("click", async () => {
        button.disabled = true;
        manualApgLinkStatus.textContent = "Saving link...";
        try {
          const save = await fetch(manualDcsLinkUrl(f, values), { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ index: Number(button.dataset.dcsIndex) }) });
          const result = await save.json();
          if (!save.ok || result.ok === false) throw new Error(result.error || "Unable to save manual DCS link");
          manualApgLinkDialog.close();
          await loadData({ showSpinner: false });
        } catch (err) { manualApgLinkStatus.textContent = err.message || String(err); button.disabled = false; }
      }));
      manualApgLinkStatus.textContent = `${choices.length} DCS flight${choices.length === 1 ? "" : "s"} available.`;
      } catch (err) { manualApgLinkStatus.textContent = err.message || String(err); }
    };
    manualDcsLinkSearchBtn.onclick = search;
    manualApgLinkStatus.textContent = "Enter the DCS flight details, then search.";
  }

  async function openManualApgLink(f) {
    if (!manualApgLinkDialog || !manualApgLinkUrlTemplate || !f?.envision_flight_id) return;
    manualApgLinkTitle.textContent = `Manually Link ${flightCode(f)} to APG`;
    manualApgLinkOptions.innerHTML = "";
    manualApgLinkSearch.value = "";
    manualApgLinkSearch.hidden = false;
    manualDcsSearchFields.hidden = true;
    manualApgLinkStatus.textContent = "Loading APG flights...";
    manualApgLinkDialog.showModal();
    try {
      const response = await fetch(manualApgLinkUrl(f));
      const data = await response.json();
      if (!response.ok || data.ok === false) throw new Error(data.error || "Unable to load APG flights");
      const plans = Array.isArray(data.plans) ? data.plans : [];
      const render = () => {
        const term = String(manualApgLinkSearch.value || "").trim().toUpperCase();
        const shown = plans.filter((plan) => !term || `${plan.id} ${plan.flight} ${plan.dep} ${plan.ades} ${plan.reg} ${plan.etd}`.toUpperCase().includes(term));
        manualApgLinkOptions.innerHTML = shown.length ? shown.map((plan) => `<button type="button" class="manual-apg-link-option" data-apg-plan-id="${Number(plan.id)}"><strong>${escapeHtml(plan.flight || "Flight")}</strong><span>${escapeHtml(`${plan.dep || "---"} → ${plan.ades || "---"}`)}</span><small>APG ${Number(plan.id)}${plan.reg ? ` · ${escapeHtml(plan.reg)}` : ""}${plan.etd ? ` · ${escapeHtml(plan.etd)}` : ""}</small></button>`).join("") : `<div class="muted">No APG flights match this search.</div>`;
        manualApgLinkOptions.querySelectorAll("[data-apg-plan-id]").forEach((button) => button.addEventListener("click", async () => {
          button.disabled = true;
          manualApgLinkStatus.textContent = "Saving link...";
          try {
            const save = await fetch(manualApgLinkUrl(f), { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ apg_plan_id: Number(button.dataset.apgPlanId) }) });
            const result = await save.json();
            if (!save.ok || result.ok === false) throw new Error(result.error || "Unable to save manual link");
            f.apg_plan_id = result.apg_plan_id;
            manualApgLinkDialog.close();
            setDetail(f);
            renderRows();
          } catch (err) { manualApgLinkStatus.textContent = err.message || String(err); button.disabled = false; }
        }));
      };
      manualApgLinkSearch.oninput = render;
      render();
      manualApgLinkStatus.textContent = `${plans.length} APG flights available.`;
    } catch (err) { manualApgLinkStatus.textContent = err.message || String(err); }
  }

  function renderFlightGroup(track, cfg) {
    const {
      f,
      groupLeft,
      groupWidth,
      barLeft,
      barWidth,
      schedLeft,
      schedWidth,
      laneTop,
      showDep,
      showArr,
      isSelected,
      isCancelled,
    } = cfg;

    const group = document.createElement("div");
    group.className = "flight-group";
    group.style.left = `${groupLeft}px`;
    group.style.width = `${groupWidth}px`;
    group.style.top = `${laneTop}px`;
    group.addEventListener("click", () => {
      selectedId = f.envision_flight_id;
      setDetail(f);
      renderRows();
    });
    group.addEventListener("dblclick", (ev) => {
      if (!canModifyFlights) return;
      ev.preventDefault();
      ev.stopPropagation();
      openModifyLegDialog(f);
    });

    const routeLayer = document.createElement("div");
    routeLayer.className = "flight-route-layer";
    if (showDep) {
      const depEl = document.createElement("span");
      depEl.className = "flight-route-tag dep";
      depEl.textContent = (f.dep || "").toUpperCase();
      routeLayer.appendChild(depEl);
    }
    if (showArr) {
      const arrEl = document.createElement("span");
      arrEl.className = "flight-route-tag arr";
      arrEl.textContent = (f.ades || "").toUpperCase();
      routeLayer.appendChild(arrEl);
    }
    group.appendChild(routeLayer);

    if (schedLeft !== null) {
      const schedBar = document.createElement("div");
      schedBar.className = "flight-stdsta-bar";
      schedBar.style.left = `${schedLeft - groupLeft}px`;
      schedBar.style.width = `${schedWidth}px`;
      group.appendChild(schedBar);
    }

    const bar = document.createElement("div");
    bar.className = "bar flight-main-bar";
    if (!f.apg_presence_pending && !getApgPlanId(f.apg_plan_id) && !isCancelled) bar.classList.add("apg-missing");
    if (isSelected) bar.classList.add("selected");
    bar.style.left = `${barLeft - groupLeft}px`;
    bar.style.width = `${barWidth}px`;
    bar.style.background = isCancelled ? "#d73a49" : barColor(f.flight_status);
    bar.textContent = flightCode(f);
    const mainStartIso = flightMainStartIso(f);
    const mainEndIso = flightMainEndIso(f);
    bar.title = isCancelled
      ? `Cancelled | ${fmtTime(f.std_nz)} ${f.dep || ""}-${f.ades || ""}`
      : `${fmtTime(mainStartIso)}-${fmtTime(mainEndIso)} ${f.dep || ""}-${f.ades || ""} | ${f.flight_status || "Unknown"} | Pax ${f.pax_count || 0}`;
    group.appendChild(bar);

    track.appendChild(group);
  }
  function renderRows() {
    rowsEl.innerHTML = "";
    const sorted = [...getVisibleFlights()].sort((a, b) => {
      const am = flightStartMinutes(a) ?? 9999;
      const bm = flightStartMinutes(b) ?? 9999;
      return am - bm;
    });

    const grouped = new Map();
    const cancelledFlights = [];
    for (const f of sorted) {
      if (isCancelledFlight(f)) {
        cancelledFlights.push(f);
        continue;
      }
      const regKey = (f.reg || "Unknown").trim() || "Unknown";
      if (!grouped.has(regKey)) grouped.set(regKey, []);
      grouped.get(regKey).push(f);
    }

    const rowsByReg = Array.from(grouped.entries()).map(([reg, regFlights]) => {
      const regId = Number(regFlights.find((rf) => rf.registration_id)?.registration_id || 0) || null;
      return { reg, regId, regFlights, maintenanceOnly: false };
    });

    if (showMaintenance && Array.isArray(registrationCatalogCache)) {
      const existing = new Set(rowsByReg.map((r) => String(r.reg || "").toUpperCase()));
      for (const c of registrationCatalogCache) {
        const key = String(c.reg || "").toUpperCase();
        if (!key || existing.has(key)) continue;
        const maint = regMaintenanceCache.get(String(c.regId)) || [];
        if (!Array.isArray(maint) || !maint.length) continue;
        rowsByReg.push({
          reg: c.reg,
          regId: c.regId,
          regFlights: [],
          maintenanceOnly: true,
        });
      }
    }

    rowsByReg.sort((a, b) => {
      const af = a.regFlights[0];
      const bf = b.regFlights[0];
      const am = af ? (flightStartMinutes(af) ?? 9999) : 9999;
      const bm = bf ? (flightStartMinutes(bf) ?? 9999) : 9999;
      if (am !== bm) return am - bm;
      return String(a.reg || "").localeCompare(String(b.reg || ""));
    });

    if (!rowsByReg.length) {
      rowsEl.innerHTML = `<div class="row"><div class="row-label"><div class="meta">${selectedLocationFilter ? `No flights found for ${escapeHtml(selectedLocationFilter)}.` : "No flights or maintenance found for selected date."}</div></div><div class="track"></div></div>`;
      return;
    }

    const timelinePx = Math.max(1, (windowEndMin - windowStartMin) * pxPerMinute);
    for (const rowData of rowsByReg) {
      const reg = rowData.reg;
      const regFlights = Array.isArray(rowData.regFlights) ? rowData.regFlights : [];
      const row = document.createElement("div");
      row.className = "row";

      const label = document.createElement("div");
      label.className = "row-label";
      const regDefectsOpen = regFlights.reduce((maxCount, rf) => {
        const val = Number(rf.defect_count);
        return Number.isFinite(val) ? Math.max(maxCount, val) : maxCount;
      }, 0);
      const regDefectsTotal = regFlights.reduce((maxCount, rf) => {
        const val = Number(rf.defect_total);
        return Number.isFinite(val) ? Math.max(maxCount, val) : maxCount;
      }, regDefectsOpen);
      const regId = rowData.regId || regFlights.find((rf) => rf.registration_id)?.registration_id || "";
      const regMaint = showMaintenance && regId
        ? (regMaintenanceCache.get(String(regId)) || []).filter((m) => {
          const rng = maintenanceRange(m);
          return !!(rng && rangeToPixels(rng.start, rng.end));
        })
        : [];
      label.innerHTML = `
        <button class="reg-link" type="button" title="View defects for ${reg}">${reg}</button>
        <div class="meta">${regFlights.length} flight${regFlights.length === 1 ? "" : "s"}${rowData.maintenanceOnly ? " | Maintenance only" : ""}</div>
        <div class="meta" title="Open defects ${regDefectsOpen}, total records ${regDefectsTotal}">Defects: ${regDefectsOpen}</div>
        <div class="meta" title="Scheduled maintenance due today">Mx: ${regMaint.length}</div>
      `;
      const regLink = label.querySelector(".reg-link");
      if (regLink) {
        regLink.addEventListener("click", async () => {
          try {
            await openRegistrationDefects(reg, regId);
          } catch (err) {
            alert(err.message || "Unable to load defects.");
          }
        });
      }

      const track = document.createElement("div");
      track.className = "track";
      const packed = assignLanes(regFlights);
      const laneHeight = 58;
      const maintenanceRows = showMaintenance && regMaint.length ? Math.min(3, regMaint.length) + (regMaint.length > 3 ? 1 : 0) : 0;
      const maintenanceHeight = maintenanceRows ? (maintenanceRows * 22 + 8) : 0;
      const flightLanes = regFlights.length ? packed.laneCount : 0;
      const rowHeight = Math.max(52, 18 + flightLanes * laneHeight + maintenanceHeight);
      row.style.minHeight = `${rowHeight}px`;
      track.style.minHeight = `${rowHeight}px`;
      if (maintenanceRows) {
        const maintenanceTop = 12 + flightLanes * laneHeight;
        renderMaintenanceBars(track, maintenanceTop, regMaint);
      }

      for (let i = 0; i < packed.items.length; i += 1) {
        const laneItem = packed.items[i];
        const f = laneItem.f;
        const start = laneItem.start;
        const end = laneItem.end;
        if (start === null) continue;
        const lane = laneItem.lane;

        const schedStart = minutesFromMidnight(f.std_sched_nz);
        const schedEnd = minutesFromMidnight(f.sta_sched_nz);

        const rightMin = end !== null ? end : start + 45;
        const barRange = rangeToPixels(start, rightMin);
        if (!barRange) continue;
        const left = barRange.left;
        const width = Math.max(28, barRange.width);
        const laneTop = 12 + lane * laneHeight;
        let schedLeft = null;
        let schedWidth = null;
        if (schedStart !== null) {
          const schedRightMin = schedEnd !== null ? schedEnd : schedStart + 45;
          const schedRange = rangeToPixels(schedStart, schedRightMin);
          if (schedRange) {
            // Keep scheduled strip readable at low zoom using the same
            // minimum-visible logic as the main flight bar.
            const minVisibleWidth = Math.max(28, width);
            if (schedRange.width >= minVisibleWidth) {
              schedLeft = schedRange.left;
              schedWidth = schedRange.width;
            } else {
              // Preserve scheduled center while expanding to readable width.
              const schedMid = schedRange.left + (schedRange.width / 2);
              schedWidth = minVisibleWidth;
              schedLeft = schedMid - (schedWidth / 2);
              const maxLeft = Math.max(0, timelinePx - schedWidth);
              schedLeft = Math.max(0, Math.min(maxLeft, schedLeft));
            }
          }
        }

        const prev = i > 0 ? packed.items[i - 1].f : null;
        const dep = (f.dep || "").toUpperCase();
        const prevArr = (prev?.ades || "").toUpperCase();
        const prevEnd = prev ? flightEndMinutes(prev) : null;
        const prevGap = (prevEnd !== null && start !== null) ? (start - prevEnd) : null;
        // Always show destination for each sector.
        // Suppress origin only when it's the same station as previous destination
        // and turnaround gap is short (<= 3h), to avoid duplicated middle tags.
        const showDep = !prev || dep !== prevArr || (prevGap !== null && prevGap > 180);
        const showArr = true;

        const contentLeft = Math.min(left, schedLeft !== null ? schedLeft : left);
        const contentRight = Math.max(left + width, schedLeft !== null ? (schedLeft + schedWidth) : (left + width));
        let groupLeft = contentLeft - airportLabelPadPx;
        let groupRight = contentRight + airportLabelPadPx;
        if (groupRight - groupLeft < minAirportLabelSpanPx) {
          const mid = (groupLeft + groupRight) / 2;
          groupLeft = mid - minAirportLabelSpanPx / 2;
          groupRight = mid + minAirportLabelSpanPx / 2;
        }
        if (groupLeft < 0) {
          groupRight += -groupLeft;
          groupLeft = 0;
        }
        if (groupRight > timelinePx) {
          const over = groupRight - timelinePx;
          groupLeft = Math.max(0, groupLeft - over);
          groupRight = timelinePx;
        }
        renderFlightGroup(track, {
          f,
          groupLeft,
          groupWidth: Math.max(28, groupRight - groupLeft),
          barLeft: left,
          barWidth: width,
          schedLeft,
          schedWidth,
          laneTop,
          showDep,
          showArr,
          isSelected: String(f.envision_flight_id) === String(selectedId),
          isCancelled: false,
        });
      }

      row.appendChild(label);
      row.appendChild(track);
      rowsEl.appendChild(row);
    }

    if (cancelledFlights.length) {
      const row = document.createElement("div");
      row.className = "row";
      const label = document.createElement("div");
      label.className = "row-label";
      label.innerHTML = `
        <div class="fno">CANCELLED</div>
        <div class="meta">${cancelledFlights.length} flight${cancelledFlights.length === 1 ? "" : "s"}</div>
      `;
      const track = document.createElement("div");
      track.className = "track";
      const packedCancelled = assignLanes(cancelledFlights);
      const laneHeight = 58;
      const rowHeight = 18 + packedCancelled.laneCount * laneHeight;
      row.style.minHeight = `${rowHeight}px`;
      track.style.minHeight = `${rowHeight}px`;

      for (let i = 0; i < packedCancelled.items.length; i += 1) {
        const laneItem = packedCancelled.items[i];
        const f = laneItem.f;
        const start = laneItem.start;
        const end = laneItem.end;
        if (start === null) continue;
        const lane = laneItem.lane;
        const rightMin = end !== null ? end : start + 45;
        const barRange = rangeToPixels(start, rightMin);
        if (!barRange) continue;
        const left = barRange.left;
        const width = Math.max(28, barRange.width);
        const laneTop = 12 + lane * laneHeight;
        let groupLeft = left - airportLabelPadPx;
        let groupRight = left + width + airportLabelPadPx;
        if (groupRight - groupLeft < minAirportLabelSpanPx) {
          const mid = (groupLeft + groupRight) / 2;
          groupLeft = mid - minAirportLabelSpanPx / 2;
          groupRight = mid + minAirportLabelSpanPx / 2;
        }
        if (groupLeft < 0) {
          groupRight += -groupLeft;
          groupLeft = 0;
        }
        if (groupRight > timelinePx) {
          const over = groupRight - timelinePx;
          groupLeft = Math.max(0, groupLeft - over);
          groupRight = timelinePx;
        }
        renderFlightGroup(track, {
          f,
          groupLeft,
          groupWidth: Math.max(28, groupRight - groupLeft),
          barLeft: left,
          barWidth: width,
          schedLeft: null,
          schedWidth: null,
          laneTop,
          showDep: true,
          showArr: true,
          isSelected: String(f.envision_flight_id) === String(selectedId),
          isCancelled: true,
        });
      }

      row.appendChild(label);
      row.appendChild(track);
      rowsEl.appendChild(row);
    }
  }

  function updateStats() {
    if (!statFlights || !statPax || !statNoApg || !statBags) return;
    const visibleFlights = getVisibleFlights();
    statFlights.textContent = String(visibleFlights.length);
    statPax.textContent = String(visibleFlights.reduce((n, f) => n + Number(f.pax_count || 0), 0));
    statNoApg.textContent = visibleFlights.some((f) => f.apg_presence_pending) ? "?" : String(visibleFlights.reduce((n, f) => n + (getApgPlanId(f.apg_plan_id) ? 0 : 1), 0));
    statBags.textContent = String(Math.round(visibleFlights.reduce((n, f) => n + Number(f.bags_kg || 0), 0)));
  }

  function briefingPaxBreakdown(f) {
    const pax = Array.isArray(f.pax_list) ? f.pax_list : [];
    if (!pax.length && f.offline_counts) return { ...f.offline_counts };
    const checked = pax.filter((p) => classifyPaxStatus(p) === "CHECKED").length;
    const boarded = pax.filter((p) => classifyPaxStatus(p) === "BOARDED").length;
    const types = pax.length ? paxTypeBreakdown(pax) : null;
    return {
      checked,
      boarded,
      total: pax.length || Number(f.pax_count || 0),
      adults: types ? types.ad : Number(f.adt || 0),
      children: types ? types.chd : Number(f.chd || 0),
      infants: types ? types.inf : Number(f.inf || 0),
    };
  }

  function setCrewSearchLoading(isLoading) {
    if (crewSearchBtn) crewSearchBtn.disabled = !!isLoading;
    if (crewSearchBtnLabel) crewSearchBtnLabel.hidden = !!isLoading;
    if (crewSearchSpinner) crewSearchSpinner.hidden = !isLoading;
    if (crewSearchBtn) crewSearchBtn.setAttribute("aria-label", isLoading ? "Loading flights" : "Show my flights");
  }

  function addDaysIso(isoDate, days) {
    const d = new Date(`${isoDate}T12:00:00Z`);
    d.setUTCDate(d.getUTCDate() + days);
    return d.toISOString().slice(0, 10);
  }

  function briefingDateLabel(f) {
    const d = new Date(f.std_nz);
    if (Number.isNaN(d.getTime())) return String(f.std_nz || "").slice(0, 10);
    return new Intl.DateTimeFormat("en-NZ", {
      weekday: "long", day: "numeric", month: "long", year: "numeric", timeZone: "Pacific/Auckland",
    }).format(d);
  }

  function briefingStorageKey(crewCode = crewCodeInput?.value, day = dayInput?.value) {
    return `crew_briefing_summary_v1:${String(crewCode || "").trim().toUpperCase()}:${day || ""}`;
  }

  function selectedFlightStorageKey() {
    return `crew_briefing_selected:${String(crewCodeInput?.value || "").trim().toUpperCase()}:${dayInput?.value || ""}`;
  }

  function offlineFlightSummary(f) {
    const allowed = [
      "reg", "dep", "ades", "std_nz", "sta_nz", "std_sched_nz", "sta_sched_nz",
      "dep_actual_nz", "arr_actual_nz", "flight_number", "designator", "registration_id",
      "block_mins", "aircraft_type", "service_type", "flight_type", "flight_status", "adt",
      "chd", "inf", "pax_count", "bags_kg", "envision_flight_id", "apg_plan_id", "defect_count", "defect_total",
    ];
    const summary = {};
    allowed.forEach((key) => { summary[key] = f[key]; });
    summary.crewLoaded = true;
    summary.crew = (f.crew || []).filter((c) => c.is_operating !== false).map((c) => ({
      id: c.id, position: c.position, name: c.name, employee_no: c.employee_no,
      is_operating: c.is_operating, is_pilot: c.is_pilot, is_pilot_flying: c.is_pilot_flying,
    }));
    summary.offline_counts = briefingPaxBreakdown(f);
    summary.pax_list = [];
    summary.delays = [];
    summary.offline_summary = true;
    return summary;
  }

  function saveOfflineBriefing(items, crewCode) {
    try {
      localStorage.setItem(briefingStorageKey(crewCode), JSON.stringify({
        saved_at: new Date().toISOString(),
        flights: items.map(offlineFlightSummary),
      }));
    } catch (err) {
      console.warn("Unable to save offline briefing", err);
    }
  }

  function restoreOfflineBriefing() {
    try {
      const raw = localStorage.getItem(briefingStorageKey());
      if (!raw) return false;
      const cached = JSON.parse(raw);
      if (!Array.isArray(cached.flights)) return false;
      flights = cached.flights;
      flightDataReady = true;
      briefingOfflineMode = true;
      lastBriefingRefreshAt = cached.saved_at ? new Date(cached.saved_at) : null;
      renderBriefingFlights(flights, String(crewCodeInput?.value || "").trim().toUpperCase());
      if (crewSearchStatus) crewSearchStatus.textContent = "Showing the last saved briefing. Live actions are unavailable offline.";
      updateBriefingFreshness();
      return true;
    } catch (err) {
      console.warn("Unable to restore offline briefing", err);
      return false;
    }
  }

  function updateBriefingFreshness() {
    if (!isBriefingView || !freshnessText || !freshnessDot) return;
    freshnessDot.classList.remove("is-fresh", "is-stale", "is-offline", "is-loading");
    if (briefingOfflineMode) {
      freshnessDot.classList.add("is-offline");
      freshnessText.textContent = lastBriefingRefreshAt
        ? `Offline copy from ${lastBriefingRefreshAt.toLocaleTimeString("en-NZ", { hour: "2-digit", minute: "2-digit" })}`
        : "Offline copy";
      return;
    }
    if (!lastBriefingRefreshAt) {
      freshnessText.textContent = "Not updated";
      return;
    }
    const ageMs = Date.now() - lastBriefingRefreshAt.getTime();
    const isStale = ageMs > 5 * 60 * 1000;
    freshnessDot.classList.add(isStale ? "is-stale" : "is-fresh");
    const time = lastBriefingRefreshAt.toLocaleTimeString("en-NZ", { hour: "2-digit", minute: "2-digit" });
    freshnessText.textContent = isStale ? `Data may be stale · updated ${time}` : `Last updated at ${time}`;
  }

  function updateBriefingStickyHeader(items) {
    if (!briefingStickyHeader || !items.length) return;
    briefingStickyHeader.hidden = false;
    const startLabel = briefingDateLabel(items[0]);
    const endLabel = briefingDateLabel(items[items.length - 1]);
    if (briefingDateRange) briefingDateRange.textContent = startLabel === endLabel ? startLabel : `${startLabel} – ${endLabel}`;
    const now = Date.now();
    const next = items.find((f) => {
      const status = String(f.flight_status || "").toLowerCase();
      return new Date(f.std_nz).getTime() >= now && !status.includes("cancel") && !status.includes("complete");
    });
    if (briefingNextFlight) briefingNextFlight.textContent = next
      ? `Next: ${fmtTime(next.std_nz)} ${flightCode(next)} · ${next.dep || "-"}–${next.ades || "-"}`
      : "No upcoming flight in this briefing";
  }

  function startBriefingBackgroundRefresh() {
    if (briefingRefreshTimer) clearInterval(briefingRefreshTimer);
    if (briefingFreshnessTimer) clearInterval(briefingFreshnessTimer);
    briefingFreshnessTimer = setInterval(updateBriefingFreshness, 30000);
    briefingRefreshTimer = setInterval(() => {
      if (document.hidden || !navigator.onLine || !crewCodeInput?.value.trim()) return;
      loadData({ showSpinner: false, force: false, background: true }).catch(() => {});
    }, 120000);
  }

  function renderBriefingFlights(items, crewCode) {
    if (!briefingFlights) return;
    if (detailCard?.parentElement === briefingFlights || detailCard?.closest(".briefing-list-item")) {
      document.querySelector(".layout")?.appendChild(detailCard);
    }
    if (!items.length) {
      if (briefingStickyHeader) briefingStickyHeader.hidden = true;
      const period = Math.max(1, Math.min(7, Number(crewSearchDays?.value || 2)));
      briefingFlights.innerHTML = `<div class="briefing-empty"><strong>No flights found</strong><span>No sectors in this ${period}-day period include crew code ${escapeHtml(crewCode)}.</span></div>`;
      return;
    }
    updateBriefingStickyHeader(items);
    briefingFlights.innerHTML = items.map((f, index) => {
      const counts = briefingPaxBreakdown(f);
      const defectCount = Number.isFinite(Number(f.defect_count)) ? Number(f.defect_count) : 0;
      const apgPlanId = getApgPlanId(f.apg_plan_id);
      const apgPlanStatus = String(f.apg_plan_status || "").trim().toLowerCase();
      const apgPlanFiled = apgPlanStatus === "active" || apgPlanStatus.includes("filed");
      const apgPlanStatusLabel = !apgPlanId
        ? "No flight plan"
        : apgPlanFiled
          ? "Flight plan filed"
          : apgPlanStatus
            ? `Flight plan ${apgPlanStatus}`
            : "Flight plan status unavailable";
      const charterBriefUrl = String(f.charter_brief_url || "");
      const charterBriefVersion = Number(f.charter_brief_version || 0);
      const stdText = fmtTime(f.std_sched_nz || f.std_nz);
      const etdText = fmtTime(f.std_nz);
      const hasChangedEtd = Boolean(
        f.std_sched_nz && f.std_nz && stdText !== etdText
      );
      const crewMember = (f.crew || []).find((c) => String(c.employee_no || "").trim().toUpperCase() === crewCode);
      const operatingCrew = (f.crew || []).filter((c) => c.is_operating !== false);
      const crewOverview = operatingCrew.length
        ? operatingCrew.map((c) => {
          const empCode = String(c.employee_no || "").trim().toUpperCase();
          const isSearchedCrew = empCode === crewCode;
          return `
            <span class="briefing-crew-member ${isSearchedCrew ? "is-current" : ""}">
              <small>${escapeHtml(c.position || c.position_code || "Crew")}</small>
              <strong>${escapeHtml(c.name || "Crew member")}</strong>
              ${empCode ? `<em>EMP ${escapeHtml(empCode)}</em>` : ""}
            </span>`;
        }).join("")
        : '<span class="briefing-crew-empty">No operating crew returned.</span>';
      const dateKey = String(f.std_nz || "").slice(0, 10);
      const previousDateKey = index ? String(items[index - 1].std_nz || "").slice(0, 10) : "";
      const dateHeading = dateKey !== previousDateKey
        ? `<h2 class="briefing-day-heading">${escapeHtml(briefingDateLabel(f))}</h2>`
        : "";
      return `
        ${dateHeading}
        <article class="briefing-list-item" data-briefing-item-id="${escapeHtml(String(f.envision_flight_id || ""))}">
        <button class="briefing-flight-card" type="button" aria-expanded="false" data-briefing-flight-id="${escapeHtml(String(f.envision_flight_id || ""))}">
          <div class="briefing-card-header">
            <div class="briefing-schedule">
              <span class="briefing-departure-times">
                <small>STD</small>
                <strong class="${hasChangedEtd ? "briefing-scheduled-struck" : ""}">${stdText}</strong>
                ${hasChangedEtd ? `<small>ETD</small><strong class="briefing-time">${etdText}</strong>` : ""}
              </span>
              <span class="briefing-time briefing-arrival-time"><small>ETA</small>${fmtTime(f.sta_nz)}</span>
              <span class="briefing-flight-no">${escapeHtml(flightCode(f))}</span>
            </div>
            <div class="briefing-route">
              <span>${escapeHtml(f.dep || "-")}</span><span class="briefing-route-line" aria-hidden="true"></span><span>${escapeHtml(f.ades || "-")}</span>
            </div>
            <span class="briefing-status-stack">
              <span class="briefing-status">${escapeHtml(f.flight_status || "Scheduled")}</span>
              <span class="briefing-plan-status ${apgPlanFiled ? "is-filed" : "is-pending"}">${escapeHtml(apgPlanStatusLabel)}</span>
            </span>
          </div>
          <div class="briefing-card-meta">
            <span><small>Aircraft</small><strong>${escapeHtml(f.reg || "TBA")}</strong></span>
            <span><small>Role</small><strong>${escapeHtml(crewMember?.position || "Crew")}</strong></span>
            <span><small>Baggage</small><strong>${Number(f.bags_kg || 0).toFixed(1)} kg</strong></span>
            <span><small>Passengers</small><strong>${counts.total}</strong></span>
          </div>
          <div class="briefing-pax-overview">
            <span><small>Adults</small><strong>${counts.adults}</strong></span>
            <span><small>Children</small><strong>${counts.children}</strong></span>
            <span><small>Infants</small><strong>${counts.infants}</strong></span>
            <span><small>Checked</small><strong>${counts.checked}</strong></span>
            <span><small>Boarded</small><strong>${counts.boarded}</strong></span>
          </div>
          <div class="briefing-crew-overview">
            <div class="briefing-crew-label">Operating crew</div>
            <div class="briefing-crew-list">${crewOverview}</div>
          </div>
          <span class="briefing-detail-cta">Flight details <span class="briefing-chevron" aria-hidden="true">&rsaquo;</span></span>
        </button>
        <div class="briefing-quick-actions">
          <button class="briefing-seatmap-button" type="button" data-seatmap-flight-id="${escapeHtml(String(f.envision_flight_id || ""))}">Seatmap</button>
          ${defectCount > 0 ? `<button class="briefing-mel-button" type="button" data-mel-reg="${escapeHtml(String(f.reg || ""))}" data-mel-reg-id="${escapeHtml(String(f.registration_id || ""))}" aria-label="View ${defectCount} open aircraft defect${defectCount === 1 ? "" : "s"}">MEL ${defectCount}</button>` : ""}
          ${charterBriefUrl ? `<a class="briefing-charter-button" href="${escapeHtml(charterBriefUrl)}" onclick="window.open(this.href, 'acCharterBrief'); return false;">Charter Brief${charterBriefVersion ? ` v${charterBriefVersion}` : ""}</a>` : ""}
          ${apgPlanId ? `<a class="briefing-apg-button" href="${apgRouteUrl(f, apgPlanId)}" target="_blank" rel="noopener noreferrer" aria-label="Open ${escapeHtml(flightCode(f))} in APG">APG</a>` : ""}
        </div>
        </article>`;
    }).join("");
    briefingFlights.querySelectorAll("[data-briefing-flight-id]").forEach((card) => {
      card.addEventListener("click", () => {
        const f = flights.find((row) => String(row.envision_flight_id) === card.dataset.briefingFlightId);
        if (!f) return;
        const item = card.closest(".briefing-list-item");
        const isAlreadyOpen = item?.classList.contains("is-open");
        briefingFlights.querySelectorAll(".briefing-list-item.is-open").forEach((el) => el.classList.remove("is-open"));
        briefingFlights.querySelectorAll(".briefing-flight-card[aria-expanded='true']").forEach((el) => el.setAttribute("aria-expanded", "false"));
        if (isAlreadyOpen) {
          setDetail(null);
          selectedId = null;
          localStorage.removeItem(selectedFlightStorageKey());
          return;
        }
        selectedId = f.envision_flight_id;
        setDetail(f);
        if (briefingOfflineMode) {
          setActionsEnabled(false);
          detailCard?.querySelectorAll("#detailList input, #detailList select, #detailList textarea, #detailList button").forEach((control) => {
            control.disabled = true;
          });
        }
        item?.classList.add("is-open");
        card.setAttribute("aria-expanded", "true");
        if (detailCard && item) item.appendChild(detailCard);
        localStorage.setItem(selectedFlightStorageKey(), String(f.envision_flight_id || ""));
      });
    });
    briefingFlights.querySelectorAll("[data-mel-reg-id]").forEach((button) => {
      button.addEventListener("click", async () => {
        if (briefingOfflineMode) {
          alert("Live MEL details are unavailable offline.");
          return;
        }
        const original = button.textContent;
        button.disabled = true;
        button.textContent = "Loading…";
        try {
          await openRegistrationDefects(button.dataset.melReg || "Aircraft", Number(button.dataset.melRegId || 0));
        } catch (err) {
          alert(err.message || "Unable to load aircraft defects.");
        } finally {
          button.disabled = false;
          button.textContent = original;
        }
      });
    });
    briefingFlights.querySelectorAll("[data-seatmap-flight-id]").forEach((button) => {
      button.addEventListener("click", () => {
        if (briefingOfflineMode) {
          alert("Live seat allocation is unavailable offline.");
          return;
        }
        const flight = flights.find((f) => String(f.envision_flight_id || "") === button.dataset.seatmapFlightId);
        if (flight) openSeatmap(flight);
      });
    });
    const rememberedId = localStorage.getItem(selectedFlightStorageKey());
    if (rememberedId) {
      const rememberedCard = [...briefingFlights.querySelectorAll("[data-briefing-flight-id]")]
        .find((card) => card.dataset.briefingFlightId === rememberedId);
      if (rememberedCard) queueMicrotask(() => rememberedCard.click());
    }
  }

  async function findCrewBriefingFlights(opts = {}) {
    const silent = opts.silent === true;
    const crewCode = String(crewCodeInput?.value || "").trim().toUpperCase();
    if (!crewCode) {
      if (crewSearchStatus) crewSearchStatus.textContent = "Enter your crew code.";
      crewCodeInput?.focus();
      return;
    }
    localStorage.setItem("crew_briefing_code", crewCode);
    if (crewCodeInput) crewCodeInput.value = crewCode;
    if (!flightDataReady) {
      crewSearchQueued = true;
      if (crewSearchBtn) crewSearchBtn.disabled = true;
      if (crewSearchStatus) crewSearchStatus.textContent = "Flights are still loading. Your search will run automatically.";
      return;
    }
    crewSearchQueued = false;
    if (!silent) setCrewSearchLoading(true);
    try {
      const response = await fetch(crewBriefingUrl, {
        method: "POST",
        headers: { "Content-Type": "application/json", Accept: "application/json" },
        body: JSON.stringify({
          crew_code: crewCode,
          flight_ids: flights.map((f) => f.envision_flight_id).filter(Boolean),
        }),
      });
      const payload = await response.json();
      if (!response.ok || !payload.ok) throw new Error(payload.error || `Crew lookup failed (${response.status})`);
      if (payload.private) {
        renderBriefingFlights([], crewCode);
        if (briefingFlights) {
          briefingFlights.innerHTML = `<div class="briefing-empty"><strong>Roster private</strong><span>${escapeHtml(crewCode)} has chosen not to share their roster.</span></div>`;
        }
        if (crewSearchStatus) crewSearchStatus.textContent = `Roster private for ${crewCode}.`;
        return;
      }
      const matchById = new Map((payload.matches || []).map((row) => [String(row.flight_id), row.crew || []]));
      const matches = flights.filter((f) => {
        const crew = matchById.get(String(f.envision_flight_id));
        if (!crew) return false;
        f.crewLoaded = true;
        f.crew = crew;
        return true;
      });
      applySignedInCrewRoleRestriction(matches, crewCode);
      briefingOfflineMode = false;
      renderBriefingFlights(matches, crewCode);
      lastBriefingRefreshAt = new Date();
      saveOfflineBriefing(matches, crewCode);
      updateBriefingFreshness();
      startBriefingBackgroundRefresh();
      if (crewSearchStatus) crewSearchStatus.textContent = `${matches.length} flight${matches.length === 1 ? "" : "s"} found for ${crewCode}.`;
    } catch (err) {
      if (crewSearchStatus) crewSearchStatus.textContent = err.message || "Unable to find crew flights.";
    } finally {
      if (!silent) setCrewSearchLoading(false);
    }
  }

  let apgPresenceRetryTimer = null;
  async function fetchFlightBoard(url) {
    let response = await fetch(url, { headers: { Accept: "application/json" } });
    if ([502, 503, 504].includes(response.status)) {
      await new Promise((resolve) => setTimeout(resolve, 1200));
      response = await fetch(url, { headers: { Accept: "application/json" } });
    }
    if (response.redirected && new URL(response.url).pathname.includes("/account/login")) {
      throw new Error("Your session has expired. Please sign in again and reload the flight board.");
    }
    return response;
  }
  async function loadData(opts = {}) {
    const showSpinner = opts.showSpinner !== false;
    const forceRefresh = opts.force === true;
    const backgroundRefresh = opts.background === true;
    const day = dayInput.value || app.dataset.day;
    const briefingDays = Math.max(1, Math.min(7, Number(crewSearchDays?.value || 2)));
    const days = isBriefingView
      ? Array.from({ length: briefingDays }, (_unused, index) => addDaysIso(day, index))
      : [day];
    const urls = days.map((dateValue) => `${apiUrl}?date=${encodeURIComponent(dateValue)}&include_delays=1${forceRefresh ? "&force=1" : ""}`);
    if (isBriefingView) {
      flightDataReady = false;
      if (!backgroundRefresh) setCrewSearchLoading(true);
    }
    refreshBtn.disabled = true;
    refreshBtn.classList.add("is-loading");
    if (isBriefingView && freshnessDot) {
      freshnessDot.classList.remove("is-fresh", "is-stale", "is-offline");
      freshnessDot.classList.add("is-loading");
      if (freshnessText) freshnessText.textContent = backgroundRefresh ? "Updating in background…" : "Refreshing briefing…";
    }
    if (showSpinner) setBoardLoading(true);
    try {
      regDefectsCache.clear();
      const responses = await Promise.all(urls.map(fetchFlightBoard));
      const payloads = await Promise.all(responses.map(async (resp) => {
        const contentType = resp.headers.get("content-type") || "";
        if (!contentType.includes("application/json")) {
          throw new Error(resp.status === 504 ? "The flight board request timed out (HTTP 504). Please try again." : `Flight board request failed (HTTP ${resp.status}).`);
        }
        return resp.json();
      }));
      const failedIndex = responses.findIndex((resp, index) => !resp.ok || payloads[index]?.ok === false);
      const mergedRows = payloads.flatMap((data) => data.results || data.rows || data.data || []);
      const seenFlightIds = new Set();
      flights = mergedRows.filter((f) => {
        const key = String(f.envision_flight_id || `${f.flight_number}|${f.std_nz}|${f.dep}|${f.ades}`);
        if (seenFlightIds.has(key)) return false;
        seenFlightIds.add(key);
        return true;
      }).sort((a, b) => new Date(a.std_nz) - new Date(b.std_nz));

      // Keep the selected flight's object identity while the Cargo dialog is
      // open. Cargo/APG requests capture this object and intentionally ignore
      // results for stale selections; replacing it every 60 seconds caused
      // valid in-flight responses and editor state to be discarded.
      if (cargoDialog?.open && selectedFlight?.envision_flight_id) {
        const selectedIndex = flights.findIndex(
          (row) => String(row.envision_flight_id) === String(selectedFlight.envision_flight_id)
        );
        if (selectedIndex >= 0) {
          Object.assign(selectedFlight, flights[selectedIndex]);
          flights[selectedIndex] = selectedFlight;
        }
      }
      populateLocationFilterOptions();
      flights.forEach((f) => hydrateCargoCacheForFlight(f));
      updateTimeWindowFromFlights();
      if (!hasUserZoom) fitPxPerMinuteToViewport();
      applyTimelineScale();
      buildAxis();
      if (failedIndex >= 0) {
        showMessage(payloads[failedIndex]?.error || `Request failed (${responses[failedIndex].status})`, true);
      } else if (payloads.some((data) => data.apg_presence_pending)) {
        showMessage("Flights loaded. APG plan links are still loading.", false);
        clearTimeout(apgPresenceRetryTimer);
        apgPresenceRetryTimer = setTimeout(() => loadData({ showSpinner: false, background: true }), 15000);
      } else if (!flights.length) {
        showMessage(isBriefingView ? `No flights returned for this ${briefingDays}-day period.` : "No flights returned for this date.", false);
      } else {
        showMessage("", false);
      }
      updateStats();
      renderRows();
      flightDataReady = true;
      if (isBriefingView) briefingLoadedDays = briefingDays;
      if (isBriefingView && crewCodeInput?.value.trim()) await findCrewBriefingFlights({ silent: backgroundRefresh });
      preloadRegistrationMaintenance().catch(() => {});
      updateLiveNowBar();
      const refreshedSelected = findSelectedFlight();
      const visibleFlightIds = new Set(getVisibleFlights().map((f) => String(f.envision_flight_id)));
      if (refreshedSelected && visibleFlightIds.has(String(refreshedSelected.envision_flight_id))) {
        setDetail(refreshedSelected);
        // A saved seat bag can become conflicted when the refreshed DCS data
        // assigns a passenger to one of its seats. Repaint saved allocations
        // immediately so the warning is visible without closing Cargo.
        if (cargoDialog?.open && (refreshedSelected.freightAllocation?.allocations || []).length) {
          renderCargoEditor(refreshedSelected);
          if (seatBagWeightDialog?.open && seatBagWeightFlight === refreshedSelected) {
            const conflicts = seatBagPassengerConflicts(refreshedSelected, seatBagWeightSeatCodes);
            seatBagConflictWarning.hidden = !conflicts.length;
            seatBagConflictWarning.textContent = conflicts.length ? `Passenger assigned to ${conflicts.join(", ")}. Remove or move this seat bag before submitting to APG.` : "";
            saveSeatBagWeight.disabled = conflicts.length > 0;
          }
        }
      } else {
        setDetail(null);
      }
    } catch (err) {
      console.error("New Live Gantt load failed", err);
      showMessage(`Failed to load flights: ${err.message}`, true);
      const restored = isBriefingView && restoreOfflineBriefing();
      if (isBriefingView && crewSearchStatus && !restored) crewSearchStatus.textContent = "Unable to load flights. Tap Refresh to try again.";
    } finally {
      refreshBtn.disabled = false;
      refreshBtn.classList.remove("is-loading");
      if (isBriefingView && !backgroundRefresh) setCrewSearchLoading(false);
      if (showSpinner) setBoardLoading(false);
      if (isBriefingView) updateBriefingFreshness();
    }
  }

  function setCharterManifestStatus(text, isError = false) {
    if (!charterManifestStatus) return;
    charterManifestStatus.textContent = text || "";
    charterManifestStatus.classList.toggle("error", !!isError);
  }

  function normalizeCharterPaxType(value) {
    const t = String(value || "AD").trim().toUpperCase();
    if (["INF", "IN", "INFANT", "I"].includes(t)) return "INF";
    if (["CHD", "CH", "C", "CNN", "CHILD"].includes(t)) return "CHD";
    if (["UM", "UMNR"].includes(t)) return "UMNR";
    return "AD";
  }

  function editableCharterRowFromPax(p = {}, f = selectedFlight) {
    const status = classifyPaxStatus(p);
    return {
      Seat: String(p.Seat || p.SeatNumber || "").toUpperCase(),
      Title: String(p.Title || p.NamePrefix || ""),
      GivenName: String(p.GivenName || p.FirstName || ""),
      Surname: String(p.Surname || p.LastName || ""),
      Origin: String(p.Origin || p.__manifest_origin || f?.dep || "").toUpperCase(),
      Destination: String(p.Destination || p.__manifest_dest || f?.ades || "").toUpperCase(),
      PassengerType: normalizeCharterPaxType(p.PassengerType || p.passengerType),
      Gender: String(p.Gender || p.gender || "").toUpperCase(),
      BaggageWeight: Number(p.BaggageWeight || p.baggageWeight || 0),
      BaggagePieces: Number(p.BaggagePieces || 0),
      BookingReferenceID: String(p.BookingReferenceID || p.PNR || p.RecordLocator || ""),
      Status: status === "FLOWN" ? "Flown" : status === "BOARDED" ? "Boarded" : status === "CHECKED" ? "Checked In" : "Booked",
      SSR: String(p.SSR || p.SsrsText || ssrText(p) || ""),
    };
  }

  function newEmptyCharterRow(f = selectedFlight) {
    return editableCharterRowFromPax({
      PassengerType: "AD",
      Status: "Booked",
      __manifest_origin: f?.dep || "",
      __manifest_dest: f?.ades || "",
    }, f);
  }

  function collectCharterManifestRows() {
    return charterManifestRows.map((row) => ({
      Seat: String(row.Seat || "").trim().toUpperCase(),
      Title: String(row.Title || "").trim(),
      GivenName: String(row.GivenName || "").trim(),
      Surname: String(row.Surname || "").trim(),
      Origin: String(row.Origin || charterManifestFlight?.dep || "").trim().toUpperCase(),
      Destination: String(row.Destination || charterManifestFlight?.ades || "").trim().toUpperCase(),
      PassengerType: normalizeCharterPaxType(row.PassengerType),
      Gender: String(row.Gender || "").trim().toUpperCase(),
      BaggageWeight: Number(row.BaggageWeight || 0),
      BaggagePieces: Number(row.BaggagePieces || 0),
      BookingReferenceID: String(row.BookingReferenceID || "").trim(),
      Status: String(row.Status || "Booked").trim() || "Booked",
      SSR: String(row.SSR || "").trim(),
    })).filter((row) => row.GivenName || row.Surname);
  }

  function setSelectedFlightCharterRows(passengers) {
    if (!selectedFlight || !Array.isArray(passengers)) return;
    selectedFlight.pax_list = passengers;
    const breakdown = paxTypeBreakdown(passengers);
    selectedFlight.adt = breakdown.ad;
    selectedFlight.chd = breakdown.chd;
    selectedFlight.inf = breakdown.inf;
    selectedFlight.pax_count = passengers.length;
    selectedFlight.bags_kg = passengers.reduce((sum, p) => sum + Number(p.BaggageWeight || 0), 0);
    selectedFlight.charter_manifest_uploaded = true;
  }

  function charterManifestInput(rowIndex, field, options = {}) {
    const row = charterManifestRows[rowIndex] || {};
    const tag = options.select ? "select" : "input";
    const el = document.createElement(tag);
    el.dataset.rowIndex = String(rowIndex);
    el.dataset.field = field;
    if (options.type) el.type = options.type;
    if (options.step) el.step = options.step;
    if (options.select) {
      for (const opt of options.select) {
        const option = document.createElement("option");
        option.value = opt.value;
        option.textContent = opt.label;
        el.appendChild(option);
      }
    }
    el.value = row[field] ?? "";
    el.addEventListener("input", () => {
      charterManifestRows[rowIndex][field] = ["BaggageWeight", "BaggagePieces"].includes(field) ? Number(el.value || 0) : el.value;
    });
    el.addEventListener("change", () => {
      charterManifestRows[rowIndex][field] = ["BaggageWeight", "BaggagePieces"].includes(field) ? Number(el.value || 0) : el.value;
    });
    return el;
  }

  function renderCharterManifestRows() {
    if (!charterManifestTbody) return;
    charterManifestTbody.innerHTML = "";
    if (!charterManifestRows.length) {
      const tr = document.createElement("tr");
      tr.innerHTML = '<td colspan="14">No passengers uploaded yet. Download the template or add rows manually.</td>';
      charterManifestTbody.appendChild(tr);
      return;
    }
    charterManifestRows.forEach((row, idx) => {
      const tr = document.createElement("tr");
      const cells = [
        charterManifestInput(idx, "Seat"),
        charterManifestInput(idx, "Title"),
        charterManifestInput(idx, "GivenName"),
        charterManifestInput(idx, "Surname"),
        charterManifestInput(idx, "Origin"),
        charterManifestInput(idx, "Destination"),
        charterManifestInput(idx, "PassengerType", {
          select: [
            { value: "AD", label: "AD" },
            { value: "CHD", label: "CHD" },
            { value: "INF", label: "INF" },
            { value: "UMNR", label: "UMNR" },
          ],
        }),
        charterManifestInput(idx, "Gender", {
          select: [
            { value: "", label: "-" },
            { value: "M", label: "M" },
            { value: "F", label: "F" },
          ],
        }),
        charterManifestInput(idx, "BaggageWeight", { type: "number", step: "0.1" }),
        charterManifestInput(idx, "BaggagePieces", { type: "number", step: "1" }),
        charterManifestInput(idx, "BookingReferenceID"),
        charterManifestInput(idx, "Status", {
          select: [
            { value: "Booked", label: "Booked" },
            { value: "Checked In", label: "Checked In" },
            { value: "Boarded", label: "Boarded" },
            { value: "Flown", label: "Flown" },
          ],
        }),
        charterManifestInput(idx, "SSR"),
      ];
      cells.forEach((input) => {
        const td = document.createElement("td");
        td.appendChild(input);
        tr.appendChild(td);
      });
      const delCell = document.createElement("td");
      const delBtn = document.createElement("button");
      delBtn.type = "button";
      delBtn.className = "btn btn-ghost";
      delBtn.textContent = "Remove";
      delBtn.addEventListener("click", () => {
        charterManifestRows.splice(idx, 1);
        renderCharterManifestRows();
      });
      delCell.appendChild(delBtn);
      tr.appendChild(delCell);
      charterManifestTbody.appendChild(tr);
    });
  }

  async function fetchCharterManifestRows(f) {
    if (!charterManifestUrl || !f?.envision_flight_id) return [];
    const url = new URL(charterManifestUrl, window.location.href);
    url.searchParams.set("flight_id", f.envision_flight_id);
    const resp = await fetch(url, { headers: { Accept: "application/json" } });
    const data = await resp.json();
    if (!resp.ok || data.ok === false) throw new Error(data.error || `Manifest load failed (${resp.status})`);
    return Array.isArray(data.passengers) ? data.passengers : [];
  }

  async function openCharterManifestDialog() {
    const f = selectedFlight;
    if (!f || !charterManifestDialog || !charterManifestTbody) return;
    if (!canUseCharterManifest(f)) {
      alert("Charter manifest upload is only available for Charter and Charter Positioning flights.");
      return;
    }
    charterManifestFlight = f;
    if (btnDownloadCharterTemplate) btnDownloadCharterTemplate.href = charterManifestTemplateUrl || "#";
    if (charterManifestTitle) charterManifestTitle.textContent = `Charter Manifest - ${flightCode(f)} ${f.dep || ""}-${f.ades || ""}`;
    setCharterManifestStatus("Loading saved manifest...");
    charterManifestRows = [];
    renderCharterManifestRows();
    charterManifestDialog.showModal();
    try {
      const passengers = await fetchCharterManifestRows(f);
      charterManifestRows = passengers.map((p) => editableCharterRowFromPax(p, f));
      setCharterManifestStatus(passengers.length ? `${passengers.length} passenger rows loaded.` : "No saved manifest yet.");
      renderCharterManifestRows();
    } catch (err) {
      setCharterManifestStatus(err.message || "Unable to load saved manifest.", true);
    }
  }

  async function uploadCharterManifest() {
    const f = charterManifestFlight || selectedFlight;
    if (!f || !charterManifestUploadUrl || !charterManifestFile) return;
    const file = charterManifestFile.files && charterManifestFile.files[0];
    if (!file) {
      setCharterManifestStatus("Choose an Excel file first.", true);
      return;
    }
    const body = new FormData();
    body.append("flight_id", f.envision_flight_id || "");
    body.append("flight_number", flightCode(f));
    body.append("dep", f.dep || "");
    body.append("ades", f.ades || "");
    body.append("file", file);
    setCharterManifestStatus("Uploading manifest...");
    const resp = await fetch(charterManifestUploadUrl, { method: "POST", body });
    const data = await resp.json();
    if (!resp.ok || data.ok === false) throw new Error(data.error || `Upload failed (${resp.status})`);
    const passengers = Array.isArray(data.passengers) ? data.passengers : [];
    charterManifestRows = passengers.map((p) => editableCharterRowFromPax(p, f));
    setSelectedFlightCharterRows(passengers);
    setCharterManifestStatus(`${passengers.length} passenger rows uploaded. You can edit them below.`);
    renderCharterManifestRows();
    await loadData({ showSpinner: false, force: true });
  }

  async function saveCharterManifest() {
    const f = charterManifestFlight || selectedFlight;
    if (!f || !charterManifestUrl) return;
    const passengers = collectCharterManifestRows();
    setCharterManifestStatus("Saving manifest...");
    const resp = await fetch(charterManifestUrl, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        flight_id: f.envision_flight_id || "",
        flight_number: flightCode(f),
        dep: f.dep || "",
        ades: f.ades || "",
        passengers,
      }),
    });
    const data = await resp.json();
    if (!resp.ok || data.ok === false) throw new Error(data.error || `Save failed (${resp.status})`);
    const saved = Array.isArray(data.passengers) ? data.passengers : [];
    charterManifestRows = saved.map((p) => editableCharterRowFromPax(p, f));
    setSelectedFlightCharterRows(saved);
    setCharterManifestStatus(`${saved.length} passenger rows saved.`);
    renderCharterManifestRows();
    await loadData({ showSpinner: false, force: true });
  }

  function buildManifestPayload(f, statusMode = "boarded_flown") {
    const numberOnly = flightNumberOnly(f);
    return {
      dep: (f.dep || "").toUpperCase(),
      ades: (f.ades || "").toUpperCase(),
      date: dayInput.value || app.dataset.day,
      designator: (f.designator || "").toUpperCase(),
      number: numberOnly,
      reg: (f.reg || "").toUpperCase(),
      aircraft_type: f.aircraft_type || "",
      envision_flight_id: f.envision_flight_id || null,
      pax_list: f.pax_list || [],
      status_mode: statusMode,
    };
  }

  function openManifestPreviewDialog() {
    if (!selectedFlight || !manifestPreviewDialog) return;
    if (manifestPreviewStatus) manifestPreviewStatus.value = "boarded_flown";
    manifestPreviewDialog.showModal();
  }

  async function previewManifest() {
    const f = selectedFlight;
    if (!f) return;
    const resp = await fetch(manifestPreviewUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(buildManifestPayload(f, manifestPreviewStatus?.value || "boarded_flown")),
    });
    if (!resp.ok) throw new Error(await resp.text());
    const data = await resp.json();
    if (!data.ok || !data.html) throw new Error(data.error || "Manifest preview failed");
    const w = window.open("", "_blank");
    w.document.open();
    w.document.write(data.html);
    w.document.close();
    manifestPreviewDialog?.close();
  }

  async function submitToApg() {
    const f = selectedFlight;
    if (!f) return;
    if (!getApgPlanId(f.apg_plan_id)) {
      alert("No APG plan linked for this flight.");
      return;
    }
    if (f.apgCargoLoading) {
      throw new Error("APG cargo stations are still loading. Please wait a moment and try again.");
    }
    if (!apgManifestStatusDialog) throw new Error("Manifest status selection is unavailable. Please refresh and try again.");
    const statusMode = await new Promise((resolve) => {
      apgManifestStatusDialog.returnValue = "cancel";
      apgManifestStatusDialog.addEventListener("close", () => resolve(apgManifestStatusDialog.returnValue), { once: true });
      apgManifestStatusDialog.showModal();
    });
    if (!["checked_in", "boarded_flown"].includes(statusMode)) return;
    const cargoRows = Array.isArray(f.apgCargoAllocations) ? f.apgCargoAllocations : [];
    const atrRowCargoRows = atrRowFreightRowsForSubmit(f);
    const cargoLoadRows = cargoRows.concat(atrRowCargoRows);
    const { dcsBaggage, remaining } = cargoTotalsForFlight(f);
    if (cargoRows.length && Math.abs(remaining) >= 0.05) {
      const warningText = remaining > 0
        ? `Allocated baggage is under the DCS total by ${remaining.toFixed(1)} kg.`
        : `Allocated baggage is over the DCS total by ${Math.abs(remaining).toFixed(1)} kg.`;
      const proceed = await showApgConfirmModal(
        "Check Cargo Weights",
        [
          warningText,
          `DCS baggage total: ${dcsBaggage.toFixed(1)} kg`,
          `Allocated baggage: ${(dcsBaggage - remaining).toFixed(1)} kg`,
          "Submit to APG anyway?",
        ],
        "Submit Anyway"
      );
      if (!proceed) return;
    }
    const numberOnly = flightNumberOnly(f);
    const payload = {
      apg_plan_id: getApgPlanId(f.apg_plan_id),
      dep: (f.dep || "").toUpperCase(),
      ades: (f.ades || "").toUpperCase(),
      reg: (f.reg || "").toUpperCase(),
      date: dayInput.value || app.dataset.day,
      designator: (f.designator || "").toUpperCase(),
      flight_number: numberOnly,
      envision_flight_id: f.envision_flight_id || null,
      preview_only: false,
      status_mode: statusMode,
      pax_list: f.pax_list || [],
      cargo_loads: cargoLoadRows.map((row) => ({
        label: row.label,
        baggage_kg: Math.max(0, Number(row.baggage_kg || 0)),
        freight_kg: Math.max(0, Number(row.freight_kg || 0)),
      })),
    };
    const submitSteps = [
      { label: "Passenger figures sent", detail: `${Array.isArray(payload.pax_list) ? payload.pax_list.length : 0} records prepared`, state: "active" },
      { label: "Cargo figures sent", detail: `${cargoLoadRows.length} load entries prepared`, state: "pending" },
      { label: "APG plan updated", detail: `Route ${payload.apg_plan_id}`, state: "pending" },
    ];
    openApgSubmitModal("Submitting to APG", submitSteps);
    try {
      updateApgSubmitModal("Submitting to APG", [
        { ...submitSteps[0], state: "done", detail: `${Array.isArray(payload.pax_list) ? payload.pax_list.length : 0} passenger records included` },
        { ...submitSteps[1], state: "active", detail: `${cargoLoadRows.length} load entries being sent` },
        submitSteps[2],
      ]);
      const send = () => fetch(apgPushUrl, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload) });
      let resp = await send();
      let data = await resp.json();
      if (resp.status === 409 && data.code === "jumpseat_cabin_seat") {
        closeApgSubmitModal();
        const proceed = await showApgConfirmModal("Jumpseat and cabin seat", [data.error, "If you continue, APG will use the jumpseat load and exclude the cabin-seat load. Confirm the physical seating arrangement first."], "Submit Anyway");
        if (!proceed) return;
        payload.confirmed_jumpseat_cabin_seat = data.seat;
        payload.confirmed_jumpseat_revision = data.revision;
        openApgSubmitModal("Submitting to APG", submitSteps);
        resp = await send();
        data = await resp.json();
      }
      if (!resp.ok || !data.ok) throw new Error(data.error || `Submit failed (${resp.status})`);
      updateApgSubmitModal("Submitting to APG", [
        { ...submitSteps[0], state: "done", detail: `${Array.isArray(payload.pax_list) ? payload.pax_list.length : 0} passenger records included` },
        { ...submitSteps[1], state: "done", detail: `${cargoLoadRows.length} load entries sent` },
        { ...submitSteps[2], state: "done", detail: `APG route ${payload.apg_plan_id} updated successfully` },
      ], true);
      cacheCargoAllocationsForFlight(f);
      const modalLines = [
        `Flight ${payload.designator}${payload.flight_number} submitted to APG route ${payload.apg_plan_id}.`,
        `Manifest: ${statusMode === "checked_in" ? "checked-in passengers only" : "boarded and flown passengers"}.`,
      ];
      const totals = cargoTotalsForFlight(f);
      modalLines.push(`Baggage allocated: ${totals.baggageTotal.toFixed(1)} kg of ${dcsBaggage.toFixed(1)} kg.`);
      modalLines.push(`Cargo added: ${totals.freightTotal.toFixed(1)} kg.`);
      if (data.plan_version !== undefined && data.plan_version !== null) {
        modalLines.push(`APG plan version: ${data.plan_version}`);
      }
      if (data.manifest_uploaded) {
        const manifestVersion = data.manifest_version ? ` v${data.manifest_version}` : "";
        modalLines.push(`Manifest uploaded${manifestVersion} (doc_id: ${data.manifest_doc_id || "n/a"}).`);
      } else if (data.manifest_error) {
        modalLines.push(`Manifest upload issue: ${data.manifest_error}`);
      }
      showApgStatusModal("Submitted to APG", modalLines);
    } catch (err) {
      updateApgSubmitModal("Submitting to APG", [
        { ...submitSteps[0], state: "done", detail: `${Array.isArray(payload.pax_list) ? payload.pax_list.length : 0} passenger records included` },
        { ...submitSteps[1], state: "done", detail: `${cargoLoadRows.length} load entries prepared` },
        { ...submitSteps[2], state: "error", detail: err.message || "Submit failed" },
      ], true);
      throw err;
    }
  }

  async function resetApgPassengers() {
    const f = selectedFlight;
    if (!f) return;
    if (!getApgPlanId(f.apg_plan_id)) {
      alert("No APG plan linked for this flight.");
      return;
    }
    const resp = await fetch(apgResetUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ apg_plan_id: getApgPlanId(f.apg_plan_id), preview_only: false }),
    });
    const data = await resp.json();
    if (!resp.ok || !data.ok) throw new Error(data.error || `Reset failed (${resp.status})`);
    alert("APG passenger lines reset.");
    await loadData();
  }

  async function runPassengerSyncTest() {
    if (!envisionPaxSyncUrl) throw new Error("Passenger sync endpoint not configured.");
    const resp = await fetch(envisionPaxSyncUrl, {
      method: "POST",
      headers: { Accept: "application/json" },
    });
    const js = await resp.json();
    if (!resp.ok || !js.ok) throw new Error(js.error || `Passenger sync failed (${resp.status})`);
    const updated = Number(js.updated || 0);
    const failed = Number(js.failed || 0);
    const expected = js.totals_sent?.expected || {};
    const actual = js.totals_sent?.actual_preserved || {};
    showApgStatusModal("Passenger Sync Complete", [
      `Flights updated: ${updated}`,
      `Flights failed: ${failed}`,
      `Expected sent: ADT ${Number(expected.adult || 0)} / CHD ${Number(expected.child || 0)} / INF ${Number(expected.infant || 0)} / Total ${Number(expected.total || 0)}`,
      `Actual preserved: ADT ${Number(actual.adult || 0)} / CHD ${Number(actual.child || 0)} / INF ${Number(actual.infant || 0)} / Total ${Number(actual.total || 0)}`,
    ]);
    await loadData({ showSpinner: false });
  }

  const SSR_SPECIAL = new Set(["CKIN", "DEAF", "PETC", "VVIP", "UNZZ", "UMNR", "WEAP", "WEP"]);

  function hasUmnrSSR(ssrs) {
    return Array.isArray(ssrs) && ssrs.some((s) => {
      const code = String(s.Code || s.code || "").toUpperCase();
      return code === "UMNR" || code === "UM";
    });
  }

  function hasWheelchairSSR(ssrs) {
    return Array.isArray(ssrs) && ssrs.some((s) => String(s.Code || s.code || "").toUpperCase().startsWith("WC"));
  }

  function hasSpecialSSR(ssrs) {
    return Array.isArray(ssrs) && ssrs.some((s) => SSR_SPECIAL.has(String(s.Code || s.code || "").toUpperCase()));
  }

  function hasCkinInfoSSR(ssrs) {
    return Array.isArray(ssrs) && ssrs.some((s) => {
      const code = String(s.Code || s.code || "").toUpperCase();
      const txt = String(s.FreeText || s.freeText || "").toUpperCase();
      return code === "CKIN" || txt.includes("CKIN");
    });
  }

  function hasInfantSSR(ssrs) {
    return Array.isArray(ssrs) && ssrs.some((s) => {
      const code = String(s.Code || s.code || "").toUpperCase();
      return code === "INFT" || code === "INF";
    });
  }

  function hasWeaponSSR(ssrs) {
    return Array.isArray(ssrs) && ssrs.some((s) => {
      const code = String(s.Code || s.code || "").toUpperCase();
      return code === "WEAP" || code === "WEP";
    });
  }

  function withSeatmapLayout(cfg) {
    const rows = seatmapLayouts[cfg.layoutKey];
    if (rows) { cfg.rowSeats = rows; cfg.rows = Object.keys(rows).map(Number).sort((a, b) => a - b); }
    return cfg;
  }

  function seatmapConfigForFlight(f) {
    const reg = String(f.reg || "").toUpperCase();
    const type = String(f.aircraft_type || "").toUpperCase();
    const regKey = reg.replace(/[^A-Z0-9]/g, "");
    const configuredLayout = seatmapCustomRegistrations[regKey] || "";
    if (configuredLayout === "ATR72" || ((!configuredLayout) && (type.includes("ATR") || reg.startsWith("ZK-MC")))) {
      return withSeatmapLayout({
        rows: Array.from({ length: 17 }, (_, i) => i + 1),
        left: ["A", "B"],
        right: ["C", "D"],
        name: `ATR 72 (${reg || "Unknown"})`,
        layoutKey: "ATR72",
        jumpSeat: true,
      });
    }
    if (["SAAB340", "SAAB_CIT", "SAAB_CIZ"].includes(configuredLayout) || ((!configuredLayout) && (type.includes("SAAB") || type.includes("SF3") || type.includes("SF340") || reg.startsWith("ZK-CI") || reg.startsWith("ZK-KR")))) {
      const cfg = {
        rows: Array.from({ length: 11 }, (_, i) => i + 1),
        left: ["A"],
        right: ["B", "C"],
        name: `Saab 340 (${reg || "Unknown"})`,
        layoutKey: configuredLayout || (reg === "ZK-CIT" || reg === "ZKCIT" ? "SAAB_CIT" : ["ZKCIZ", "ZKCIY", "ZKKRA"].includes(regKey) ? "SAAB_CIZ" : "SAAB340"),
        jumpSeat: true,
        hasRow0C: false,
        lastRowMode: null,
        lastRowSeats: null,
      };
      if (configuredLayout === "SAAB_CIT" || (!configuredLayout && regKey === "ZKCIT")) {
        cfg.rows = [0].concat(cfg.rows);
        cfg.hasRow0C = true;
        cfg.lastRowSeats = { left: ["A"], right: ["C", "D"] };
      }
      if (configuredLayout === "SAAB_CIZ" || (!configuredLayout && ["ZKCIZ", "ZKCIY", "ZKKRA"].includes(regKey))) {
        cfg.name = `Saab 340B (${reg || "Unknown"})`;
        cfg.lastRowMode = "4-inline";
      }
      return withSeatmapLayout(cfg);
    }
    return null;
  }

  const jumpseatDialog = document.getElementById("jumpseatPassengerDialog");
  const jumpseatNameInput = document.getElementById("jumpseatPassengerName");
  const jumpseatPassengerSelect = document.getElementById("jumpseatPassengerSelect");
  const jumpseatStatus = document.getElementById("jumpseatPassengerStatus");
  let jumpseatFlight = null;
  function zenithJumpseatPassenger(f) {
    return (f.pax_list || []).find((p) => ["JUMP", "JUMPSEAT", "JS", "0J", "0JS"].includes(String(p.Seat || p.SeatNumber || p.SeatNo || "").toUpperCase().replace(/[^A-Z0-9]/g, "")));
  }
  async function openJumpseatPassenger(f) {
    if (!f?.envision_flight_id) { alert("A flight ID is required to save the jumpseat passenger."); return; }
    if (zenithJumpseatPassenger(f)) { alert("Zenith already has a passenger assigned to the jumpseat."); return; }
    try {
      const saved = await fetchPersistedCargoAllocation(f);
      if (cargoDialog?.open && selectedFlight === f && f.cargoAllocationRevision !== undefined && Number(saved?.revision || 0) !== f.cargoAllocationRevision) { f.cargoAllocationStale = true; renderCargoEditor(f); throw new Error("Cargo was updated elsewhere. Refresh before editing the jumpseat."); }
      f.jumpseatName = saved?.jumpseat_name || "";
      f.jumpseatPassenger = saved?.jumpseat_passenger || null;
      f.jumpseatOccupied = Boolean(saved?.jumpseat_occupied);
      f.cargoAllocationRevision = Number(saved?.revision || 0);
      jumpseatFlight = f;
      jumpseatPassengerSelect.innerHTML = '<option value="manual">Enter a name manually</option>';
      const match = (f.pax_list || []).findIndex((p) => f.jumpseatPassenger && ["BookingReferenceID", "NamePrefix", "GivenName", "Surname", "DateOfBirth"].every((k) => !f.jumpseatPassenger[k] || String(p[k] || "").trim().toUpperCase() === f.jumpseatPassenger[k]));
      (f.pax_list || []).forEach((p, i) => { const seat = String(p.Seat || p.SeatNumber || p.SeatNo || "").trim(); if (seat && i !== match) return; const option = document.createElement("option"); option.value = String(i); option.textContent = `${paxName(p)} ? ${p.BookingReferenceID || "No locator"}${seat ? ` ? now has seat ${seat}` : ""}`; option.disabled = Boolean(seat); jumpseatPassengerSelect.appendChild(option); });
      jumpseatPassengerSelect.value = match >= 0 ? String(match) : "manual";
      jumpseatNameInput.value = f.jumpseatName;
      jumpseatNameInput.readOnly = match >= 0;
      const currentSeat = match >= 0 ? String(f.pax_list[match].Seat || f.pax_list[match].SeatNumber || f.pax_list[match].SeatNo || "").trim() : "";
      jumpseatStatus.textContent = currentSeat ? `This passenger now has cabin seat ${currentSeat} in Zenith. Remove the jumpseat assignment or resolve the seat before saving.` : (f.jumpseatOccupied && !f.jumpseatName ? "An existing jumpseat passenger has no name. Enter a name or remove the assignment." : "");
      document.getElementById("jumpseatPassengerRemove").hidden = !f.jumpseatOccupied;
      jumpseatDialog.showModal();
      queueMicrotask(() => { jumpseatNameInput.focus(); jumpseatNameInput.select(); });
    } catch (err) { alert(err.message || String(err)); }
  }
  jumpseatPassengerSelect?.addEventListener("change", () => {
    const selected = jumpseatPassengerSelect.value === "manual" ? null : jumpseatFlight?.pax_list?.[Number(jumpseatPassengerSelect.value)];
    jumpseatNameInput.readOnly = Boolean(selected);
    jumpseatNameInput.value = selected ? paxName(selected) : "";
    if (!selected) jumpseatNameInput.focus();
  });
  async function saveJumpseatPassenger(name) {
    const f = jumpseatFlight;
    if (!f) return;
    const response = await fetch(`${cargoAllocationUrl(f)}/jumpseat`, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ name, passenger: name && jumpseatPassengerSelect.value !== "manual" ? f.pax_list[Number(jumpseatPassengerSelect.value)] : null, expected_revision: f.cargoAllocationRevision }) });
    const data = await response.json();
    if (!response.ok || data.ok === false) throw new Error(data.error || "Unable to save jumpseat passenger.");
    f.jumpseatName = data.jumpseat_name || "";
    f.jumpseatPassenger = data.jumpseat_passenger || null;
    f.jumpseatOccupied = Boolean(data.jumpseat_occupied);
    f.jumpseatStateSet = data.jumpseat_name != null || f.jumpseatOccupied;
    f.jumpseatWeightKg = Number(data.jumpseat_weight_kg ?? 86);
    f.cargoAllocationRevision = Number(data.revision || 0);
    const cargoScroll = cargoDialog?.open ? cargoDialog.querySelector(".flight-edit-shell") : null;
    const cargoScrollTop = cargoScroll?.scrollTop || 0;
    jumpseatDialog.close();
    if (cargoDialog?.open && selectedFlight === f) {
      const jumpButton = cargoEditor?.querySelector("[data-edit-jumpseat]");
      if (jumpButton) {
        jumpButton.classList.toggle("seat-adult", f.jumpseatOccupied);
        jumpButton.classList.toggle("seat-empty", !f.jumpseatOccupied);
        const jumpLabel = jumpButton.parentElement?.querySelector("small");
        if (jumpLabel) jumpLabel.textContent = f.jumpseatName || (f.jumpseatOccupied ? "Occupied (name needed)" : "Jump Seat");
      }
      renderCargoWeightsSummary(f);
      const restoreScroll = () => { if (cargoScroll && cargoDialog.open) cargoScroll.scrollTop = cargoScrollTop; };
      restoreScroll();
      requestAnimationFrame(restoreScroll);
    }
    if (seatmapDialog?.open) await openSeatmap(f);
  }
  async function submitJumpseatPassenger() {
    const name = jumpseatNameInput.value.trim();
    if (!name) { jumpseatNameInput.reportValidity(); return; }
    if (jumpseatPassengerSelect.value !== "manual") {
      const chosen = jumpseatFlight.pax_list[Number(jumpseatPassengerSelect.value)];
      if (String(chosen.Seat || chosen.SeatNumber || chosen.SeatNo || "").trim()) { jumpseatStatus.textContent = "This passenger has a cabin seat. Remove their seat allocation before assigning the jumpseat."; return; }
      const keys = ["BookingReferenceID", "NamePrefix", "GivenName", "Surname", "DateOfBirth"];
      const matches = jumpseatFlight.pax_list.filter((p) => keys.every((k) => !String(chosen[k] || "").trim() || String(p[k] || "").trim().toUpperCase() === String(chosen[k]).trim().toUpperCase()));
      if (matches.length !== 1) { jumpseatStatus.textContent = "This passenger cannot be uniquely identified. Update the Zenith passenger details first."; return; }
    }
    const saveButton = document.getElementById("jumpseatPassengerSave");
    saveButton.disabled = true;
    try { await saveJumpseatPassenger(name); } catch (err) { jumpseatStatus.textContent = err.message || String(err); }
    finally { saveButton.disabled = false; }
  }
  document.getElementById("jumpseatPassengerSave")?.addEventListener("click", submitJumpseatPassenger);
  jumpseatNameInput?.addEventListener("keydown", (event) => {
    if (event.key === "Enter" && !event.isComposing) { event.preventDefault(); document.getElementById("jumpseatPassengerSave")?.click(); }
  });
  document.getElementById("jumpseatPassengerCancel")?.addEventListener("click", () => jumpseatDialog.close());
  document.getElementById("jumpseatPassengerRemove")?.addEventListener("click", async () => {
    try { await saveJumpseatPassenger(""); } catch (err) { jumpseatStatus.textContent = err.message || String(err); }
  });

  async function openSeatmap(flight = selectedFlight) {
    const f = flight;
    if (!f || !seatmapDialog) return;
    const cfg = seatmapConfigForFlight(f) || { name: `Seatmap ${f.reg || ""}`, rows: [], left: [], right: [], jumpSeat: true };
    seatmapGrid.innerHTML = "";
    if (!cfg) {
      seatmapTitle.textContent = `Seatmap ${f.reg || ""}`;
      seatmapInfo.textContent = "Seatmap not available for this aircraft type.";
      seatmapDialog.showModal();
      return;
    }
    seatmapTitle.textContent = cfg.name;
    await populateFreightAllocation(f).catch(() => {});
    try { const saved = await fetchPersistedCargoAllocation(f); if (saved) { f.jumpseatName = saved.jumpseat_name || ""; f.jumpseatPassenger = saved.jumpseat_passenger || null; f.jumpseatOccupied = Boolean(saved.jumpseat_occupied); f.jumpseatWeightKg = Number(saved.jumpseat_weight_kg ?? 86); f.cargoAllocationRevision = Number(saved.revision || 0); } } catch (err) { alert(err.message || String(err)); return; }

    const paxBySeat = {};
    (f.pax_list || []).forEach((p) => {
      const assignedJumpseat = f.jumpseatPassenger && ["BookingReferenceID", "NamePrefix", "GivenName", "Surname", "DateOfBirth"].every((k) => !f.jumpseatPassenger[k] || String(p[k] || "").trim().toUpperCase() === f.jumpseatPassenger[k]);
      const seat = assignedJumpseat ? "JUMP" : String(p.Seat || p.SeatNumber || p.SeatNo || "").toUpperCase().trim();
      if (seat) paxBySeat[seat] = p;
    });
    if (f.jumpseatName && !f.jumpseatPassenger && !zenithJumpseatPassenger(f)) paxBySeat.JUMP = { GivenName: f.jumpseatName, Status: "Manual jumpseat" };
    const seatBagBySeat = new Map();
    (f.freightAllocation?.allocations || []).forEach((allocation) => {
      const seats = (allocation.seats || []).map((seat) => String(seat).trim().toUpperCase()).filter(Boolean);
      if (seats.length !== 2) return;
      const seatBag = { ...allocation, seats };
      seats.forEach((seat) => seatBagBySeat.set(seat, seatBag));
    });

    function exitRestrictionForPassenger(pax, seat) {
      if (!(seatBagExitSeats[cfg.layoutKey] || []).includes(seat)) return false;
      const types = new Set(exitSeatRestrictions.passenger_types || []);
      const passengerType = String(pax?.PassengerType || pax?.passengerType || "").toUpperCase();
      if (types.has(passengerType)) return true;
      const prohibitedSsrs = new Set((exitSeatRestrictions.ssr_codes || []).map((code) => String(code).toUpperCase()));
      const ssrCodes = Array.isArray(pax?.Ssrs) ? pax.Ssrs.map((ssr) => String(ssr.Code || ssr.code || "").toUpperCase()) : [];
      String(pax?.SSR || "").toUpperCase().split(/[,\s]+/).forEach((code) => ssrCodes.push(code));
      return ssrCodes.some((code) => prohibitedSsrs.has(code));
    }

    function renderSeatmapWarnings() {
      const warnings = [];
      const seen = new Set();
      const addWarning = (seat, message) => {
        const key = `${seat}:${message}`;
        if (!seen.has(key)) { seen.add(key); warnings.push({ seat, message }); }
      };
      Object.entries(paxBySeat).forEach(([seat, pax]) => {
        if (exitRestrictionForPassenger(pax, seat)) addWarning(seat, "Passenger type or SSR is not permitted in this emergency-exit seat.");
        if (seatBagBySeat.has(seat)) addWarning(seat, "Passenger is assigned to a seat occupied by a seat bag.");
      });
      seatBagBySeat.forEach((allocation) => {
        (allocation.seats || []).forEach((seat) => {
          const match = String(seat).match(/^(\d+)([A-Z])$/);
          const frontSeat = match && Number(match[1]) > 1 ? `${Number(match[1]) - 1}${match[2]}` : "";
          if (frontSeat && paxBySeat[frontSeat]) addWarning(frontSeat, `Passenger is directly in front of seat bag ${allocation.seats.join(" + ")}.`);
        });
      });
      const instruction = "<div class=\"seatmap-select-instruction\">Select a seat to view passenger details.</div>";
      seatmapInfo.innerHTML = warnings.length
        ? `${instruction}<div class="seatmap-warning-title">${warnings.length} seating warning${warnings.length === 1 ? "" : "s"}</div>${warnings.map((warning) => `<div class="seatmap-conflict"><strong>${escapeHtml(warning.seat)}</strong> — ${escapeHtml(warning.message)}</div>`).join("")}`
        : `${instruction}<div>No seating warnings.</div>`;
    }

    function seatLookupCodes(rowNum, col, explicitCode = null) {
      const code = explicitCode || `${rowNum}${col}`;
      if (explicitCode) {
        return [code, "JUMP", "JUMPSEAT", "JUMP SEAT", "JS", "J/S", "0J", "0JS"];
      }
      return [code];
    }

    function findPaxForSeat(rowNum, col, explicitCode = null) {
      for (const code of seatLookupCodes(rowNum, col, explicitCode)) {
        if (paxBySeat[code]) return { code, pax: paxBySeat[code] };
      }
      return { code: explicitCode || `${rowNum}${col}`, pax: null };
    }

    function renderSeatCell(rowNum, col, opts = {}) {
      const lookup = findPaxForSeat(rowNum, col, opts.code || null);
      const code = lookup.code;
      const el = document.createElement("div");
      el.className = "seat";
      if (opts.className) el.classList.add(opts.className);
      const pax = lookup.pax;
      el.textContent = opts.label || col;
      el.dataset.seat = code;
      const hasExitRestriction = pax && exitRestrictionForPassenger(pax, code);
      if (hasExitRestriction) {
        el.classList.add("seat-exit-restricted");
        el.title = "Passenger does not meet the configured emergency-exit requirements.";
      }
      if (!pax) {
        el.classList.add("seat-empty");
      } else {
        const ssrs = Array.isArray(pax.Ssrs) ? pax.Ssrs : [];
        const paxType = String(pax.PassengerType || pax.passengerType || "").toUpperCase();
        const isUmnr = hasUmnrSSR(ssrs);
        if (isUmnr || paxType === "CH" || paxType === "CHD") el.classList.add("seat-child");
        else if (hasInfantSSR(ssrs) || paxType === "INF") el.classList.add("seat-adult-infant");
        else el.classList.add("seat-adult");

        if (isUmnr) el.classList.add("seat-umnr");
        if (hasCkinInfoSSR(ssrs)) el.classList.add("seat-ckin-info");

        const icons = document.createElement("div");
        icons.className = "seat-icons";
        if (isUmnr) {
          const um = document.createElement("span");
          um.className = "seat-icon seat-icon-umnr";
          um.textContent = "U";
          icons.appendChild(um);
        }
        if (hasSpecialSSR(ssrs)) {
          const sp = document.createElement("span");
          sp.className = "seat-icon seat-icon-special";
          sp.textContent = "!";
          icons.appendChild(sp);
        }
        if (hasCkinInfoSSR(ssrs)) {
          const info = document.createElement("span");
          info.className = "seat-icon seat-icon-info";
          info.textContent = "ℹ";
          icons.appendChild(info);
        }
        if (hasWeaponSSR(ssrs)) {
          const wp = document.createElement("span");
          wp.className = "seat-icon seat-icon-weapon";
          wp.textContent = "🔫";
          icons.appendChild(wp);
        }
        if (hasWheelchairSSR(ssrs)) {
          const wc = document.createElement("span");
          wc.className = "seat-icon seat-icon-wheelchair";
          wc.textContent = "♿";
          icons.appendChild(wc);
        }
        if (icons.children.length) el.appendChild(icons);
      }

      el.addEventListener("click", () => {
        if (opts.code === "JUMP") { openJumpseatPassenger(f); return; }
        seatmapGrid.querySelectorAll(".seat.selected").forEach((n) => n.classList.remove("selected"));
        el.classList.add("selected");
        if (!pax) {
          seatmapInfo.innerHTML = `<div><strong>${code}</strong></div><div>Empty seat</div>`;
          return;
        }
        const name = `${pax.NamePrefix || ""} ${pax.GivenName || ""} ${pax.Surname || ""}`.replace(/\s+/g, " ").trim();
        const pnr = pax.BookingReferenceID || "-";
        const status = pax.Status || "-";
        const ssr = ssrText(pax) || "—";
        seatmapInfo.innerHTML = `
          <div><strong>${code}</strong></div>
          <div>${escapeHtml(name || "-")}</div>
          <div>PNR: ${pnr}</div>
          <div>Status: ${status}</div>
          <div>SSR: ${ssr}</div>
          ${hasExitRestriction ? `<div class="seatmap-conflict">Emergency-exit restriction: this passenger's type or SSR is not permitted in this seat.</div>` : ""}
        `;
      });
      return el;
    }

    function renderSeatBagCell(allocation) {
      const el = document.createElement("div");
      const seats = allocation.seats || [];
      const conflicts = seats.filter((seat) => paxBySeat[seat]);
      el.className = `seat seat-seatbag${conflicts.length ? " has-conflict" : ""}`;
      el.dataset.seats = seats.join(",");
      el.title = `Seat bag: ${seats.join(" + ")}`;
      el.innerHTML = `<span>Seat Bag</span><small>${Number(allocation.freight_kg || 0).toFixed(1)} kg</small>`;
      el.addEventListener("click", () => {
        seatmapGrid.querySelectorAll(".seat.selected").forEach((n) => n.classList.remove("selected"));
        el.classList.add("selected");
        seatmapInfo.innerHTML = `
          <div><strong>${escapeHtml(seats.join(" + "))}</strong></div>
          <div>Seat bag cargo: ${Number(allocation.freight_kg || 0).toFixed(1)} kg</div>
          ${conflicts.length ? `<div class="seatmap-conflict">Passenger assigned to ${escapeHtml(conflicts.join(", "))}. Move the seat bag before submitting to APG.</div>` : ""}
        `;
      });
      return el;
    }

    function appendSeatCells(block, rowNum, columns) {
      const availableSeats = new Set(columns.map((column) => `${rowNum}${column}`));
      const rendered = new Set();
      columns.forEach((column) => {
        const code = `${rowNum}${column}`;
        if (rendered.has(code)) return;
        const allocation = seatBagBySeat.get(code);
        const bagSeats = allocation?.seats || [];
        if (allocation && bagSeats.every((seat) => availableSeats.has(seat))) {
          block.appendChild(renderSeatBagCell(allocation));
          bagSeats.forEach((seat) => rendered.add(seat));
        } else {
          block.appendChild(renderSeatCell(rowNum, column));
          rendered.add(code);
        }
      });
    }

    function makeSeatPlaceholder() {
      const ghost = document.createElement("div");
      ghost.className = "seat seat-placeholder";
      ghost.setAttribute("aria-hidden", "true");
      return ghost;
    }

    function renderJumpSeatRow() {
      const row = document.createElement("div");
      row.className = "seat-row jump-seat-row";
      row.innerHTML = '<div class="seat-label"></div>';

      const left = document.createElement("div");
      left.className = "seat-block";
      left.appendChild(makeSeatPlaceholder());
      row.appendChild(left);

      const aisle = document.createElement("div");
      aisle.className = "seat-aisle seat-aisle-jump";
      aisle.appendChild(renderSeatCell(0, "J", { code: "JUMP", label: "JS", className: "seat-jump" }));
      row.appendChild(aisle);

      const right = document.createElement("div");
      right.className = "seat-block";
      right.appendChild(makeSeatPlaceholder());
      row.appendChild(right);

      seatmapGrid.appendChild(row);
    }

    if (cfg.jumpSeat) renderJumpSeatRow();

    cfg.rows.forEach((rowNum) => {
      const row = document.createElement("div");
      row.className = "seat-row";
      row.innerHTML = `<div class="seat-label">${rowNum}</div>`;

      if (cfg.rowSeats?.[rowNum]) {
        if (cfg.layoutKey === "SAAB_CIZ" && rowNum === 11 && cfg.rowSeats[rowNum].left.length === 2 && cfg.rowSeats[rowNum].right.length === 2) row.classList.add("saab-four-seat-last-row");
        const left = document.createElement("div"); left.className = "seat-block";
        appendSeatCells(left, rowNum, cfg.rowSeats[rowNum].left); row.appendChild(left);
        const aisle = document.createElement("div"); aisle.className = "seat-aisle"; row.appendChild(aisle);
        const right = document.createElement("div"); right.className = "seat-block";
        appendSeatCells(right, rowNum, cfg.rowSeats[rowNum].right); row.appendChild(right);
        seatmapGrid.appendChild(row); return;
      }

      if (cfg.hasRow0C && rowNum === 0) {
        const left = document.createElement("div");
        left.className = "seat-block";
        left.appendChild(makeSeatPlaceholder());
        left.appendChild(makeSeatPlaceholder());
        row.appendChild(left);

        const aisle = document.createElement("div");
        aisle.className = "seat-aisle";
        row.appendChild(aisle);

        const right = document.createElement("div");
        right.className = "seat-block";
        right.appendChild(renderSeatCell(rowNum, "C"));
        row.appendChild(right);
        seatmapGrid.appendChild(row);
        return;
      }

      const isLastRow4Inline = cfg.lastRowMode === "4-inline" && rowNum === cfg.rows[cfg.rows.length - 1];
      const isCustomLastRow = cfg.lastRowSeats && rowNum === cfg.rows[cfg.rows.length - 1];
      if (isCustomLastRow) {
        const left = document.createElement("div");
        left.className = "seat-block";
        appendSeatCells(left, rowNum, cfg.lastRowSeats.left);
        row.appendChild(left);
        const aisle = document.createElement("div");
        aisle.className = "seat-aisle";
        row.appendChild(aisle);
        const right = document.createElement("div");
        right.className = "seat-block";
        appendSeatCells(right, rowNum, cfg.lastRowSeats.right);
        row.appendChild(right);
        seatmapGrid.appendChild(row);
        return;
      }
      if (isLastRow4Inline) {
        const block = document.createElement("div");
        block.className = "seat-block seat-block-inline-4";
        appendSeatCells(block, rowNum, ["A", "B", "C", "D"]);
        row.appendChild(block);
        seatmapGrid.appendChild(row);
        return;
      }

      const left = document.createElement("div");
      left.className = "seat-block";
      appendSeatCells(left, rowNum, cfg.left);
      row.appendChild(left);
      const aisle = document.createElement("div");
      aisle.className = "seat-aisle";
      row.appendChild(aisle);
      const right = document.createElement("div");
      right.className = "seat-block";
      appendSeatCells(right, rowNum, cfg.right);
      row.appendChild(right);
      seatmapGrid.appendChild(row);
    });

    renderSeatmapWarnings();
    if (!seatmapDialog.open) seatmapDialog.showModal();
  }

  function ssrText(p) {
    const list = Array.isArray(p.Ssrs) ? p.Ssrs : [];
    if (!list.length) return "";
    return list.map((s) => {
      const code = s.Code || "";
      const free = s.FreeText || "";
      return free ? `${code} (${free})` : code;
    }).join(", ");
  }

  function paxName(p) {
    return `${p.NamePrefix || ""} ${p.GivenName || ""} ${p.Surname || ""}`.replace(/\s+/g, " ").trim();
  }

  function seatSortValue(seat) {
    const s = String(seat || "").toUpperCase().trim();
    const m = s.match(/^(\d+)([A-Z])?$/);
    if (!m) return 99999;
    const row = Number(m[1]);
    const col = (m[2] || "Z").charCodeAt(0) - 65;
    return row * 100 + col;
  }


  async function openPassengerList() {
    const f = selectedFlight;
    if (!f || !paxDialog || !paxTbody) return;
    const code = flightCode(f);
    paxTitle.textContent = `Passenger List - ${code} ${f.dep || ""}-${f.ades || ""}`;
    let assignment = null;
    try { assignment = await fetchPersistedCargoAllocation(f); } catch (err) { alert(err.message || String(err)); return; }
    const pax = Array.isArray(f.pax_list) ? [...f.pax_list] : [];
    if (assignment?.jumpseat_occupied && !assignment.jumpseat_passenger && assignment.jumpseat_name) pax.push({ GivenName: assignment.jumpseat_name, Seat: "JS", BookingReferenceID: "Manual" });
    pax.sort((a, b) => seatSortValue(a.Seat || a.SeatNumber) - seatSortValue(b.Seat || b.SeatNumber));
    paxTbody.innerHTML = "";
    if (!pax.length) {
      paxTbody.innerHTML = '<tr><td colspan="8">No passengers found for this flight.</td></tr>';
      paxDialog.showModal();
      return;
    }
    for (const p of pax) {
      const porg = String(p.__manifest_origin || f.dep || "").toUpperCase();
      const pdst = String(p.__manifest_dest || f.ades || "").toUpperCase();
      const proute = `${porg || "-"}-${pdst || "-"}`;
      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td>${escapeHtml(String(p.Seat || p.SeatNumber || ""))}${assignment?.jumpseat_passenger && ["BookingReferenceID", "NamePrefix", "GivenName", "Surname", "DateOfBirth"].every((k) => !assignment.jumpseat_passenger[k] || String(p[k] || "").trim().toUpperCase() === assignment.jumpseat_passenger[k]) ? " (JS)" : ""}</td>
        <td>${escapeHtml(paxName(p))}</td>
        <td>${proute}</td>
        <td>${p.PassengerType || ""}</td>
        <td>${p.Status || ""}</td>
        <td>${p.BaggageWeight || 0}</td>
        <td>${p.BookingReferenceID || ""}</td>
        <td>${ssrText(p)}</td>
      `;
      paxTbody.appendChild(tr);
    }
    paxDialog.showModal();
  }

  function applyTheme(theme) {
    document.body.setAttribute("data-theme", theme);
    const useLightMode = theme === "dark";
    const label = useLightMode ? "Switch to light mode" : "Switch to dark mode";
    themeBtn.innerHTML = `<span aria-hidden="true">${useLightMode ? "☀" : "☾"}</span>`;
    themeBtn.setAttribute("aria-label", label);
    themeBtn.setAttribute("title", label);
    localStorage.setItem("new_gantt_theme", theme);
  }

  const seatBagAircraftConfigs = [
    { key: "ATR72", name: "ATR 72 (ZK-MCO / ZK-MCU)", rows: Array.from({ length: 17 }, (_, i) => i + 1), columns: ["A", "B", "C", "D"] },
    { key: "SAAB340", name: "Saab 340", rows: Array.from({ length: 11 }, (_, i) => i + 1), columns: ["A", "B", "C"] },
    { key: "SAAB_CIT", name: "Saab 340 (ZK-CIT)", rows: [0, ...Array.from({ length: 11 }, (_, i) => i + 1)], columns: ["A", "B", "C"] },
    { key: "SAAB_CIZ", name: "Saab 340B (ZK-CIZ / ZK-CIY / ZK-KRA)", rows: Array.from({ length: 11 }, (_, i) => i + 1), columns: ["A", "B", "C"] },
  ];
  let seatBagExitSeats = {};
  let seatmapLayouts = {};
  let seatmapCustomRegistrations = {};
  let exitSeatRestrictions = { passenger_types: ["CH", "CHD", "INF", "UMNR"], ssr_codes: ["UMNR", "INFT"] };

  function applySeatmapConfig(data) {
    seatBagExitSeats = data.exit_seats || {};
    seatmapLayouts = data.layouts || {};
    seatmapCustomRegistrations = data.custom_registrations || {};
    exitSeatRestrictions = data.exit_restrictions || exitSeatRestrictions;
  }

  function renderSeatmapConfigRegistrations() {
    if (!seatmapConfigRegistrations) return;
    const labels = { ATR72: "ATR 72", SAAB340: "Saab 340", SAAB_CIT: "Saab 340 (CIT layout)", SAAB_CIZ: "Saab 340B (CIZ layout)" };
    const entries = Object.entries(seatmapCustomRegistrations).sort(([a], [b]) => a.localeCompare(b));
    seatmapConfigRegistrations.innerHTML = entries.length ? entries.map(([reg, layout]) => `<span class="seatmap-config-registration"><b>${escapeHtml(reg)}</b> ${escapeHtml(labels[layout] || layout)} <button type="button" data-remove-seatmap-reg="${escapeHtml(reg)}" aria-label="Remove ${escapeHtml(reg)}">×</button></span>`).join("") : `<span class="muted">No additional registrations configured.</span>`;
    seatmapConfigRegistrations.querySelectorAll("[data-remove-seatmap-reg]").forEach((button) => button.addEventListener("click", () => {
      delete seatmapCustomRegistrations[button.dataset.removeSeatmapReg];
      renderSeatmapConfigRegistrations();
    }));
  }

  function renderExitRestrictionControls() {
    const types = new Set(exitSeatRestrictions.passenger_types || []);
    if (exitRestrictChild) exitRestrictChild.checked = types.has("CH") || types.has("CHD");
    if (exitRestrictUmnr) exitRestrictUmnr.checked = types.has("UMNR");
    if (exitRestrictInfant) exitRestrictInfant.checked = types.has("INF");
    if (exitRestrictSsrs) exitRestrictSsrs.value = (exitSeatRestrictions.ssr_codes || []).join(", ");
  }

  function renderSeatBagConfigMaps() {
    if (!seatBagConfigMaps) return;
    seatBagConfigMaps.innerHTML = seatBagAircraftConfigs.map((cfg) => {
      const rows = seatmapLayouts[cfg.key] || {};
      return `<section class="seat-bag-config-map" data-aircraft-key="${cfg.key}">
        <h4>${escapeHtml(cfg.name)}</h4><p>Edit seat letters on each side of the aisle. Click a seat to mark it as an emergency exit. Changes apply to all registrations using this layout.</p>
        <div class="seat-bag-config-rows">${Object.keys(rows).sort((a, b) => Number(a) - Number(b)).map((row) => {
          const sides = rows[row];
          const buttons = [...sides.left, ...sides.right].map((column) => { const seat = `${row}${column}`; const isExit = (seatBagExitSeats[cfg.key] || []).includes(seat); return `<button type="button" class="seat-bag-config-seat ${isExit ? "is-exit" : ""}" data-exit-seat="${seat}" aria-pressed="${isExit}">${seat}</button>`; }).join("");
          return `<div class="seatmap-edit-row" data-row="${row}"><b>${row}</b><label>Left <input data-seat-side="left" value="${escapeHtml(sides.left.join(""))}" aria-label="Row ${row} left seats" maxlength="4"></label><label>Right <input data-seat-side="right" value="${escapeHtml(sides.right.join(""))}" aria-label="Row ${row} right seats" maxlength="4"></label><button type="button" data-remove-row aria-label="Remove row ${row}">?</button><div class="seat-bag-config-seats">${buttons}</div></div>`;
        }).join("")}</div><div class="seatmap-add-row"><input type="number" min="0" max="99" placeholder="Row" aria-label="New row number" data-new-row><button type="button" data-add-row>Add row</button></div>
      </section>`;
    }).join("");
    seatBagConfigMaps.querySelectorAll("[data-seat-side]").forEach((input) => input.addEventListener("change", () => {
      const section = input.closest("[data-aircraft-key]"); const row = input.closest("[data-row]").dataset.row;
      const sides = seatmapLayouts[section.dataset.aircraftKey][row];
      const value = input.value.toUpperCase().replace(/[^A-Z]/g, "").split("");
      const other = input.dataset.seatSide === "left" ? sides.right : sides.left;
      if (new Set([...value, ...other]).size !== value.length + other.length || !value.length && !other.length) { seatBagConfigStatus.textContent = "Each row needs unique seat letters and at least one seat."; input.value = sides[input.dataset.seatSide].join(""); return; }
      sides[input.dataset.seatSide] = value; seatBagConfigStatus.textContent = "Layout changed ? save to apply."; renderSeatBagConfigMaps();
    }));
    seatBagConfigMaps.querySelectorAll("[data-remove-row]").forEach((button) => button.addEventListener("click", () => {
      const key = button.closest("[data-aircraft-key]").dataset.aircraftKey; const row = button.closest("[data-row]").dataset.row;
      if (Object.keys(seatmapLayouts[key]).length <= 1) { seatBagConfigStatus.textContent = "A layout must have at least one row."; return; }
      delete seatmapLayouts[key][row]; seatBagConfigStatus.textContent = "Layout changed ? save to apply."; renderSeatBagConfigMaps();
    }));
    seatBagConfigMaps.querySelectorAll("[data-add-row]").forEach((button) => button.addEventListener("click", () => {
      const section = button.closest("[data-aircraft-key]"); const input = section.querySelector("[data-new-row]"); const raw = input.value;
      if (!/^(0|[1-9][0-9]?)$/.test(raw) || seatmapLayouts[section.dataset.aircraftKey][raw]) { seatBagConfigStatus.textContent = "Enter a new row number from 0 to 99."; return; }
      seatmapLayouts[section.dataset.aircraftKey][raw] = { left: ["A"], right: ["B", "C"] }; seatBagConfigStatus.textContent = "Row added ? edit its seats and save."; renderSeatBagConfigMaps();
    }));
    seatBagConfigMaps.querySelectorAll("[data-exit-seat]").forEach((button) => button.addEventListener("click", () => {
      const key = button.closest("[data-aircraft-key]").dataset.aircraftKey; const seat = button.dataset.exitSeat;
      const seats = new Set(seatBagExitSeats[key] || []); seats.has(seat) ? seats.delete(seat) : seats.add(seat);
      seatBagExitSeats[key] = [...seats]; renderSeatBagConfigMaps();
    }));
  }

  async function openSeatBagConfig() {
    if (!seatBagConfigDialog || !seatBagExitRowsUrl) return;
    seatBagConfigStatus.textContent = "Loading...";
    seatBagConfigDialog.showModal();
    try {
      const resp = await fetch(seatBagExitRowsUrl);
      const data = await resp.json();
      if (!resp.ok || data.ok === false) throw new Error(data.error || "Unable to load emergency-exit seats");
      applySeatmapConfig(data);
      renderSeatBagConfigMaps();
      renderSeatmapConfigRegistrations();
      renderExitRestrictionControls();
      seatBagConfigStatus.textContent = "";
    } catch (err) { seatBagConfigStatus.textContent = err.message || String(err); }
  }

  function setupAutoRefresh() {
    if (timer) clearInterval(timer);
    if (autoRefresh.checked) timer = setInterval(() => loadData({ showSpinner: false }), 60000);
  }

  function setupLiveNowTimer() {
    if (liveNowTimer) clearInterval(liveNowTimer);
    liveNowTimer = setInterval(updateLiveNowBar, 30000);
  }

  rowsEl.addEventListener("scroll", () => {
    if (axisScrollEl) axisScrollEl.scrollLeft = rowsEl.scrollLeft;
    updateLiveNowBar();
  });

  rowsEl.addEventListener("mousemove", (ev) => {
    if (!crosshairToggle || !crosshairToggle.checked || !boardEl || !crosshairV || !crosshairH) return;
    const boardRect = boardEl.getBoundingClientRect();
    const labelWidth = getRowLabelWidth();
    const x = ev.clientX - boardRect.left;
    const y = ev.clientY - boardRect.top;
    if (x < labelWidth || y < 0 || y > boardRect.height) {
      hideCrosshairs();
      return;
    }
    crosshairV.style.left = `${x}px`;
    crosshairH.style.top = `${y}px`;
    crosshairH.style.left = `${labelWidth}px`;
    crosshairV.hidden = false;
    crosshairH.hidden = false;
  });

  rowsEl.addEventListener("mouseleave", hideCrosshairs);
  if (boardEl) boardEl.addEventListener("mouseleave", hideCrosshairs);

  refreshBtn.addEventListener("click", () => {
    if (isBriefingView && !crewCodeInput?.value.trim()) {
      crewSearchStatus.textContent = "Enter your EMP crew code before refreshing.";
      crewCodeInput?.focus();
      return;
    }
    loadData({ showSpinner: true, force: true });
  });
  if (crewSearchForm) crewSearchForm.addEventListener("submit", (event) => {
    event.preventDefault();
    if (!crewCodeInput?.value.trim()) {
      findCrewBriefingFlights();
      return;
    }
    const requestedDays = Math.max(1, Math.min(7, Number(crewSearchDays?.value || 2)));
    const runSearch = flightDataReady && briefingLoadedDays === requestedDays
      ? findCrewBriefingFlights()
      : loadData({ showSpinner: true, force: false });
    runSearch.catch((err) => {
      if (crewSearchStatus) crewSearchStatus.textContent = err.message || "Unable to load crew assignments.";
    });
  });
  if (backToFlightsBtn) backToFlightsBtn.addEventListener("click", () => {
    const openItem = briefingFlights?.querySelector(".briefing-list-item.is-open");
    setDetail(null);
    openItem?.classList.remove("is-open");
    openItem?.querySelector(".briefing-flight-card")?.setAttribute("aria-expanded", "false");
    openItem?.scrollIntoView({ behavior: "smooth", block: "center" });
  });
  window.addEventListener("beforeinstallprompt", (event) => {
    if (!isBriefingView) return;
    event.preventDefault();
    deferredInstallPrompt = event;
    if (installBriefingBtn) installBriefingBtn.hidden = false;
  });
  if (installBriefingBtn) installBriefingBtn.addEventListener("click", async () => {
    if (!deferredInstallPrompt) return;
    deferredInstallPrompt.prompt();
    await deferredInstallPrompt.userChoice;
    deferredInstallPrompt = null;
    installBriefingBtn.hidden = true;
  });
  window.addEventListener("offline", () => {
    briefingOfflineMode = true;
    updateBriefingFreshness();
  });
  window.addEventListener("online", () => {
    briefingOfflineMode = false;
    updateBriefingFreshness();
  });
  if (locationFilter) {
    selectedLocationFilter = normalizeStationCode(localStorage.getItem(LOCATION_FILTER_STORAGE_KEY) || "");
    locationFilter.addEventListener("change", () => {
      selectedLocationFilter = normalizeStationCode(locationFilter.value);
      if (selectedLocationFilter) localStorage.setItem(LOCATION_FILTER_STORAGE_KEY, selectedLocationFilter);
      else localStorage.removeItem(LOCATION_FILTER_STORAGE_KEY);
      updateStats();
      renderRows();
      const visibleIds = new Set(getVisibleFlights().map((f) => String(f.envision_flight_id)));
      if (!selectedFlight || !visibleIds.has(String(selectedFlight.envision_flight_id))) {
        setDetail(null);
      } else {
        setDetail(findSelectedFlight());
      }
    });
  }
  if (zoomInBtn) {
    zoomInBtn.addEventListener("click", () => {
      hasUserZoom = true;
      pxPerMinute = Math.min(4, +(pxPerMinute + 0.2).toFixed(2));
      applyTimelineScale();
      buildAxis();
      renderRows();
      updateLiveNowBar();
    });
  }
  if (zoomOutBtn) {
    zoomOutBtn.addEventListener("click", () => {
      hasUserZoom = true;
      pxPerMinute = Math.max(0.7, +(pxPerMinute - 0.2).toFixed(2));
      applyTimelineScale();
      buildAxis();
      renderRows();
      updateLiveNowBar();
    });
  }
  dayInput.addEventListener("change", () => {
    hasUserZoom = false;
    if (isBriefingView) {
      flights = [];
      flightDataReady = false;
      selectedId = null;
      setDetail(null);
      if (briefingFlights) briefingFlights.innerHTML = "";
      if (crewSearchStatus) crewSearchStatus.textContent = "Starting date changed. Tap Show my flights to search.";
      if (crewSearchBtn) crewSearchBtn.disabled = false;
      return;
    }
    loadData({ showSpinner: true, force: true });
  });
  if (tzSelect) {
    tzSelect.addEventListener("change", () => {
      currentTimeZone = tzSelect.value || "Pacific/Auckland";
      updateTimeWindowFromFlights();
      if (!hasUserZoom) fitPxPerMinuteToViewport();
      applyTimelineScale();
      buildAxis();
      renderRows();
      setDetail(findSelectedFlight());
      updateLiveNowBar();
      localStorage.setItem("new_gantt_tz", currentTimeZone);
    });
  }
  autoRefresh.addEventListener("change", setupAutoRefresh);
  if (crosshairToggle) {
    crosshairToggle.addEventListener("change", () => {
      localStorage.setItem("new_gantt_crosshair", crosshairToggle.checked ? "1" : "0");
      if (!crosshairToggle.checked) hideCrosshairs();
    });
  }
  if (maintenanceToggle) {
    maintenanceToggle.addEventListener("change", () => {
      showMaintenance = !!maintenanceToggle.checked;
      localStorage.setItem("new_gantt_maintenance", showMaintenance ? "1" : "0");
      renderRows();
      if (showMaintenance) preloadRegistrationMaintenance().catch(() => {});
    });
  }
  themeBtn.addEventListener("click", () => applyTheme(document.body.getAttribute("data-theme") === "dark" ? "light" : "dark"));
  window.addEventListener("resize", () => {
    if (hasUserZoom) return;
    fitPxPerMinuteToViewport();
    applyTimelineScale();
    buildAxis();
    renderRows();
    updateLiveNowBar();
  });

  if (btnPreviewManifest) btnPreviewManifest.addEventListener("click", openManifestPreviewDialog);
  if (btnOpenManifestPreview) btnOpenManifestPreview.addEventListener("click", withBusy(btnOpenManifestPreview, "Loading...", previewManifest));
  if (btnCargo) btnCargo.addEventListener("click", withBusy(btnCargo, "Loading...", openCargoDialog));
  if (btnCargoTest) btnCargoTest.addEventListener("click", withBusy(btnCargoTest, "Loading...", openCargoTestDialog));
  if (btnCargoFullscreen) btnCargoFullscreen.addEventListener("click", () => setCargoDialogFullscreen(!cargoDialog?.classList.contains("is-maximised")));
  cargoDialog?.addEventListener("close", () => setCargoDialogFullscreen(false));
  if (btnCargoSave) btnCargoSave.addEventListener("click", async () => {
    btnCargoSave.disabled = true;
    try {
      await saveCargoDialog();
    } catch (err) {
      alert(err.message || String(err));
    } finally {
      btnCargoSave.disabled = false;
    }
  });
  if (btnCargoRefresh) btnCargoRefresh.addEventListener("click", withBusy(btnCargoRefresh, "Refreshing...", refreshCargoDialog));
  if (seatBagConfigBtn) seatBagConfigBtn.addEventListener("click", () => openSeatBagConfig());
  if (addSeatmapConfigReg) addSeatmapConfigReg.addEventListener("click", () => {
    const registration = String(seatmapConfigReg?.value || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
    const layout = seatmapConfigLayout?.value || "";
    if (!/^[A-Z0-9]{3,10}$/.test(registration) || !["ATR72", "SAAB340", "SAAB_CIT", "SAAB_CIZ"].includes(layout)) {
      seatBagConfigStatus.textContent = "Enter a valid registration and layout.";
      return;
    }
    seatmapCustomRegistrations[registration] = layout;
    seatmapConfigReg.value = "";
    seatBagConfigStatus.textContent = "Registration added — save to apply it.";
    renderSeatmapConfigRegistrations();
  });
  if (saveSeatBagConfig) saveSeatBagConfig.addEventListener("click", async () => {
    saveSeatBagConfig.disabled = true;
    seatBagConfigStatus.textContent = "Saving...";
    try {
      const passenger_types = [
        ...(exitRestrictChild?.checked ? ["CH", "CHD"] : []),
        ...(exitRestrictUmnr?.checked ? ["UMNR"] : []),
        ...(exitRestrictInfant?.checked ? ["INF"] : []),
      ];
      const ssr_codes = String(exitRestrictSsrs?.value || "").split(/[,\s]+/).map((code) => code.trim().toUpperCase()).filter(Boolean);
      const resp = await fetch(seatBagExitRowsUrl, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ layouts: seatmapLayouts, exit_seats: seatBagExitSeats, custom_registrations: seatmapCustomRegistrations, exit_restrictions: { passenger_types, ssr_codes } }) });
      const data = await resp.json();
      if (!resp.ok || data.ok === false) throw new Error(data.error || "Unable to save seatmap config");
      applySeatmapConfig(data);
      renderSeatmapConfigRegistrations();
      renderSeatBagConfigMaps();
      seatBagConfigStatus.textContent = "Saved.";
    } catch (err) { seatBagConfigStatus.textContent = err.message || String(err); }
    finally { saveSeatBagConfig.disabled = false; }
  });
  if (seatBagExitRowsUrl) fetch(seatBagExitRowsUrl).then((response) => response.ok ? response.json() : null).then((data) => { if (data?.ok) applySeatmapConfig(data); }).catch(() => {});
  async function openCargoSettings() {
    try {
      const resp = await fetch(freightSettingsUrl);
      const data = await resp.json();
      if (!resp.ok || data.ok === false) throw new Error(data.error || "Unable to load settings");
      seatBagTareKg.value = Number(data.seat_bag_tare_kg ?? 7).toFixed(1);
      jumpseatWeightKg.value = Number(data.jumpseat_weight_kg ?? 86).toFixed(1);
      equipmentSettings = data.equipment || {};
      field19Enabled.checked = Boolean(equipmentSettings.field19_enabled);
      emkWeightKg.value = equipmentSettings.emk_weight_kg ?? "";
      emkThresholdMinutes.value = equipmentSettings.emk_threshold_minutes ?? 120;
      const regs = new Set([...flights.map((f) => String(f.reg || "").toUpperCase().replace(/[^A-Z0-9]/g, "")), ...Object.keys(equipmentSettings.rafts || {})].filter(Boolean));
      raftSettingsRows.innerHTML = [...regs].sort().map((reg) => {
        const item = equipmentSettings.rafts?.[reg] || {};
        return `<div class="cargo-field" data-raft-reg="${escapeHtml(reg)}"><strong>${escapeHtml(reg)}</strong><label>Raft quantity <input data-raft-quantity type="number" min="0" max="100" step="1" value="${item.quantity ?? ""}"></label><label>Weight per raft (kg) <input data-raft-weight type="number" min="0" step="0.1" value="${item.weight_kg ?? ""}"></label><label>Total capacity (people) <input data-raft-capacity type="number" min="0" max="999" step="1" value="${item.capacity ?? ""}"></label></div>`;
      }).join("") || '<p>No aircraft registrations are currently on the board.</p>';
      freightSettingsDialog.showModal();
    } catch (err) { alert(err.message || String(err)); }
  }
  cargoAdminSettingsBtn?.addEventListener("click", openCargoSettings);
  if (saveFreightSettings) saveFreightSettings.addEventListener("click", async () => {
    saveFreightSettings.disabled = true;
    try {
      const rafts = {};
      raftSettingsRows.querySelectorAll("[data-raft-reg]").forEach((row) => {
        const quantity = row.querySelector("[data-raft-quantity]").value;
        const weight = row.querySelector("[data-raft-weight]").value;
        const capacity = row.querySelector("[data-raft-capacity]").value;
        if (quantity !== "" || weight !== "" || capacity !== "") {
          if (quantity === "" || weight === "") throw new Error(`Enter both raft quantity and weight for ${row.dataset.raftReg}.`);
          rafts[row.dataset.raftReg] = { quantity: Number(quantity), weight_kg: Number(weight), capacity: capacity === "" ? null : Number(capacity) };
        }
      });
      const equipment = { rafts, field19_enabled: field19Enabled.checked, emk_weight_kg: emkWeightKg.value === "" ? null : Number(emkWeightKg.value), emk_threshold_minutes: Number(emkThresholdMinutes.value) };
      const resp = await fetch(freightSettingsUrl, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ seat_bag_tare_kg: Number(seatBagTareKg.value), jumpseat_weight_kg: Number(jumpseatWeightKg.value), equipment }) });
      const data = await resp.json();
      if (!resp.ok || data.ok === false) throw new Error(data.error || "Unable to save settings");
      equipmentSettings = data.equipment || {};
      freightSettingsDialog.close();
      if (selectedFlight) {
        selectedFlight.freightAllocationLoaded = false;
        await populateFreightAllocation(selectedFlight, true);
        renderCargoEditor(selectedFlight);
      }
    } catch (err) { alert(err.message || String(err)); }
    finally { saveFreightSettings.disabled = false; }
  });
  if (seatBagFreightKg) {
    seatBagFreightKg.addEventListener("input", updateSeatBagModalCalculation);
    seatBagFreightKg.addEventListener("keydown", (event) => {
      if (event.key !== "Enter") return;
      event.preventDefault();
      if (seatBagFreightKg.reportValidity() && !saveSeatBagWeight.disabled) saveSeatBagWeight.click();
    });
  }
  if (saveSeatBagWeight) saveSeatBagWeight.addEventListener("click", async () => {
    const f = seatBagWeightFlight;
    if (!f || !seatBagFreightKg.reportValidity()) return;
    if (seatBagWeightMode === "hold") {
      if (!freightHoldWeightRow) return;
      freightHoldWeightRow.freight_kg = Math.max(0, Number(seatBagFreightKg.value || 0));
      cacheCargoAllocationsForFlight(f);
      saveSeatBagWeight.disabled = true;
      try {
        await persistCargoAllocation(f);
        seatBagWeightDialog.close();
        if (selectedFlight === f) {
          updateCargoEditorSummary(f);
          renderCargoWeightsSummary(f);
          renderCargoEditor(f);
        }
      } catch (err) { alert(err.message || String(err)); }
      finally { saveSeatBagWeight.disabled = false; }
      return;
    }
    if (seatBagWeightSeatCodes.length !== 2) return;
    const conflicts = seatBagPassengerConflicts(f, seatBagWeightSeatCodes);
    if (conflicts.length) return alert(`Passenger assigned to ${conflicts.join(", ")}. Remove or move the seat bag first.`);
    const restricted = seatBagRestrictedPax(f, seatBagWeightSeatCodes);
    if (restricted.length) return alert(`Child, UMNR, or infant assigned to ${restricted.join(", ")}. Seat bags are not permitted in this row.`);
    const front = seatBagFrontConflicts(f, seatBagWeightSeatCodes);
    if (front.length && !seatBagOverride.checked) return alert(`Passenger seated immediately in front at ${front.join(", ")}. Tick the override to continue.`);
    saveSeatBagWeight.disabled = true;
    try {
      const freightKg = Math.max(0, Number(seatBagFreightKg.value || 0));
      const allocations = (f.freightAllocation?.allocations || []).filter((item) => item.id !== seatBagEditingId).map((item) => ({ seats: item.seats, freight_kg: item.freight_kg, override: item.override }));
      allocations.push({ seats: seatBagWeightSeatCodes, freight_kg: freightKg, override: Boolean(seatBagOverride.checked) });
      const resp = await fetch(freightUrl(f), { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ allocations, aircraft_type: f.aircraft_type || "", reg: f.reg || "", expected_revision: Number(f.freightAllocation?.revision || 0) }) });
      const data = await resp.json();
      if (resp.status === 409 || data.stale) {
        f.cargoAllocationStale = true;
        if (selectedFlight === f) renderCargoEditor(f);
        throw new Error(data.error || "Seat-bag data was updated on another device. Refresh before saving.");
      }
      if (!resp.ok || data.ok === false) throw new Error(data.error || "Unable to save seat bag");
      f.freightAllocation = data;
      seatBagWeightDialog.close();
      if (selectedFlight === f) {
        renderCargoEditor(f);
        renderCargoWeightsSummary(f);
      }
    } catch (err) { alert(err.message || String(err)); }
    finally { saveSeatBagWeight.disabled = false; }
  });
  if (removeSeatBag) removeSeatBag.addEventListener("click", async () => {
    const f = seatBagWeightFlight;
    if (!f) return;
    removeSeatBag.disabled = true;
    try {
      const allocations = (f.freightAllocation?.allocations || []).filter((item) => item.id !== seatBagEditingId).map((item) => ({ seats: item.seats, freight_kg: item.freight_kg, override: item.override }));
      const resp = await fetch(freightUrl(f), { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ allocations, aircraft_type: f.aircraft_type || "", reg: f.reg || "", expected_revision: Number(f.freightAllocation?.revision || 0) }) });
      const data = await resp.json();
      if (resp.status === 409 || data.stale) {
        f.cargoAllocationStale = true;
        if (selectedFlight === f) renderCargoEditor(f);
        throw new Error(data.error || "Seat-bag data was updated on another device. Refresh before removing it.");
      }
      if (!resp.ok || data.ok === false) throw new Error(data.error || "Unable to remove seat bag");
      f.freightAllocation = data;
      seatBagWeightDialog.close();
      if (selectedFlight === f) {
        renderCargoEditor(f);
        renderCargoWeightsSummary(f);
      }
    } catch (err) { alert(err.message || String(err)); }
    finally { removeSeatBag.disabled = false; }
  });
  if (btnPaxList) btnPaxList.addEventListener("click", openPassengerList);
  if (syncPaxBtn) syncPaxBtn.addEventListener("click", withBusy(syncPaxBtn, "Syncing...", runPassengerSyncTest));
  if (btnSubmitApg) btnSubmitApg.addEventListener("click", withBusy(btnSubmitApg, "Submitting...", submitToApg));
  if (btnResetApg) btnResetApg.addEventListener("click", withBusy(btnResetApg, "Resetting...", resetApgPassengers));
  if (btnSeatmap) btnSeatmap.addEventListener("click", () => openSeatmap());
  if (btnMovementMsg) btnMovementMsg.addEventListener("click", openMovementDialog);
  if (btnCharterManifest) btnCharterManifest.addEventListener("click", openCharterManifestDialog);
  if (btnAddCharterPax) btnAddCharterPax.addEventListener("click", () => {
    charterManifestRows.push(newEmptyCharterRow(charterManifestFlight || selectedFlight));
    renderCharterManifestRows();
  });
  if (btnUploadCharterManifest) {
    btnUploadCharterManifest.addEventListener("click", withBusy(btnUploadCharterManifest, "Uploading...", async () => {
      try {
        await uploadCharterManifest();
      } catch (err) {
        setCharterManifestStatus(err.message || "Manifest upload failed.", true);
      }
    }));
  }
  if (btnSaveCharterManifest) {
    btnSaveCharterManifest.addEventListener("click", withBusy(btnSaveCharterManifest, "Saving...", async () => {
      try {
        await saveCharterManifest();
      } catch (err) {
        setCharterManifestStatus(err.message || "Manifest save failed.", true);
      }
    }));
  }
  if (mvModeDep) mvModeDep.addEventListener("click", () => setMovementMode("dep"));
  if (mvModeArr) mvModeArr.addEventListener("click", () => setMovementMode("arr"));
  if (mvAddDelay) mvAddDelay.addEventListener("click", () => addMovementDelayRow());
  if (mlOk) mlOk.addEventListener("click", () => saveModifyLegRemark({ closeOnDone: true }));
  if (mlPrev) {
    mlPrev.addEventListener("click", async () => {
      const prev = adjacentFlightForModifyLeg(-1);
      if (!prev) return;
      selectedId = prev.envision_flight_id;
      setDetail(prev);
      renderRows();
      await openModifyLegDialog(prev);
    });
  }
  if (mlNext) {
    mlNext.addEventListener("click", async () => {
      const next = adjacentFlightForModifyLeg(1);
      if (!next) return;
      selectedId = next.envision_flight_id;
      setDetail(next);
      renderRows();
      await openModifyLegDialog(next);
    });
  }
  if (mvOffblocks) mvOffblocks.addEventListener("input", recalcMovementDelay);
  if (flightEditAction) flightEditAction.addEventListener("change", refreshEditFormFromAction);
  if (flightEditSubmit) flightEditSubmit.addEventListener("click", submitFlightEdit);
  if (movementSubmit) movementSubmit.addEventListener("click", submitMovementMessage);

  async function initializeGanttPage() {
    applyTimelineScale();
    buildAxis();
    applyTheme(localStorage.getItem("new_gantt_theme") || "light");
    currentTimeZone = localStorage.getItem("new_gantt_tz") || "Pacific/Auckland";
    if (tzSelect) tzSelect.value = currentTimeZone;
    if (crosshairToggle) crosshairToggle.checked = localStorage.getItem("new_gantt_crosshair") === "1";
    showMaintenance = localStorage.getItem("new_gantt_maintenance") === "1";
    if (maintenanceToggle) maintenanceToggle.checked = showMaintenance;
    if (isBriefingView && autoRefresh) autoRefresh.checked = false;
    setupAutoRefresh();
    setupLiveNowTimer();
    setupCargoRevisionTimer();
    setActionsEnabled(false);
    applyCabinCrewRestriction(isCabinCrewRestricted);
    // Preserve an Operations user's deliberate crew search when returning from
    // a linked charter brief.  Fall back to their own EMP code only on the
    // first visit, when there is no remembered search.
    if (isBriefingView && crewCodeInput) crewCodeInput.value = localStorage.getItem("crew_briefing_code") || signedInCrewCode || "";
    if (isBriefingView && "serviceWorker" in navigator && app.dataset.serviceWorkerUrl) {
      navigator.serviceWorker.register(app.dataset.serviceWorkerUrl).catch((err) => console.warn("Crew briefing service worker unavailable", err));
    }
    updateLiveNowBar();
    await ensureEnvisionEnvironment();
    if (isBriefingView) {
      flightDataReady = false;
      if (crewSearchBtn) crewSearchBtn.disabled = false;
      if (crewCodeInput?.value.trim()) {
        if (crewSearchStatus) crewSearchStatus.textContent = "Loading crew roster…";
        await loadData({ showSpinner: true, force: true });
        return;
      }
      if (crewSearchStatus) crewSearchStatus.textContent = "Enter your EMP crew code, then tap Show my flights.";
      crewCodeInput?.focus();
      return;
    }
    await loadData({ showSpinner: true, force: true });
  }

  initializeGanttPage().catch((err) => {
    console.error(err);
    alert(err.message || "Unable to initialize Live Gantt.");
  });
})();
