const apiStatus = document.getElementById("apiStatus");

const forecastLog = document.getElementById("forecastLog");
const planLog = document.getElementById("planLog");
const etlLog = document.getElementById("etlLog");
const evalLog = document.getElementById("evalLog");

const currentCi = document.getElementById("currentCi");
const currentCiHint = document.getElementById("currentCiHint");
const forecastCount = document.getElementById("forecastCount");
const forecastRangeHint = document.getElementById("forecastRangeHint");
const forecastWindowSizeInput = document.getElementById("forecastWindowSize");

const runsTableBody = document.querySelector("#runsTable tbody");
const plansTableBody = document.querySelector("#plansTable tbody");
const experimentsTableBody = document.querySelector("#experimentsTable tbody");
const overallEvaluationTableBody = document.querySelector("#overallEvaluationTable tbody");
const policyInterpretationTitle = document.getElementById("policyInterpretationTitle");
const policyInterpretationBody = document.getElementById("policyInterpretationBody");

const ciReduction = document.getElementById("ciReduction");
const ciPair = document.getElementById("ciPair");
const co2Saved = document.getElementById("co2Saved");
const co2Hint = document.getElementById("co2Hint");
const slackValue = document.getElementById("slackValue");
const slackHint = document.getElementById("slackHint");
const overallEvalCount = document.getElementById("overallEvalCount");
const overallEvalPolicies = document.getElementById("overallEvalPolicies");
const overallAvgSaved = document.getElementById("overallAvgSaved");
const overallAvgCiReduction = document.getElementById("overallAvgCiReduction");
const overallTotalSaved = document.getElementById("overallTotalSaved");
const overallMatchedBaseline = document.getElementById("overallMatchedBaseline");
const overallBestWorst = document.getElementById("overallBestWorst");
const overallSlackDelay = document.getElementById("overallSlackDelay");
const liveExecStatus = document.getElementById("liveExecStatus");
const liveExecStatusHint = document.getElementById("liveExecStatusHint");
const liveExecMode = document.getElementById("liveExecMode");
const liveExecModeHint = document.getElementById("liveExecModeHint");
const liveExecStage = document.getElementById("liveExecStage");
const liveExecStageHint = document.getElementById("liveExecStageHint");
const liveExecProgress = document.getElementById("liveExecProgress");
const liveExecProgressHint = document.getElementById("liveExecProgressHint");
const liveExecutionBar = document.getElementById("liveExecutionBar");
const liveExecutionHint = document.getElementById("liveExecutionHint");

let forecastChart;
let forecastRows = [];
let forecastShowAll = false;
let forecastWindowStart = 0;
let activeExecutionId = null;
let executionPoller = null;
let lastExecutionLogCount = 0;
let executionPollBusy = false;

function log(el, msg) {
  const t = new Date().toISOString();
  el.textContent = `[${t}] ${msg}\n` + (el.textContent || "");
}

function bind(id, fn) {
  const el = document.getElementById(id);
  if (!el) return;
  el.addEventListener("click", fn);
}

async function safeJson(res) {
  const txt = await res.text();
  try { return JSON.parse(txt); }
  catch { return { status: "error", message: "Non-JSON response", detail: txt }; }
}

async function apiGet(url) {
  const res = await fetch(url);
  const j = await safeJson(res);
  if (!res.ok || j.status === "error") throw new Error(j.detail || j.message || `GET failed: ${url}`);
  return j.data;
}

async function apiPost(url, body = null) {
  const opts = { method: "POST", headers: {} };
  if (body !== null) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const res = await fetch(url, opts);
  const j = await safeJson(res);
  if (!res.ok || j.status === "error") throw new Error(j.detail || j.message || `POST failed: ${url}`);
  return j.data;
}

function setApiStatus(ok) {
  apiStatus.textContent = ok ? "API: online" : "API: offline";
  apiStatus.style.color = ok ? "#2dd4bf" : "#fb7185";
}

async function checkApi() {
  try {
    await apiGet("/api/forecast?limit=1");
    setApiStatus(true);
  } catch {
    setApiStatus(false);
  }
}

function getSelectedPlanJobs() {
  const jobs = [];
  if (document.getElementById("chkBronze").checked) jobs.push("bronze_ingest_hourly");
  if (document.getElementById("chkSilver").checked) jobs.push("silver_clean_hourly");
  if (document.getElementById("chkGold").checked) jobs.push("gold_daily_aggregate");
  return jobs;
}

function getWorkloadHours() {
  const raw = Number(document.getElementById("workloadHours").value || 1);
  return Math.max(1, Math.min(168, Math.floor(raw || 1)));
}

function getPlanPolicy() {
  return document.getElementById("planPolicy").value;
}

function dtLocalToZulu(dtLocal) {
  return dtLocal ? `${dtLocal}:00Z` : null;
}

function fmtTs(value) {
  if (!value) return "";
  return new Date(value).toISOString().replace("T", " ").slice(0, 19);
}

function fmtNum(value, digits = 2) {
  if (value == null || value === "") return "";
  return Number(value).toFixed(digits);
}

function numOrNull(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function getForecastWindowSize() {
  const raw = Number(forecastWindowSizeInput?.value || 336);
  return Math.max(24, Math.min(5000, Math.floor(raw || 336)));
}

function executionModeLabel(mode) {
  const mapping = {
    single: "Single Job",
    full_chain: "Full Chain",
    selected: "Selected Jobs",
    planned: "Planned Jobs",
  };
  return mapping[mode] || mode || "-";
}

function setExecutionControlsDisabled(disabled) {
  [
    "btnRunBronze",
    "btnRunSilver",
    "btnRunGold",
    "btnRunFullChain",
    "btnRunPlanned",
    "btnRunSelected",
  ].forEach(id => {
    const el = document.getElementById(id);
    if (el) el.disabled = disabled;
  });
}

function resetLiveExecutionDisplay() {
  liveExecStatus.textContent = "Idle";
  liveExecStatusHint.textContent = "No active execution";
  liveExecMode.textContent = "-";
  liveExecModeHint.textContent = "-";
  liveExecStage.textContent = "-";
  liveExecStageHint.textContent = "-";
  liveExecProgress.textContent = "-";
  liveExecProgressHint.textContent = "-";
  liveExecutionHint.textContent = "Start an ETL run to see live stage progress and job-run polling.";
  if (liveExecutionBar) liveExecutionBar.style.width = "0%";
  setExecutionControlsDisabled(false);
}

function executionPercent(state) {
  const stages = state?.stages || [];
  if (!stages.length) return state?.status === "success" ? 100 : 0;

  const totalStages = stages.length;
  const completedStages = stages.filter(stage => stage.status === "success").length;
  const progress = state?.current_stage_progress || {};
  const current = Number(progress.current);
  const total = Number(progress.total);
  const withinStage = Number.isFinite(current) && Number.isFinite(total) && total > 0
    ? Math.max(0, Math.min(current / total, 1))
    : 0;

  if (state?.status === "success") return 100;
  return Math.max(0, Math.min(((completedStages + withinStage) / totalStages) * 100, 99));
}

function syncExecutionLogs(state) {
  const logs = state?.logs || [];
  for (let i = lastExecutionLogCount; i < logs.length; i += 1) {
    log(etlLog, logs[i].message);
  }
  lastExecutionLogCount = logs.length;
}

function renderExecutionState(state) {
  if (!state) {
    resetLiveExecutionDisplay();
    return;
  }

  const payload = state.payload || {};
  const progress = state.current_stage_progress || {};
  const statusText = String(state.status || "-").toUpperCase();
  const statusHint = state.status === "running"
    ? `Execution ${state.execution_id} started at ${fmtTs(state.started_at)}`
    : state.status === "queued"
      ? `Execution ${state.execution_id} is queued`
      : state.status === "failed"
        ? (state.error || "Execution failed")
        : `Finished at ${fmtTs(state.finished_at)}`;

  const currentStageLabel = state.current_stage_label || state.current_stage || "-";
  const progressCurrent = progress.current != null ? progress.current : "-";
  const progressTotal = progress.total != null ? progress.total : "-";
  const progressPhase = progress.phase || state.current_stage_status || "-";
  const modeHintBits = [];
  if (payload.planning_policy) modeHintBits.push(`policy=${payload.planning_policy}`);
  if (payload.workload_hours) modeHintBits.push(`workload_hours=${payload.workload_hours}`);
  else if (payload.hours) modeHintBits.push(`workload_hours=${payload.hours}`);
  if (payload.timing_status) modeHintBits.push(`timing=${payload.timing_status}`);

  liveExecStatus.textContent = statusText;
  liveExecStatusHint.textContent = statusHint;
  liveExecMode.textContent = executionModeLabel(state.mode);
  liveExecModeHint.textContent = modeHintBits.join(" | ") || `execution_id=${state.execution_id}`;
  liveExecStage.textContent = currentStageLabel;
  liveExecStageHint.textContent = progress.message || "-";
  liveExecProgress.textContent = `${progressCurrent}/${progressTotal}`;
  liveExecProgressHint.textContent = `${progressPhase}${progress.current_file ? ` | ${progress.current_file}` : ""}`;
  liveExecutionHint.textContent = progress.message || statusHint;
  if (liveExecutionBar) liveExecutionBar.style.width = `${executionPercent(state)}%`;
}

function stopExecutionPolling() {
  if (executionPoller) {
    clearInterval(executionPoller);
    executionPoller = null;
  }
  activeExecutionId = null;
  executionPollBusy = false;
  setExecutionControlsDisabled(false);
}

function startExecutionPolling(executionId, existingLogCount = 0) {
  stopExecutionPolling();
  activeExecutionId = executionId;
  lastExecutionLogCount = existingLogCount;
  setExecutionControlsDisabled(true);

  const tick = async () => {
    if (!activeExecutionId || executionPollBusy) return;
    executionPollBusy = true;
    try {
      const state = await apiGet(`/api/etl/status/${activeExecutionId}`);
      syncExecutionLogs(state);
      renderExecutionState(state);
      await loadRuns(true).catch(() => {});
      if (state.status === "success" || state.status === "failed") {
        stopExecutionPolling();
        await loadPlans().catch(() => {});
        await loadRuns().catch(() => {});
        if (state.status === "failed" && state.error) {
          log(etlLog, state.error);
        }
      }
    } catch (e) {
      stopExecutionPolling();
      log(etlLog, e.message);
    } finally {
      executionPollBusy = false;
    }
  };

  tick().catch(e => log(etlLog, e.message));
  executionPoller = setInterval(() => {
    tick().catch(e => log(etlLog, e.message));
  }, 1500);
}

async function startAsyncExecution(mode, payload) {
  const record = await apiPost("/api/etl/start", { mode, ...payload });
  renderExecutionState(record);
  syncExecutionLogs(record);
  log(etlLog, `Execution started: ${executionModeLabel(mode)} | id=${record.execution_id}`);
  startExecutionPolling(record.execution_id, (record.logs || []).length);
  return record;
}

async function resetExecDb() {
  await apiPost("/api/admin/reset_execution_db");
  log(etlLog, "Reset execution DB complete");
  await loadPlans().catch(() => {});
  await loadRuns().catch(() => {});
  await loadLatestExperiment().catch(() => {});
  await loadEvaluation().catch(() => {});
  await loadOverallEvaluation().catch(() => {});
}

async function resetDataFolders() {
  await apiPost("/api/admin/reset_data_folders");
  log(etlLog, "Reset data folders complete");
}

function renderForecastChart(rows) {
  const labels = rows.map(r => new Date(r.from_time).toISOString().slice(0, 16).replace("T", " "));
  const values = rows.map(r => r.forecast_gco2_per_kwh);

  const ctx = document.getElementById("forecastChart").getContext("2d");
  if (forecastChart) forecastChart.destroy();

  forecastChart = new Chart(ctx, {
    type: "line",
    data: {
      labels,
      datasets: [{
        label: "Forecast gCO2/kWh",
        data: values,
        borderWidth: 2,
        pointRadius: 0,
        tension: 0.25
      }]
    },
    options: {
      responsive: true,
      plugins: { legend: { display: true } },
      scales: { x: { ticks: { maxTicksLimit: 8 } } }
    }
  });
}

function currentForecastRows() {
  if (!forecastRows.length) return [];
  if (forecastShowAll || forecastRows.length <= getForecastWindowSize()) {
    return forecastRows;
  }
  const size = getForecastWindowSize();
  const maxStart = Math.max(forecastRows.length - size, 0);
  forecastWindowStart = Math.max(0, Math.min(forecastWindowStart, maxStart));
  return forecastRows.slice(forecastWindowStart, forecastWindowStart + size);
}

function updateForecastHint(viewRows) {
  if (!forecastRows.length || !viewRows.length) {
    forecastRangeHint.textContent = "No forecast rows";
    return;
  }

  const totalStart = fmtTs(forecastRows[0].from_time);
  const totalEnd = fmtTs(forecastRows[forecastRows.length - 1].to_time);
  const viewStart = fmtTs(viewRows[0].from_time);
  const viewEnd = fmtTs(viewRows[viewRows.length - 1].to_time);
  const mode = forecastShowAll ? "Viewing all rows" : `Viewing rows ${forecastWindowStart + 1}-${forecastWindowStart + viewRows.length}`;
  forecastRangeHint.textContent = `${mode} | ${viewStart} -> ${viewEnd} | total ${totalStart} -> ${totalEnd}`;
}

function renderForecastView() {
  const rows = currentForecastRows();
  renderForecastChart(rows);
  updateForecastHint(rows);
}

function moveForecastWindow(direction) {
  if (!forecastRows.length) return;
  forecastShowAll = false;
  const size = getForecastWindowSize();
  const maxStart = Math.max(forecastRows.length - size, 0);
  forecastWindowStart = Math.max(0, Math.min(forecastWindowStart + direction * size, maxStart));
  renderForecastView();
}

function showLatestForecastWindow() {
  if (!forecastRows.length) return;
  forecastShowAll = false;
  forecastWindowStart = Math.max(forecastRows.length - getForecastWindowSize(), 0);
  renderForecastView();
}

function showAllForecastRows() {
  forecastShowAll = true;
  renderForecastView();
}

async function loadForecast() {
  forecastRows = await apiGet("/api/forecast?limit=100000&scope=all");
  forecastCount.textContent = forecastRows.length;
  showLatestForecastWindow();
  log(forecastLog, `Loaded ${forecastRows.length} forecast rows`);
}

async function refreshForecast() {
  const d = await apiPost("/api/forecast/refresh");
  log(forecastLog, `Refreshed forecast: upserted ${d.rows_upserted} rows`);
  await loadForecast();
  await loadCurrentCi();
}

async function loadCurrentCi() {
  const row = await apiGet("/api/forecast/current");
  if (!row) {
    currentCi.textContent = "N/A";
    currentCiHint.textContent = "Refresh forecast first";
    return;
  }
  currentCi.textContent = `${row.forecast_gco2_per_kwh}`;
  currentCiHint.textContent = `${new Date(row.from_time).toISOString().slice(11, 16)}-${new Date(row.to_time).toISOString().slice(11, 16)} UTC (${row.index_band || "-"})`;
}

async function createCustomPlan() {
  const jobs = getSelectedPlanJobs();
  const ws = dtLocalToZulu(document.getElementById("windowStart").value);
  const we = dtLocalToZulu(document.getElementById("windowEnd").value);

  if (!ws || !we) throw new Error("Set window start and window end (UTC).");
  if (!jobs.length) throw new Error("Select at least one job to plan.");

  const payload = {
    jobs,
    window_start_utc: ws,
    window_end_utc: we,
    policy: getPlanPolicy(),
    workload_hours: getWorkloadHours(),
  };
  const created = await apiPost("/api/plan/create_custom", payload);
  log(planLog, `Plan created with policy=${payload.policy} workload_hours=${payload.workload_hours}`);
  log(planLog, JSON.stringify(created));
  await loadPlans();
}

function renderPlans(rows) {
  plansTableBody.innerHTML = "";
  rows.forEach(r => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${r.plan_date}</td>
      <td>${r.job_id}</td>
      <td>${r.planning_policy || ""}</td>
      <td>${r.workload_hours ?? ""}</td>
      <td>${r.total_runtime_minutes ?? ""}</td>
      <td>${fmtTs(r.planned_start)}</td>
      <td>${fmtTs(r.planned_end)}</td>
      <td>${r.slot_forecast_gco2_per_kwh}</td>
      <td>${r.last_status ?? ""}</td>
      <td>${fmtTs(r.last_executed_at)}</td>
      <td>${fmtTs(r.created_at)}</td>
    `;
    plansTableBody.appendChild(tr);
  });
}

async function loadPlans() {
  const rows = await apiGet("/api/plan/recent?limit=50");
  renderPlans(rows);
  log(planLog, `Loaded ${rows.length} plans`);
}

function renderExperiments(rows) {
  experimentsTableBody.innerHTML = "";
  rows.forEach(r => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${r.policy_name}</td>
      <td>${r.status}</td>
      <td>${r.workload_hours ?? ""}</td>
      <td>${fmtTs(r.chain_start)}</td>
      <td>${fmtTs(r.chain_end)}</td>
      <td>${r.total_runtime_minutes ?? ""}</td>
      <td>${fmtNum(r.avg_ci)}</td>
      <td>${fmtNum(r.total_co2_g, 4)}</td>
      <td>${fmtNum(r.regret_g, 4)}</td>
    `;
    experimentsTableBody.appendChild(tr);
  });
  renderPolicyInterpretation(rows);
}

function renderPolicyInterpretation(rows) {
  if (!policyInterpretationTitle || !policyInterpretationBody) return;

  if (!rows || !rows.length) {
    policyInterpretationTitle.textContent = "Load a policy comparison to see the best and worst scheduling tradeoffs.";
    policyInterpretationBody.textContent = "The table will explain which policy produced the lowest estimated emissions, which one stayed closest to the naive baseline, and which policy traded more carbon for extra caution.";
    return;
  }

  const successful = rows.filter(r => r.status === "ok" && numOrNull(r.total_co2_g) != null);
  if (!successful.length) {
    policyInterpretationTitle.textContent = "No successful policies were returned for this window.";
    policyInterpretationBody.textContent = "This usually means the planning window could not fit the requested workload and runtime assumptions. Increase the window or reduce the workload-hours input.";
    return;
  }

  const sortedByCo2 = [...successful].sort((a, b) => Number(a.total_co2_g) - Number(b.total_co2_g));
  const best = sortedByCo2[0];
  const worst = sortedByCo2[sortedByCo2.length - 1];
  const baseline = successful.find(r => r.policy_name === "latest_feasible");
  const robust = successful.find(r => r.policy_name === "robust_carbon_min");
  const earliest = successful.find(r => r.policy_name === "earliest_feasible");

  const compareTarget = baseline && baseline.policy_name !== best.policy_name
    ? baseline
    : sortedByCo2.find(r => r.policy_name !== best.policy_name) || best;

  const deltaVsCompare = Math.max(0, Number(compareTarget.total_co2_g) - Number(best.total_co2_g));
  const baselinePhrase = baseline
    ? (best.policy_name === baseline.policy_name
      ? `${best.policy_name} matched the latest-feasible baseline for this window, so there was no cleaner feasible chain before the deadline.`
      : `${best.policy_name} outperformed latest_feasible by ${fmtNum(Number(baseline.total_co2_g) - Number(best.total_co2_g), 4)} g CO2 in this window.`)
    : `${best.policy_name} beat the next-best tested policy by ${fmtNum(deltaVsCompare, 4)} g CO2.`;

  const cautiousPolicy = robust && robust.policy_name !== best.policy_name
    ? robust
    : worst;
  const cautiousDelta = Math.max(0, Number(cautiousPolicy.total_co2_g) - Number(best.total_co2_g));
  const cautiousReason = cautiousPolicy.policy_name === "robust_carbon_min"
    ? `robust_carbon_min was the most conservative option here, adding ${fmtNum(cautiousDelta, 4)} g CO2 versus the best policy because it keeps extra buffer against runtime uncertainty.`
    : `${cautiousPolicy.policy_name} was the highest-emission policy in this comparison at ${fmtNum(cautiousPolicy.total_co2_g, 4)} g CO2.`;

  const earliestSentence = earliest && earliest.policy_name !== best.policy_name
    ? ` earliest_feasible started the chain soonest, which is useful when freshness matters more than emissions, but it landed at ${fmtNum(earliest.total_co2_g, 4)} g CO2 for this run.`
    : "";

  policyInterpretationTitle.textContent = `Best policy: ${best.policy_name}`;
  policyInterpretationBody.textContent =
    `${best.policy_name} produced the lowest estimated chain emissions at ${fmtNum(best.total_co2_g, 4)} g CO2 with an average forecast intensity of ${fmtNum(best.avg_ci)} gCO2/kWh. ${baselinePhrase} ${cautiousReason}${earliestSentence}`;
}

async function runExperiments() {
  const jobs = getSelectedPlanJobs();
  const ws = dtLocalToZulu(document.getElementById("windowStart").value);
  const we = dtLocalToZulu(document.getElementById("windowEnd").value);

  if (!ws || !we) throw new Error("Set window start and window end (UTC).");
  if (!jobs.length) throw new Error("Select at least one job for policy comparison.");

  const payload = {
    jobs,
    window_start_utc: ws,
    window_end_utc: we,
    workload_hours: getWorkloadHours(),
  };
  const rows = await apiPost("/api/experiments/run", payload);
  renderExperiments(rows);
  log(planLog, `Policy comparison executed for workload_hours=${payload.workload_hours}`);
}

async function loadLatestExperiment() {
  const rows = await apiGet("/api/experiments/latest");
  renderExperiments(rows || []);
  if (rows && rows.length) {
    log(planLog, `Loaded latest policy comparison (${rows.length} policies)`);
  }
}

function renderRunsTable(rows) {
  runsTableBody.innerHTML = "";
  rows.forEach(r => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${r.id}</td>
      <td>${r.job_id}</td>
      <td>${r.status}</td>
      <td>${r.run_tag ?? ""}</td>
      <td>${r.workload_hours ?? ""}</td>
      <td>${fmtTs(r.started_at)}</td>
      <td>${r.runtime_seconds ?? ""}</td>
      <td><small>${(r.notes || "").slice(0, 140)}</small></td>
    `;
    runsTableBody.appendChild(tr);
  });
}

async function loadRuns(quiet = false) {
  const rows = await apiGet("/api/runs?limit=50");
  renderRunsTable(rows);
  if (!quiet) {
    log(etlLog, `Loaded ${rows.length} runs`);
  }
}

async function runEtl(job) {
  const hours = getWorkloadHours();
  log(etlLog, `Queueing ${job} with workload_hours=${hours}`);
  await startAsyncExecution("single", { job, hours });
}

async function runFullChain() {
  const hours = getWorkloadHours();
  log(etlLog, `Queueing full chain with workload_hours=${hours}`);
  await startAsyncExecution("full_chain", { hours });
}

async function runPlannedJobs() {
  const jobs = getSelectedPlanJobs();
  if (!jobs.length) throw new Error("Select at least one planned job to execute.");

  log(etlLog, `Queueing planned execution for ${jobs.join(", ")}`);
  const result = await startAsyncExecution("planned", { jobs });
  const currentHours = getWorkloadHours();
  const plannedHours = Number(result?.payload?.workload_hours || 0);
  const timingStatus = result?.payload?.timing_status || "-";
  const offsetMinutes = result?.payload?.offset_from_plan_minutes ?? "-";
  log(etlLog, `Planned execution uses stored_plan_workload_hours=${plannedHours} | timing_status=${timingStatus} | offset_from_plan_minutes=${offsetMinutes}`);
  if (plannedHours && currentHours !== plannedHours) {
    log(
      etlLog,
      `Current input workload_hours=${currentHours}, but Run Planned Jobs used the stored plan workload_hours=${plannedHours}. Create a new plan if you want the plan to use ${currentHours}.`
    );
  }
}

async function runSelectedJobs() {
  const selected = [];
  if (document.getElementById("chkBronze").checked) selected.push("bronze");
  if (document.getElementById("chkSilver").checked) selected.push("silver");
  if (document.getElementById("chkGold").checked) selected.push("gold");
  if (!selected.length) throw new Error("Select at least one job to run.");

  const hours = getWorkloadHours();
  log(etlLog, `Queueing selected jobs: ${selected.join(", ")} | workload_hours=${hours}`);
  await startAsyncExecution("selected", { jobs: selected, hours });
}

async function recomputeEmissions() {
  await apiPost("/api/emissions/recompute");
  log(etlLog, "Emissions recompute done");
}

async function runEvaluation() {
  const row = await apiPost("/api/evaluation/run");
  log(evalLog, "Evaluation executed");
  log(evalLog, JSON.stringify(row));
  await loadEvaluation();
  await loadOverallEvaluation();
}

async function loadEvaluation() {
  const row = await apiGet("/api/evaluation/latest");
  if (!row) {
    ciReduction.textContent = "-";
    ciPair.textContent = "No evaluation yet";
    co2Saved.textContent = "-";
    co2Hint.textContent = "-";
    slackValue.textContent = "-";
    slackHint.textContent = "-";
    return;
  }

  const sameAsBaseline = Boolean(
    row.planned_matches_baseline ?? (row.planned_start === row.baseline_start && row.planned_end === row.baseline_end)
  );
  const sameCarbonOutcome = Math.abs(Number(row.co2_saved_g || 0)) < 1e-9;

  if (sameAsBaseline) {
    ciReduction.textContent = "Matched";
    ciPair.textContent = row.interpretation || `${row.planning_policy || "planned"} produced the same schedule as ${row.baseline_policy || "baseline"}`;
    co2Saved.textContent = "0.00%";
    co2Hint.textContent = `No CO2 difference because planned and baseline windows are identical | workload ${row.workload_hours || "-"}h`;
  } else {
    ciReduction.textContent = `${fmtNum(row.ci_reduction_percent)}%`;
    ciPair.textContent = `${row.planning_policy || "planned"} vs ${row.baseline_policy || "baseline"} | ${fmtNum(row.avg_ci_baseline)} -> ${fmtNum(row.avg_ci_planned)} gCO2/kWh`;

    co2Saved.textContent = `${fmtNum(row.co2_saved_percent)}%`;
    co2Hint.textContent = sameCarbonOutcome
      ? `Same CO2 outcome across both schedules | workload ${row.workload_hours || "-"}h`
      : `Saved ${fmtNum(row.co2_saved_g, 4)} g CO2 | workload ${row.workload_hours || "-"}h`;
  }

  slackValue.textContent = `${fmtNum(row.deadline_slack_minutes)} min`;
  slackHint.textContent = `Delay ${fmtNum(row.freshness_delay_minutes)} min | regret ${fmtNum(row.regret_vs_best_g, 4)} g`;

  log(evalLog, `Loaded evaluation id=${row.id}`);
}

function renderOverallEvaluation(payload) {
  const summary = payload?.summary;
  const rows = payload?.by_policy || [];
  overallEvaluationTableBody.innerHTML = "";

  if (!summary || !summary.evaluation_count) {
    overallEvalCount.textContent = "-";
    overallEvalPolicies.textContent = "No overall evaluation yet";
    overallAvgSaved.textContent = "-";
    overallAvgCiReduction.textContent = "-";
    overallTotalSaved.textContent = "-";
    overallMatchedBaseline.textContent = "-";
    overallBestWorst.textContent = "-";
    overallSlackDelay.textContent = "-";
    return;
  }

  overallEvalCount.textContent = summary.evaluation_count;
  overallEvalPolicies.textContent = `${rows.length} planning polic${rows.length === 1 ? "y" : "ies"} tested`;
  overallAvgSaved.textContent = `${fmtNum(summary.avg_co2_saved_percent)}%`;
  overallAvgCiReduction.textContent = `Avg CI reduction ${fmtNum(summary.avg_ci_reduction_percent)}%`;
  overallTotalSaved.textContent = `${fmtNum(summary.total_co2_saved_g, 4)} g`;
  overallMatchedBaseline.textContent = `Matched baseline ${summary.matched_baseline_count ?? 0} time(s)`;
  overallBestWorst.textContent = `${fmtNum(summary.best_saved_percent)}% / ${fmtNum(summary.worst_saved_percent)}%`;
  overallSlackDelay.textContent = `Avg slack ${fmtNum(summary.avg_deadline_slack_minutes)} min | avg delay ${fmtNum(summary.avg_freshness_delay_minutes)} min`;

  rows.forEach(r => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${r.planning_policy}</td>
      <td>${r.evaluation_count}</td>
      <td>${fmtNum(r.avg_co2_saved_percent)}</td>
      <td>${fmtNum(r.avg_ci_reduction_percent)}</td>
      <td>${fmtNum(r.total_co2_saved_g, 4)}</td>
      <td>${r.matched_baseline_count ?? 0}</td>
    `;
    overallEvaluationTableBody.appendChild(tr);
  });
}

async function loadOverallEvaluation() {
  const payload = await apiGet("/api/evaluation/overall");
  renderOverallEvaluation(payload);
  if (payload?.summary?.evaluation_count) {
    log(evalLog, `Loaded overall evaluation (${payload.summary.evaluation_count} runs)`);
  }
}

async function loadActiveExecution() {
  const state = await apiGet("/api/etl/active");
  if (!state) {
    resetLiveExecutionDisplay();
    return;
  }
  renderExecutionState(state);
  syncExecutionLogs(state);
  startExecutionPolling(state.execution_id, (state.logs || []).length);
}

function setDefaultWindow() {
  const now = new Date();
  const start = new Date(now.getTime() + 60 * 60 * 1000);
  const end = new Date(now.getTime() + 9 * 60 * 60 * 1000);
  const toLocalInput = d => d.toISOString().slice(0, 16);
  document.getElementById("windowStart").value = toLocalInput(start);
  document.getElementById("windowEnd").value = toLocalInput(end);
}

bind("btnResetExecDb", () => resetExecDb().catch(e => log(etlLog, e.message)));
bind("btnResetDataFolders", () => resetDataFolders().catch(e => log(etlLog, e.message)));

bind("btnRefreshForecast", () => refreshForecast().catch(e => log(forecastLog, e.message)));
bind("btnLoadForecast", () => loadForecast().catch(e => log(forecastLog, e.message)));
bind("btnForecastOlder", () => moveForecastWindow(-1));
bind("btnForecastNewer", () => moveForecastWindow(1));
bind("btnForecastLatest", () => showLatestForecastWindow());
bind("btnForecastAll", () => showAllForecastRows());

if (forecastWindowSizeInput) {
  forecastWindowSizeInput.addEventListener("change", () => {
    if (!forecastShowAll) showLatestForecastWindow();
    else renderForecastView();
  });
}

bind("btnCreateCustomPlan", () => createCustomPlan().catch(e => log(planLog, e.message)));
bind("btnRunExperiments", () => runExperiments().catch(e => log(planLog, e.message)));
bind("btnLoadPlans", () => loadPlans().catch(e => log(planLog, e.message)));

bind("btnRunBronze", () => runEtl("bronze").catch(e => log(etlLog, e.message)));
bind("btnRunSilver", () => runEtl("silver").catch(e => log(etlLog, e.message)));
bind("btnRunGold", () => runEtl("gold").catch(e => log(etlLog, e.message)));
bind("btnRunFullChain", () => runFullChain().catch(e => log(etlLog, e.message)));
bind("btnRunPlanned", () => runPlannedJobs().catch(e => log(etlLog, e.message)));

bind("btnRunSelected", () => runSelectedJobs().catch(e => log(etlLog, e.message)));
bind("btnLoadRuns", () => loadRuns().catch(e => log(etlLog, e.message)));
bind("btnRecomputeEmissions", () => recomputeEmissions().catch(e => log(etlLog, e.message)));

bind("btnRunEvaluation", () => runEvaluation().catch(e => log(evalLog, e.message)));
bind("btnLoadEvaluation", () => Promise.all([loadEvaluation(), loadOverallEvaluation()]).catch(e => log(evalLog, e.message)));

(async function init() {
  await checkApi();
  setDefaultWindow();
  await loadCurrentCi().catch(() => {});
  await loadForecast().catch(() => {});
  await loadPlans().catch(() => {});
  await loadLatestExperiment().catch(() => {});
  await loadRuns().catch(() => {});
  await loadEvaluation().catch(() => {});
  await loadOverallEvaluation().catch(() => {});
  await loadActiveExecution().catch(() => resetLiveExecutionDisplay());
})();
