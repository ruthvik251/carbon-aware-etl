const apiStatus = document.getElementById("apiStatus");
const resultsLog = document.getElementById("resultsLog");

const planCreated = document.getElementById("planCreated");
const planPolicy = document.getElementById("planPolicy");
const declaredHours = document.getElementById("declaredHours");
const executedHours = document.getElementById("executedHours");
const actualGoldHours = document.getElementById("actualGoldHours");
const actualGoldPartitions = document.getElementById("actualGoldPartitions");
const executionStatus = document.getElementById("executionStatus");
const executionWindow = document.getElementById("executionWindow");
const plannedWindow = document.getElementById("plannedWindow");
const allowedWindow = document.getElementById("allowedWindow");
const baselineWindow = document.getElementById("baselineWindow");
const executionMode = document.getElementById("executionMode");
const plannedCi = document.getElementById("plannedCi");
const plannedCo2 = document.getElementById("plannedCo2");
const baselineCi = document.getElementById("baselineCi");
const baselineCo2 = document.getElementById("baselineCo2");
const evaluationStatus = document.getElementById("evaluationStatus");
const evaluationHint = document.getElementById("evaluationHint");
const executionTiming = document.getElementById("executionTiming");
const executionTimingHint = document.getElementById("executionTimingHint");

const jobsTableBody = document.querySelector("#resultsJobsTable tbody");
const evaluationTableBody = document.querySelector("#evaluationTable tbody");
const experimentsTableBody = document.querySelector("#experimentsTable tbody");
const realizedTableBody = document.querySelector("#realizedTable tbody");
const realizedBatchCount = document.getElementById("realizedBatchCount");
const realizedBatchHint = document.getElementById("realizedBatchHint");
const realizedAvgCi = document.getElementById("realizedAvgCi");
const realizedActualCo2 = document.getElementById("realizedActualCo2");
const realizedDeltaPlanned = document.getElementById("realizedDeltaPlanned");
const realizedDeltaPlannedHint = document.getElementById("realizedDeltaPlannedHint");
const realizedDeltaBaseline = document.getElementById("realizedDeltaBaseline");
const realizedDeltaBaselineHint = document.getElementById("realizedDeltaBaselineHint");
const calibrationId = document.getElementById("calibrationId");
const calibrationAt = document.getElementById("calibrationAt");
const calibrationJobs = document.getElementById("calibrationJobs");
const calibrationRuntimeHint = document.getElementById("calibrationRuntimeHint");
const calibrationSamples = document.getElementById("calibrationSamples");
const calibrationSampleHint = document.getElementById("calibrationSampleHint");
const calibrationPowerMode = document.getElementById("calibrationPowerMode");
const calibrationPowerHint = document.getElementById("calibrationPowerHint");
const calibrationTableBody = document.querySelector("#calibrationTable tbody");
const calibrationScope = document.getElementById("calibrationScope");
const calibrationTags = document.getElementById("calibrationTags");
const backtestScenarioCount = document.getElementById("backtestScenarioCount");
const backtestStudyId = document.getElementById("backtestStudyId");
const backtestForecastError = document.getElementById("backtestForecastError");
const backtestForecastErrorHint = document.getElementById("backtestForecastErrorHint");
const backtestSavedVsBaseline = document.getElementById("backtestSavedVsBaseline");
const backtestSavedHint = document.getElementById("backtestSavedHint");
const backtestVolatility = document.getElementById("backtestVolatility");
const backtestVolatilityHint = document.getElementById("backtestVolatilityHint");
const backtestPolicyTableBody = document.querySelector("#backtestPolicyTable tbody");
const backtestWorkloadTableBody = document.querySelector("#backtestWorkloadTable tbody");
const backtestWindowTableBody = document.querySelector("#backtestWindowTable tbody");
const backtestVolatilityTableBody = document.querySelector("#backtestVolatilityTable tbody");
const modelCompareId = document.getElementById("modelCompareId");
const modelCompareAt = document.getElementById("modelCompareAt");
const modelCompareBestCi = document.getElementById("modelCompareBestCi");
const modelCompareBestCiHint = document.getElementById("modelCompareBestCiHint");
const modelCompareBestCo2 = document.getElementById("modelCompareBestCo2");
const modelCompareBestCo2Hint = document.getElementById("modelCompareBestCo2Hint");
const modelCompareBestSavings = document.getElementById("modelCompareBestSavings");
const modelCompareBestSavingsHint = document.getElementById("modelCompareBestSavingsHint");
const modelCompareTableBody = document.querySelector("#modelCompareTable tbody");
const modelComparePolicyTableBody = document.querySelector("#modelComparePolicyTable tbody");

function log(el, msg) {
  const t = new Date().toISOString();
  el.textContent = `[${t}] ${msg}\n` + (el.textContent || "");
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

function fmtTs(value) {
  if (!value) return "-";
  return new Date(value).toISOString().replace("T", " ").slice(0, 19);
}

function fmtNum(value, digits = 2) {
  if (value == null || value === "") return "-";
  return Number(value).toFixed(digits);
}

function selectedCalibrationTags() {
  const raw = (calibrationTags?.value || "").trim();
  if (!raw) return null;
  const tags = raw.split(",").map(tag => tag.trim()).filter(Boolean);
  return tags.length ? tags : null;
}

function renderSummary(summary, latestGold, latestEvaluation) {
  planCreated.textContent = fmtTs(summary.plan_created_at);
  planPolicy.textContent = `Policy ${summary.planning_policy}`;
  declaredHours.textContent = summary.declared_workload_hours ?? "-";
  executedHours.textContent = `Executed hours recorded: ${summary.executed_workload_hours ?? "-"}`;
  actualGoldHours.textContent = latestGold?.window_hours ?? "-";
  actualGoldPartitions.textContent = `Gold source partitions: ${latestGold?.source_partition_count ?? "-"} | file updated ${fmtTs(latestGold?.last_modified_at)}`;
  executionStatus.textContent = summary.execution_status || "-";
  executionWindow.textContent = `${fmtTs(summary.execution_started_at)} -> ${fmtTs(summary.execution_completed_at)}`;
  plannedWindow.textContent = `${fmtTs(summary.planned_chain_start)} -> ${fmtTs(summary.planned_chain_end)}`;
  allowedWindow.textContent = `${fmtTs(summary.window_start_utc)} -> ${fmtTs(summary.window_end_utc)}`;
  baselineWindow.textContent = `${fmtTs(summary.baseline_chain_start)} -> ${fmtTs(summary.baseline_chain_end)}`;
  executionMode.textContent = `${summary.execution_mode || "-"} | ${summary.execution_timing_status || "-"}`;
  plannedCi.textContent = summary.planned_avg_ci == null ? "-" : fmtNum(summary.planned_avg_ci);
  plannedCo2.textContent = latestEvaluation ? `CO2 planned ${fmtNum(latestEvaluation.co2_planned_g, 4)} g` : "-";
  baselineCi.textContent = summary.baseline_avg_ci == null ? "-" : fmtNum(summary.baseline_avg_ci);
  baselineCo2.textContent = latestEvaluation ? `CO2 baseline ${fmtNum(latestEvaluation.co2_baseline_g, 4)} g` : "-";

  if (!latestEvaluation) {
    evaluationStatus.textContent = "No evaluation";
    evaluationHint.textContent = "Run evaluation from the dashboard";
    executionTiming.textContent = summary.execution_timing_status || "-";
    executionTimingHint.textContent = "Compare actual execution time against the planned window";
    return;
  }

  const sameAsBaseline = latestEvaluation.planned_matches_baseline;
  evaluationStatus.textContent = sameAsBaseline ? "Matched baseline" : `${fmtNum(latestEvaluation.co2_saved_percent)}% saved`;
  evaluationHint.textContent = sameAsBaseline
    ? (latestEvaluation.interpretation || "Planned schedule and baseline schedule are the same for this window")
    : `${latestEvaluation.planning_policy} vs ${latestEvaluation.baseline_policy}`;
  executionTiming.textContent = summary.execution_timing_status || "-";
  executionTimingHint.textContent = `${fmtTs(summary.execution_started_at)} actual start vs ${fmtTs(summary.planned_chain_start)} planned start`;
}

function renderJobs(rows) {
  jobsTableBody.innerHTML = "";
  rows.forEach(r => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${r.job_id}</td>
      <td>${fmtTs(r.planned_start)}</td>
      <td>${fmtTs(r.planned_end)}</td>
      <td>${r.workload_hours ?? "-"}</td>
      <td>${r.last_status ?? "-"}</td>
      <td>${fmtTs(r.started_at || r.last_executed_at)}</td>
      <td>${r.run_tag ?? "-"}</td>
      <td>${r.runtime_seconds ?? "-"}</td>
      <td><small>${r.actual_output_summary || "-"}</small></td>
      <td><small>${(r.notes || "").slice(0, 140)}</small></td>
    `;
    jobsTableBody.appendChild(tr);
  });
}

function renderEvaluation(row) {
  evaluationTableBody.innerHTML = "";
  if (!row) return;

  const tr = document.createElement("tr");
  tr.innerHTML = `
    <td>${row.planning_policy}</td>
    <td>${row.baseline_policy}</td>
    <td>${fmtTs(row.planned_start)}</td>
    <td>${fmtTs(row.baseline_start)}</td>
    <td>${fmtNum(row.avg_ci_planned)}</td>
    <td>${fmtNum(row.avg_ci_baseline)}</td>
    <td>${fmtNum(row.co2_planned_g, 4)}</td>
    <td>${fmtNum(row.co2_baseline_g, 4)}</td>
    <td>${fmtNum(row.co2_saved_percent)}</td>
    <td>${fmtNum(row.deadline_slack_minutes)}</td>
    <td>${fmtNum(row.regret_vs_best_g, 4)}</td>
  `;
  evaluationTableBody.appendChild(tr);
}

function renderExperiments(rows) {
  experimentsTableBody.innerHTML = "";
  (rows || []).forEach(r => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${r.policy_name}</td>
      <td>${r.status}</td>
      <td>${r.workload_hours ?? "-"}</td>
      <td>${fmtTs(r.chain_start)}</td>
      <td>${fmtTs(r.chain_end)}</td>
      <td>${fmtNum(r.total_co2_g, 4)}</td>
      <td>${fmtNum(r.avg_ci)}</td>
      <td>${fmtNum(r.regret_g, 4)}</td>
    `;
    experimentsTableBody.appendChild(tr);
  });
}

function renderRealized(payload) {
  const summary = payload?.summary;
  const rows = payload?.batches || [];
  realizedTableBody.innerHTML = "";

  if (!summary || !rows.length) {
    realizedBatchCount.textContent = "-";
    realizedBatchHint.textContent = payload?.error || "No realized batch analysis available yet";
    realizedAvgCi.textContent = "-";
    realizedActualCo2.textContent = "-";
    realizedDeltaPlanned.textContent = "-";
    realizedDeltaPlannedHint.textContent = "-";
    realizedDeltaBaseline.textContent = "-";
    realizedDeltaBaselineHint.textContent = "-";
    return;
  }

  realizedBatchCount.textContent = summary.batch_count;
  realizedBatchHint.textContent = `Skipped ${summary.skipped_batches ?? 0} batch(es) without actual CI coverage`;
  realizedAvgCi.textContent = fmtNum(summary.avg_actual_ci);
  realizedActualCo2.textContent = `Total actual CO2 ${fmtNum(summary.total_actual_co2_g, 4)} g`;
  realizedDeltaPlanned.textContent = `${fmtNum(summary.avg_actual_vs_planned_percent)}%`;
  realizedDeltaPlannedHint.textContent = "Positive means actual execution emitted more than planned";
  realizedDeltaBaseline.textContent = `${fmtNum(summary.avg_actual_vs_baseline_percent)}%`;
  realizedDeltaBaselineHint.textContent = "Positive means actual execution still beat the baseline";

  rows.forEach(r => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${r.batch_id}</td>
      <td>${fmtTs(r.actual_start)}</td>
      <td>${fmtTs(r.actual_end)}</td>
      <td>${r.workload_hours ?? "-"}</td>
      <td>${fmtNum(r.actual_avg_ci)}</td>
      <td>${fmtNum(r.actual_total_co2_g, 4)}</td>
      <td>${r.linked_planning_policy || "-"}</td>
      <td>${fmtNum(r.planned_co2_g, 4)}</td>
      <td>${fmtNum(r.baseline_co2_g, 4)}</td>
      <td>${fmtNum(r.actual_vs_planned_percent)}</td>
      <td>${fmtNum(r.actual_vs_baseline_percent)}</td>
      <td>${r.timing_status || "-"}</td>
    `;
    realizedTableBody.appendChild(tr);
  });
}

function renderCalibration(payload) {
  calibrationTableBody.innerHTML = "";
  if (!payload || !payload.jobs || !payload.jobs.length) {
    calibrationId.textContent = "-";
    calibrationAt.textContent = "No calibration yet";
    calibrationJobs.textContent = "-";
    calibrationRuntimeHint.textContent = "-";
    calibrationSamples.textContent = "-";
    calibrationSampleHint.textContent = "-";
    calibrationPowerMode.textContent = "-";
    calibrationPowerHint.textContent = "-";
    return;
  }

  const jobs = payload.jobs || [];
  const runtimeSources = [...new Set(jobs.map(row => row.runtime_source))];
  const powerSources = [...new Set(jobs.map(row => row.power_source))];
  const runtimeSamples = jobs.reduce((acc, row) => acc + (row.runtime_sample_count || 0), 0);
  const uniqueWorkloads = jobs.reduce((acc, row) => acc + (row.runtime_unique_workload_count || 0), 0);

  calibrationId.textContent = payload.calibration_id || "-";
  calibrationAt.textContent = `${fmtTs(payload.calibrated_at)} | scope ${payload.calibration_scope_label || payload.calibration_scope || "-"}`;
  calibrationJobs.textContent = jobs.length;
  calibrationRuntimeHint.textContent = `${runtimeSources.join(", ")}${payload.run_tag_filter?.length ? ` | tags ${payload.run_tag_filter.join(", ")}` : ""}`;
  calibrationSamples.textContent = runtimeSamples;
  calibrationSampleHint.textContent = `Unique workload buckets across jobs: ${uniqueWorkloads}`;
  calibrationPowerMode.textContent = powerSources.join(", ");
  calibrationPowerHint.textContent = powerSources.includes("default_assumption")
    ? "Power remains an explicit engineering assumption unless you enable derived power estimation."
    : "Power was derived from estimated emissions data.";

  jobs.forEach(row => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${row.job_id}</td>
      <td>${fmtNum(row.runtime_base_minutes)}</td>
      <td>${fmtNum(row.runtime_increment_minutes_per_extra_hour)}</td>
      <td>${row.runtime_sample_count}</td>
      <td>${row.runtime_source}</td>
      <td>${fmtNum(row.runtime_r2, 3)}</td>
      <td>${fmtNum(row.runtime_mae_minutes, 3)}</td>
      <td>${fmtNum(row.power_kw, 3)}</td>
      <td>${row.power_source}</td>
    `;
    calibrationTableBody.appendChild(tr);
  });
}

function renderGroupTable(tbody, rows, labelKey) {
  tbody.innerHTML = "";
  (rows || []).forEach(row => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${row[labelKey] ?? "-"}</td>
      <td>${row.policy_name}</td>
      <td>${row.win_count ?? "-"}</td>
      <td>${fmtNum(row.avg_saved_percent)}</td>
      <td>${fmtNum(row.avg_regret_g, 4)}</td>
    `;
    tbody.appendChild(tr);
  });
}

function renderBacktest(payload) {
  backtestPolicyTableBody.innerHTML = "";
  backtestWorkloadTableBody.innerHTML = "";
  backtestWindowTableBody.innerHTML = "";
  backtestVolatilityTableBody.innerHTML = "";

  if (!payload || !payload.summary) {
    backtestScenarioCount.textContent = "-";
    backtestStudyId.textContent = "No historical backtest yet";
    backtestForecastError.textContent = "-";
    backtestForecastErrorHint.textContent = "-";
    backtestSavedVsBaseline.textContent = "-";
    backtestSavedHint.textContent = "-";
    backtestVolatility.textContent = "-";
    backtestVolatilityHint.textContent = "-";
    return;
  }

  const summary = payload.summary;
  backtestScenarioCount.textContent = summary.scenario_count ?? "-";
  backtestStudyId.textContent = `Study ${summary.study_id} | ${fmtTs(summary.created_at)}`;
  backtestForecastError.textContent = `${fmtNum(summary.avg_forecast_error_abs_percent)}%`;
  backtestForecastErrorHint.textContent = "Absolute difference between forecast-estimated CO2 and actual historical CO2";
  backtestSavedVsBaseline.textContent = `${fmtNum(summary.avg_actual_saved_vs_baseline_percent)}%`;
  backtestSavedHint.textContent = "Average realized savings of each tested schedule against latest_feasible";
  backtestVolatility.textContent = fmtNum(summary.avg_forecast_volatility);
  backtestVolatilityHint.textContent = `Records stored: ${summary.record_count ?? "-"}`;

  (payload.by_policy || []).forEach(row => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${row.policy_name}</td>
      <td>${row.scenario_count}</td>
      <td>${row.actual_win_count}</td>
      <td>${fmtNum(row.avg_actual_saved_vs_baseline_percent)}</td>
      <td>${fmtNum(row.avg_forecast_error_abs_percent)}</td>
      <td>${fmtNum(row.avg_actual_regret_g, 4)}</td>
      <td>${fmtNum(row.avg_actual_total_co2_g, 4)}</td>
    `;
    backtestPolicyTableBody.appendChild(tr);
  });

  renderGroupTable(backtestWorkloadTableBody, payload.wins_by_workload || [], "workload_hours");
  renderGroupTable(backtestWindowTableBody, payload.wins_by_window || [], "window_hours");
  renderGroupTable(backtestVolatilityTableBody, payload.wins_by_volatility || [], "volatility_band");
}

async function loadRealized() {
  const payload = await apiGet("/api/results/realized?limit=20");
  renderRealized(payload);
  if (payload?.summary?.batch_count) {
    log(resultsLog, `Loaded realized batch analysis (${payload.summary.batch_count} batches)`);
  }
}

async function runCalibration() {
  const scope = calibrationScope?.value || "all_runs";
  const run_tags = scope === "custom_tags" ? selectedCalibrationTags() : null;
  if (scope === "custom_tags" && !run_tags) {
    throw new Error("Custom-tag calibration needs at least one run tag.");
  }
  const payload = await apiPost("/api/calibration/run", {
    apply: true,
    allow_power_from_emissions: false,
    scope,
    run_tags,
  });
  renderCalibration(await apiGet(`/api/calibration/latest${scope ? `?scope=${encodeURIComponent(scope)}` : ""}`));
  log(resultsLog, `Calibration executed: ${payload.calibration_id} (${payload.calibration_scope_label || payload.calibration_scope})`);
}

async function loadCalibration() {
  const scope = calibrationScope?.value || "all_runs";
  const payload = await apiGet(`/api/calibration/latest${scope ? `?scope=${encodeURIComponent(scope)}` : ""}`);
  renderCalibration(payload);
  if (payload?.calibration_id) {
    log(resultsLog, `Loaded calibration ${payload.calibration_id} (${payload.calibration_scope_label || payload.calibration_scope})`);
  }
}

async function runBacktest() {
  const payload = await apiPost("/api/research/backtest/run", {
    lookback_days: 14,
    workload_hours_options: [1, 3, 6, 12, 24],
    window_hours_options: [8, 12, 24],
    max_scenarios: 24,
    stride_hours: 12,
    backfill_missing: true,
  });
  renderBacktest(payload);
  log(resultsLog, `Historical backtest executed: ${payload.summary?.study_id || "-"}`);
}

async function loadBacktest() {
  const payload = await apiGet("/api/research/backtest/latest");
  renderBacktest(payload);
  if (payload?.summary?.study_id) {
    log(resultsLog, `Loaded historical backtest ${payload.summary.study_id}`);
  }
}

function renderModelComparison(payload) {
  modelCompareTableBody.innerHTML = "";
  modelComparePolicyTableBody.innerHTML = "";

  if (!payload || !payload.models || !payload.models.length) {
    modelCompareId.textContent = "-";
    modelCompareAt.textContent = "No model comparison yet";
    modelCompareBestCi.textContent = "-";
    modelCompareBestCiHint.textContent = "-";
    modelCompareBestCo2.textContent = "-";
    modelCompareBestCo2Hint.textContent = "-";
    modelCompareBestSavings.textContent = "-";
    modelCompareBestSavingsHint.textContent = "-";
    return;
  }

  modelCompareId.textContent = payload.comparison_id || "-";
  modelCompareAt.textContent = `${fmtTs(payload.created_at)} | ${fmtTs(payload.history_start_utc)} -> ${fmtTs(payload.history_end_utc)}`;
  modelCompareBestCi.textContent = payload.headline?.lowest_ci_error_model || "-";
  modelCompareBestCiHint.textContent = "Lowest average absolute forecast-vs-actual CI error";
  modelCompareBestCo2.textContent = payload.headline?.lowest_co2_error_model || "-";
  modelCompareBestCo2Hint.textContent = "Lowest average absolute planned CO2 error";
  modelCompareBestSavings.textContent = payload.headline?.highest_savings_model || "-";
  modelCompareBestSavingsHint.textContent = "Highest average realized savings vs latest_feasible";

  (payload.models || []).forEach(model => {
    const scopeText = model.blend_calibrated_weight != null
      ? `${model.calibration_scope_label || model.calibration_scope || "-"} | default ${fmtNum((model.blend_default_weight || 0) * 100, 0)}% + calibrated ${fmtNum((model.blend_calibrated_weight || 0) * 100, 0)}%`
      : (model.calibration_scope_label || model.calibration_scope || "-");
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${model.label}</td>
      <td>${model.status}</td>
      <td>${scopeText}</td>
      <td>${model.runtime_sample_total ?? "-"}</td>
      <td>${model.scenario_count ?? "-"}</td>
      <td>${fmtNum(model.avg_forecast_ci_error_abs_percent)}</td>
      <td>${fmtNum(model.avg_planned_co2_error_abs_percent)}</td>
      <td>${fmtNum(model.avg_saved_vs_baseline_percent)}</td>
      <td>${model.best_policy_by_wins || "-"}</td>
    `;
    modelCompareTableBody.appendChild(tr);

    (model.policy_rows || []).forEach(row => {
      const policyTr = document.createElement("tr");
      policyTr.innerHTML = `
        <td>${model.label}</td>
        <td>${row.policy_name}</td>
        <td>${row.actual_win_count ?? "-"}</td>
        <td>${fmtNum(row.avg_actual_saved_vs_baseline_percent)}</td>
        <td>${fmtNum(row.avg_forecast_ci_error_abs_percent)}</td>
        <td>${fmtNum(row.avg_forecast_error_abs_percent)}</td>
      `;
      modelComparePolicyTableBody.appendChild(policyTr);
    });
  });
}

async function runModelComparison() {
  const payload = await apiPost("/api/research/model_compare/run", {
    lookback_days: 14,
    workload_hours_options: [1, 3, 6, 12, 24],
    window_hours_options: [8, 12, 24],
    max_scenarios: 24,
    stride_hours: 12,
    backfill_missing: true,
    model_keys: ["default_model", "cold_start_only_calibrated", "blended_cold_start_calibrated"],
  });
  renderModelComparison(payload);
  log(resultsLog, `Model comparison executed: ${payload.comparison_id}`);
}

async function loadModelComparison() {
  const payload = await apiGet("/api/research/model_compare/latest");
  renderModelComparison(payload);
  if (payload?.comparison_id) {
    log(resultsLog, `Loaded model comparison ${payload.comparison_id}`);
  }
}

async function loadResults() {
  const data = await apiGet("/api/results/latest");
  if (!data) {
    log(resultsLog, "No results yet");
    return;
  }

  renderSummary(data.summary, data.latest_gold, data.latest_evaluation);
  renderJobs(data.plan_jobs || []);
  renderEvaluation(data.latest_evaluation);
  renderExperiments(data.latest_experiments || []);
  log(resultsLog, "Loaded latest results snapshot");
}

document.getElementById("btnLoadResults").addEventListener("click", () => loadResults().catch(e => log(resultsLog, e.message)));
document.getElementById("btnLoadRealized").addEventListener("click", () => loadRealized().catch(e => log(resultsLog, e.message)));
document.getElementById("btnRunCalibration").addEventListener("click", () => runCalibration().catch(e => log(resultsLog, e.message)));
document.getElementById("btnLoadCalibration").addEventListener("click", () => loadCalibration().catch(e => log(resultsLog, e.message)));
document.getElementById("btnRunBacktest").addEventListener("click", () => runBacktest().catch(e => log(resultsLog, e.message)));
document.getElementById("btnLoadBacktest").addEventListener("click", () => loadBacktest().catch(e => log(resultsLog, e.message)));
document.getElementById("btnRunModelCompare").addEventListener("click", () => runModelComparison().catch(e => log(resultsLog, e.message)));
document.getElementById("btnLoadModelCompare").addEventListener("click", () => loadModelComparison().catch(e => log(resultsLog, e.message)));

(async function init() {
  await checkApi();
  await loadResults().catch(e => log(resultsLog, e.message));
  await loadRealized().catch(e => log(resultsLog, e.message));
  await loadCalibration().catch(e => log(resultsLog, e.message));
  await loadBacktest().catch(e => log(resultsLog, e.message));
  await loadModelComparison().catch(e => log(resultsLog, e.message));
})();
