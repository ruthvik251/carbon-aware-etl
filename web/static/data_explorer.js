const apiStatus = document.getElementById("apiStatus");
const dataLog = document.getElementById("dataLog");
const dataHeadRow = document.getElementById("dataHeadRow");
const dataBody = document.getElementById("dataBody");

const selectedLayerTitle = document.getElementById("selectedLayerTitle");
const selectedLayerBadge = document.getElementById("selectedLayerBadge");
const selectedLayerNarrative = document.getElementById("selectedLayerNarrative");
const selectedMetricPrimary = document.getElementById("selectedMetricPrimary");
const selectedMetricPrimaryHint = document.getElementById("selectedMetricPrimaryHint");
const selectedMetricSecondary = document.getElementById("selectedMetricSecondary");
const selectedMetricSecondaryHint = document.getElementById("selectedMetricSecondaryHint");
const selectedMetricTertiary = document.getElementById("selectedMetricTertiary");
const selectedMetricTertiaryHint = document.getElementById("selectedMetricTertiaryHint");

const cards = {
  bronze: document.getElementById("cardBronze"),
  silver: document.getElementById("cardSilver"),
  gold: document.getElementById("cardGold"),
};

let overviewCache = null;
let selectedLayer = "bronze";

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
  if (!res.ok || j.status === "error") throw new Error(j.detail || j.message);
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
  if (!value) return "N/A";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return String(value);
  return date.toISOString().replace("T", " ").slice(0, 19);
}

function shortPath(value) {
  if (!value) return "N/A";
  const normalized = String(value).replaceAll("\\", "/");
  const parts = normalized.split("/");
  return parts.slice(-3).join("/");
}

function renderTable(rows) {
  dataHeadRow.innerHTML = "";
  dataBody.innerHTML = "";

  if (!rows || !rows.length) {
    dataHeadRow.innerHTML = "<th>No data</th>";
    return;
  }

  const keys = Object.keys(rows[0]);
  keys.forEach(key => {
    const th = document.createElement("th");
    th.textContent = key;
    dataHeadRow.appendChild(th);
  });

  rows.forEach(row => {
    const tr = document.createElement("tr");
    keys.forEach(key => {
      const td = document.createElement("td");
      const value = row[key];
      td.textContent = typeof value === "object" && value !== null ? JSON.stringify(value) : (value ?? "");
      tr.appendChild(td);
    });
    dataBody.appendChild(tr);
  });
}

function setStageCardContent(layer, summary) {
  document.getElementById(`${layer}Description`).textContent = summary.description || "-";
  document.getElementById(`${layer}Purpose`).textContent = summary.purpose || "";

  if (layer === "bronze") {
    document.getElementById("bronzeSummary").textContent =
      `${summary.file_count || 0} raw files | latest hour ${fmtTs(summary.latest_hour_utc)} | updated ${fmtTs(summary.latest_modified_at)}`;
    return;
  }

  if (layer === "silver") {
    document.getElementById("silverSummary").textContent =
      `${summary.partition_count || 0} parquet partitions | latest hour ${fmtTs(summary.latest_partition_hour_utc)} | columns ${summary.columns?.length || 0}`;
    return;
  }

  document.getElementById("goldSummary").textContent =
    `${summary.file_count || 0} aggregate outputs | workload ${summary.window_hours ?? "N/A"}h | source partitions ${summary.source_partition_count ?? "N/A"}`;
}

function setSelectedLayer(layer) {
  selectedLayer = layer;
  Object.entries(cards).forEach(([key, element]) => {
    if (!element) return;
    element.classList.toggle("active", key === layer);
  });
}

function narrativeForLayer(layer, summary, sample) {
  if (layer === "bronze") {
    return `${summary.purpose || "Bronze preserves the source files exactly as downloaded."} In this snapshot the explorer found ${summary.file_count || 0} raw gzip files, with the latest source hour at ${fmtTs(summary.latest_hour_utc)}. The table below shows raw text lines from Wikimedia, which demonstrates that no cleaning or typing has happened yet and the lineage back to the source remains intact.`;
  }

  if (layer === "silver") {
    return `${summary.purpose || "Silver converts raw lines into structured records."} The latest partition corresponds to ${fmtTs(summary.latest_partition_hour_utc)}, and the schema currently exposes ${summary.columns?.length || 0} columns. The preview below shows typed rows instead of raw text, which is the key step that makes the dataset queryable, testable, and safe for downstream aggregation.`;
  }

  const topExample = summary.top_example;
  const topExampleText = topExample && topExample.article
    ? ` The latest Gold output already contains ranked analytics, for example ${topExample.article} with ${topExample.views ?? "N/A"} views at rank ${topExample.rank ?? "N/A"}.`
    : "";
  return `${summary.purpose || "Gold produces analytics-ready outputs for consumption."} This latest result summarizes ${summary.window_hours ?? "N/A"} workload hour(s) from ${summary.source_partition_count ?? "N/A"} Silver partition(s) across ${fmtTs(summary.window_start_utc)} to ${fmtTs(summary.window_end_utc)}.${topExampleText} The preview below is what a downstream analyst or dashboard would consume rather than the raw Bronze or Silver data.`;
}

function renderSelectedMetrics(layer, summary, sample) {
  selectedLayerTitle.textContent = `${layer.charAt(0).toUpperCase()}${layer.slice(1)} Layer`;
  selectedLayerBadge.textContent = layer.charAt(0).toUpperCase() + layer.slice(1);
  selectedLayerNarrative.textContent = narrativeForLayer(layer, summary, sample);

  if (layer === "bronze") {
    selectedMetricPrimary.textContent = shortPath(sample?.file || summary.latest_file);
    selectedMetricPrimaryHint.textContent = sample?.file || summary.latest_file || "No Bronze file yet";
    selectedMetricSecondary.textContent = fmtTs(summary.latest_hour_utc);
    selectedMetricSecondaryHint.textContent = `${summary.file_count || 0} raw gzip files available`;
    selectedMetricTertiary.textContent = `${sample?.lines?.length || 0} sample lines`;
    selectedMetricTertiaryHint.textContent = "Raw unparsed text from the source dump";
    return;
  }

  if (layer === "silver") {
    selectedMetricPrimary.textContent = shortPath(sample?.file || summary.latest_partition);
    selectedMetricPrimaryHint.textContent = sample?.file || summary.latest_partition || "No Silver partition yet";
    selectedMetricSecondary.textContent = fmtTs(summary.latest_partition_hour_utc);
    selectedMetricSecondaryHint.textContent = `${summary.partition_count || 0} parquet partition(s) available`;
    selectedMetricTertiary.textContent = `${summary.latest_row_count ?? 0} rows`;
    selectedMetricTertiaryHint.textContent = `${summary.columns?.length || 0} typed column(s): ${(summary.columns || []).slice(0, 5).join(", ") || "N/A"}`;
    return;
  }

  selectedMetricPrimary.textContent = shortPath(sample?.file || summary.latest_file);
  selectedMetricPrimaryHint.textContent = sample?.file || summary.latest_file || "No Gold output yet";
  selectedMetricSecondary.textContent = `${summary.window_hours ?? "N/A"}h window`;
  selectedMetricSecondaryHint.textContent = `${fmtTs(summary.window_start_utc)} -> ${fmtTs(summary.window_end_utc)}`;
  selectedMetricTertiary.textContent = `${summary.latest_row_count ?? 0} output rows`;
  selectedMetricTertiaryHint.textContent = `${summary.source_partition_count ?? "N/A"} source partition(s) | ${(summary.columns || []).slice(0, 5).join(", ") || "N/A"}`;
}

function normalizeRowsForLayer(layer, payload) {
  if (layer === "bronze") {
    return (payload.lines || []).map((line, index) => ({
      line_number: index + 1,
      raw_line: line,
    }));
  }
  return payload.rows || [];
}

async function loadOverview() {
  overviewCache = await apiGet("/api/data/overview");
  setStageCardContent("bronze", overviewCache.bronze || {});
  setStageCardContent("silver", overviewCache.silver || {});
  setStageCardContent("gold", overviewCache.gold || {});
  log(
    dataLog,
    `Loaded overview | bronze=${overviewCache.bronze?.file_count || 0} files | silver=${overviewCache.silver?.partition_count || 0} partitions | gold=${overviewCache.gold?.file_count || 0} outputs`
  );
}

async function loadLayerSample(layer) {
  const endpoints = {
    bronze: "/api/data/bronze/sample?lines=25",
    silver: "/api/data/silver/sample?rows=25",
    gold: "/api/data/gold/sample?rows=25",
  };

  const payload = await apiGet(endpoints[layer]);
  const summary = overviewCache?.[layer] || {};
  setSelectedLayer(layer);
  renderSelectedMetrics(layer, summary, payload);
  renderTable(normalizeRowsForLayer(layer, payload));
  log(dataLog, `${layer} sample loaded from ${payload.file || "N/A"}`);
}

document.getElementById("btnRefreshOverview").addEventListener("click", async () => {
  try {
    await loadOverview();
    await loadLayerSample(selectedLayer);
  } catch (e) {
    log(dataLog, e.message);
  }
});

document.getElementById("btnBronzeSample").addEventListener("click", () => loadLayerSample("bronze").catch(e => log(dataLog, e.message)));
document.getElementById("btnSilverSample").addEventListener("click", () => loadLayerSample("silver").catch(e => log(dataLog, e.message)));
document.getElementById("btnGoldSample").addEventListener("click", () => loadLayerSample("gold").catch(e => log(dataLog, e.message)));

(async function init() {
  await checkApi();
  await loadOverview().catch(e => log(dataLog, e.message));
  await loadLayerSample("bronze").catch(e => log(dataLog, e.message));
})();
