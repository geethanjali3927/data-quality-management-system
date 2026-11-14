"use strict";

const $ = (selector, root = document) => root.querySelector(selector);
const $$ = (selector, root = document) => [...root.querySelectorAll(selector)];
const notice = $("#notice");
let datasets = [];
let currentRunId = "";
let pollTimer = null;
let ruleById = new Map();

async function api(url, options = {}) {
  const headers = new Headers(options.headers || {});
  headers.set("Accept", "application/json");
  if (options.body && !(options.body instanceof FormData)) {
    headers.set("Content-Type", "application/json");
  }
  const response = await fetch(url, { ...options, headers });
  let body = null;
  try {
    body = await response.json();
  } catch {
    body = null;
  }
  if (!response.ok) {
    throw new Error(body?.error?.message || `Request failed (${response.status}).`);
  }
  return body;
}

function showNotice(message, isError = false) {
  notice.textContent = message;
  notice.classList.toggle("error", isError);
  notice.hidden = false;
  window.clearTimeout(showNotice.timeout);
  showNotice.timeout = window.setTimeout(() => { notice.hidden = true; }, 6500);
}

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, (character) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  })[character]);
}

function empty(message) {
  return `<div class="empty-state">${escapeHtml(message)}</div>`;
}

function table(headers, rows, message = "No data available.") {
  if (!rows.length) return empty(message);
  return `<table><thead><tr>${headers.map((header) => `<th>${escapeHtml(header)}</th>`).join("")}</tr></thead><tbody>${rows.join("")}</tbody></table>`;
}

function runBadge(status) {
  return `<span class="pill ${escapeHtml(status)}">${escapeHtml(status)}</span>`;
}

function formatPercent(value) {
  return `${Number(value || 0).toFixed(2)}%`;
}

function activateView(name) {
  $$(".view").forEach((view) => view.classList.toggle("active", view.id === `view-${name}`));
  $$(".nav-item").forEach((button) => button.classList.toggle("active", button.dataset.view === name));
  const title = $(`#view-${name} h1`);
  if (title) document.title = `${title.textContent} · YottaFlex Data Quality`;
  if (name === "overview") loadOverview();
  if (name === "datasets") loadDatasets();
  if (name === "schemas") loadSchemas();
  if (name === "rules") loadRules();
  if (name === "versions") loadRuleOptions();
  if (name === "history") loadRunHistory();
  if (name === "reports") loadReportOptions();
}

async function loadHealth() {
  const element = $("#api-status");
  try {
    const health = await api("/health");
    element.textContent = `API ${health.status}`;
    element.dataset.state = health.status === "ok" ? "ok" : "error";
  } catch {
    element.textContent = "API unavailable";
    element.dataset.state = "error";
  }
}

async function loadDatasets() {
  try {
    datasets = await api("/api/datasets");
    $$(".dataset-select").forEach((select) => {
      const current = select.value;
      const optional = select.name === "reference_dataset_id";
      select.innerHTML = `${optional ? '<option value="">None</option>' : ""}${datasets.map((dataset) => `<option value="${escapeHtml(dataset.dataset_id)}">${escapeHtml(dataset.name)} (${escapeHtml(dataset.dataset_id.slice(0, 8))})</option>`).join("")}`;
      if (datasets.some((dataset) => dataset.dataset_id === current)) select.value = current;
    });
    const target = $("#dataset-list");
    target.innerHTML = table(
      ["Name", "Description", "Active schema", "Created", "Dataset ID", "Actions"],
      datasets.map((dataset) => `<tr><td>${escapeHtml(dataset.name)}</td><td>${escapeHtml(dataset.description || "—")}</td><td>${dataset.active_schema_version ? `v${escapeHtml(dataset.active_schema_version.version)}` : "Not defined"}</td><td>${escapeHtml(dataset.created_at)}</td><td><code>${escapeHtml(dataset.dataset_id)}</code></td><td><button class="action-button" data-edit-dataset="${escapeHtml(dataset.dataset_id)}">Edit description</button></td></tr>`),
      "No datasets yet. Create one to begin.",
    );
    return datasets;
  } catch (error) {
    showNotice(error.message, true);
    throw error;
  }
}

async function loadOverview() {
  const cards = $("#overview-cards");
  cards.innerHTML = empty("Loading live workspace metrics…");
  try {
    const overview = await api("/api/overview");
    const values = [
      ["Datasets", overview.dataset_count],
      ["Rules", overview.rule_count],
      ["Pipeline runs", overview.run_count],
      ["Successful runs", overview.succeeded_runs],
      ["Failed runs", overview.failed_runs],
      ["Clean records", overview.clean_records],
      ["Quarantined records", overview.quarantined_records],
      ["Quality pass rate", formatPercent(overview.quality_pass_percentage)],
    ];
    cards.innerHTML = values.map(([label, value]) => `<div class="metric-card"><span>${escapeHtml(label)}</span><strong>${escapeHtml(value)}</strong></div>`).join("");
    $("#recent-runs").innerHTML = table(
      ["Run ID", "Status", "Created", "Actions"],
      overview.recent_runs.map((run) => `<tr><td><code>${escapeHtml(run.run_id)}</code></td><td>${runBadge(run.status)}</td><td>${escapeHtml(run.created_at)}</td><td><button class="action-button" data-run="${escapeHtml(run.run_id)}">Inspect</button></td></tr>`),
      "No pipeline runs yet.",
    );
    $("#severity-summary").innerHTML = Object.entries(overview.violations_by_severity).map(([key, count]) => `<div class="severity-item"><span>${escapeHtml(key)}</span><strong>${count}</strong></div>`).join("");
  } catch (error) {
    cards.innerHTML = empty("Dashboard data could not be loaded.");
    showNotice(error.message, true);
  }
}

async function loadSchemas() {
  const datasetId = $("#schema-form [name=dataset_id]").value || $("#rules-filter").value;
  if (!datasetId) {
    $("#schema-list").innerHTML = empty("Create or select a dataset to view schema versions.");
    return;
  }
  try {
    const versions = await api(`/api/datasets/${encodeURIComponent(datasetId)}/schemas`);
    $("#schema-list").innerHTML = table(
      ["Version", "Active", "Created", "Schema", "Action"],
      versions.map((item) => `<tr><td>v${item.version}</td><td>${item.active ? "Yes" : "No"}</td><td>${escapeHtml(item.created_at)}</td><td><code>${escapeHtml(JSON.stringify(item.schema))}</code></td><td>${item.active ? "Active" : `<button class="action-button" data-activate-schema="${escapeHtml(datasetId)}" data-version="${item.version}">Activate</button>`}</td></tr>`),
      "No schema versions exist for this dataset.",
    );
  } catch (error) {
    showNotice(error.message, true);
  }
}

async function loadRules() {
  const datasetId = $("#rules-filter").value || $("#rule-form [name=dataset_id]").value;
  if (!datasetId) {
    $("#rule-list").innerHTML = empty("Create or select a dataset to view rules.");
    return;
  }
  try {
    const rules = await api(`/api/datasets/${encodeURIComponent(datasetId)}/rules`);
    $("#rule-list").innerHTML = table(
      ["Name", "Type", "System managed", "Active version", "Description", "Rule ID"],
      rules.map((rule) => `<tr><td>${escapeHtml(rule.name)}</td><td>${escapeHtml(rule.rule_type)}</td><td>${rule.system_managed ? "Yes" : "No"}</td><td>${rule.active_version ? `v${rule.active_version.version}` : "—"}</td><td>${escapeHtml(rule.description || "—")}</td><td><code>${escapeHtml(rule.rule_id)}</code></td></tr>`),
      "No rules exist for this dataset.",
    );
  } catch (error) {
    showNotice(error.message, true);
  }
}

async function loadRuleOptions() {
  try {
    if (!datasets.length) datasets = await api("/api/datasets");
    const rulesByDataset = await Promise.all(datasets.map((dataset) => api(`/api/datasets/${encodeURIComponent(dataset.dataset_id)}/rules`)));
    const rules = rulesByDataset.flat();
    ruleById = new Map(rules.map((rule) => [rule.rule_id, rule]));
    $("#version-rule").innerHTML = rules.map((rule) => `<option value="${escapeHtml(rule.rule_id)}">${escapeHtml(rule.name)} · ${escapeHtml(rule.rule_id.slice(0, 8))}</option>`).join("");
    $("#version-form-rule").innerHTML = rules.filter((rule) => !rule.system_managed).map((rule) => `<option value="${escapeHtml(rule.rule_id)}">${escapeHtml(rule.name)} · ${escapeHtml(rule.rule_id.slice(0, 8))}</option>`).join("");
    await loadVersions();
  } catch (error) {
    showNotice(error.message, true);
  }
}

async function loadVersions() {
  const ruleId = $("#version-rule").value;
  if (!ruleId) {
    $("#version-list").innerHTML = empty("No rules are available.");
    return;
  }
  try {
    const versions = await api(`/api/rules/${encodeURIComponent(ruleId)}/versions`);
    $("#version-list").innerHTML = table(
      ["Version", "Active", "Severity", "Enabled", "Blocks record", "Created", "Configuration"],
      versions.map((item) => {
        const managed = ruleById.get(item.rule_id)?.system_managed;
        const action = item.active ? "Active" : managed ? "Managed" : `<button class="action-button" data-activate-rule="${escapeHtml(item.rule_id)}" data-version="${item.version}">Activate</button>`;
        return `<tr><td>v${item.version}</td><td>${item.active ? "Yes" : "No"}</td><td>${escapeHtml(item.severity)}</td><td>${item.enabled ? "Yes" : "No"}</td><td>${item.blocks_record ? "Yes" : "No"}</td><td>${escapeHtml(item.created_at)}</td><td><code>${escapeHtml(JSON.stringify(item.configuration_json))}</code>${action}</td></tr>`;
      }),
      "No versions exist for this rule.",
    );
  } catch (error) {
    showNotice(error.message, true);
  }
}

async function loadRunHistory() {
  const target = $("#run-history");
  target.innerHTML = empty("Loading run history…");
  try {
    const runs = await api("/api/runs?limit=100");
    target.innerHTML = table(
      ["Run ID", "Status", "Progress", "Input", "Clean", "Quarantined", "Created", "Actions"],
      runs.map((run) => {
        const totals = run.datasets.reduce((sum, item) => ({
          input: sum.input + item.input_records,
          clean: sum.clean + item.clean_records,
          quarantine: sum.quarantine + item.quarantined_records,
        }), { input: 0, clean: 0, quarantine: 0 });
        return `<tr><td><code>${escapeHtml(run.run_id)}</code></td><td>${runBadge(run.status)}</td><td>${escapeHtml(run.progress_percent)}%</td><td>${totals.input}</td><td>${totals.clean}</td><td>${totals.quarantine}</td><td>${escapeHtml(run.created_at)}</td><td><button class="action-button" data-run="${escapeHtml(run.run_id)}">Inspect</button></td></tr>`;
      }),
      "No runs have been submitted.",
    );
    await populateRunOptions(runs);
  } catch (error) {
    target.innerHTML = empty("Run history could not be loaded.");
    showNotice(error.message, true);
  }
}

async function populateRunOptions(runs = null) {
  const items = runs || await api("/api/runs?limit=100");
  const options = items.map((run) => `<option value="${escapeHtml(run.run_id)}">${escapeHtml(run.created_at)} · ${escapeHtml(run.status)} · ${escapeHtml(run.run_id.slice(0, 8))}</option>`).join("");
  $("#report-run").innerHTML = options;
}

async function loadReportOptions() {
  try {
    if (!datasets.length) datasets = await api("/api/datasets");
    $$(".dataset-select").forEach((select) => {
      if (select.id === "report-dataset") {
        select.innerHTML = datasets.map((item) => `<option value="${escapeHtml(item.dataset_id)}">${escapeHtml(item.name)}</option>`).join("");
      }
    });
    await populateRunOptions();
  } catch (error) {
    showNotice(error.message, true);
  }
}

function renderRunStatus(run) {
  currentRunId = run.run_id;
  $("#status-form [name=run_id]").value = run.run_id;
  const datasetRows = run.datasets.map((item) => `<tr><td><code>${escapeHtml(item.dataset_id)}</code></td><td>${runBadge(item.status)}</td><td>${item.progress_records}</td><td>${item.input_records}</td><td>${item.clean_records}</td><td>${item.quarantined_records}</td><td>${item.reconciled ? "Yes" : "No"}</td></tr>`);
  $("#status-result").innerHTML = `<div class="metric-grid"><div class="metric-card"><span>Status</span><strong>${runBadge(run.status)}</strong></div><div class="metric-card"><span>Progress</span><strong>${escapeHtml(run.progress_percent)}%</strong></div><div class="metric-card"><span>Records</span><strong>${run.processed_records} / ${run.total_records}</strong></div><div class="metric-card"><span>Retries</span><strong>${run.retry_count}</strong></div></div><div class="table-wrap">${table(["Dataset", "Status", "Processed", "Input", "Clean", "Quarantined", "Reconciled"], datasetRows, "No datasets in this run.")}</div>`;
  if (["queued", "running"].includes(run.status)) {
    window.clearTimeout(pollTimer);
    pollTimer = window.setTimeout(() => refreshRunStatus(run.run_id), 1800);
  }
}

async function refreshRunStatus(runId) {
  try {
    renderRunStatus(await api(`/api/runs/${encodeURIComponent(runId)}/status`));
  } catch (error) {
    showNotice(error.message, true);
  }
}

async function showRunReport(runId) {
  const target = $("#report-output");
  target.innerHTML = empty("Loading run metrics and results…");
  try {
    const [metrics, reconciliation, results] = await Promise.all([
      api(`/api/runs/${encodeURIComponent(runId)}/metrics`),
      api(`/api/runs/${encodeURIComponent(runId)}/reconciliation`),
      api(`/api/runs/${encodeURIComponent(runId)}/results?limit=100`),
    ]);
    const ruleRows = metrics.rules.map((rule) => `<tr><td>${escapeHtml(rule.dataset_name)}</td><td>${escapeHtml(rule.rule_name)}</td><td>v${rule.version}</td><td>${rule.evaluated_count}</td><td>${rule.passed_count}</td><td>${rule.failed_count}</td><td>${Number(rule.duration_ms).toFixed(2)} ms</td></tr>`);
    const violations = results.violations.map((item) => `<tr><td>${escapeHtml(item.dataset_name)}</td><td>${escapeHtml(item.rule_name)}</td><td>${escapeHtml(item.severity)}</td><td>${escapeHtml(item.error_code)}</td><td>${escapeHtml(item.source_file_name)}:${escapeHtml(item.source_row_number)}</td><td>${escapeHtml(item.message)}</td></tr>`);
    const exclusions = reconciliation.datasets.flatMap((item) => item.exclusions || []).map((item) => `<li>${escapeHtml(item.source_record_id)}: ${escapeHtml(item.reason)}</li>`).join("");
    target.innerHTML = `<div class="metric-grid">${[
      ["Input", metrics.input_records], ["Clean", metrics.clean_records], ["Quarantined", metrics.quarantined_records],
      ["Passed", metrics.passed_records], ["Violations", metrics.total_violations],
      ["Quality pass", formatPercent(metrics.quality_pass_percentage)],
      ["Rule duration", `${Number(metrics.rule_execution_duration_ms).toFixed(2)} ms`],
      ["Dataset duration", `${Number(metrics.dataset_processing_duration_ms).toFixed(2)} ms`],
    ].map(([label, value]) => `<div class="metric-card"><span>${escapeHtml(label)}</span><strong>${escapeHtml(value)}</strong></div>`).join("")}</div>
    <div class="panel"><h2>Violations by severity</h2><div class="severity-grid">${Object.entries(metrics.violations_by_severity).map(([key, value]) => `<div class="severity-item">${escapeHtml(key)}<strong>${value}</strong></div>`).join("")}</div></div>
    <div class="panel"><h2>Rule results</h2><div class="table-wrap">${table(["Dataset", "Rule", "Version", "Evaluated", "Passed", "Failed", "Duration"], ruleRows, "No rules were evaluated.")}</div></div>
    <div class="panel"><h2>Violations</h2><div class="table-wrap">${table(["Dataset", "Rule", "Severity", "Code", "Source", "Finding"], violations, "No violations were recorded.")}</div></div>
    <div class="panel"><h2>Reconciliation</h2><p>${reconciliation.reconciled ? "All dataset counts reconcile." : "Reconciliation is pending or incomplete."}</p><p>Input ${reconciliation.input_records} = clean ${reconciliation.clean_records} + quarantined ${reconciliation.quarantined_records} + explicitly accounted ${reconciliation.explicitly_accounted_records}</p>${exclusions ? `<ul>${exclusions}</ul>` : ""}</div>`;
  } catch (error) {
    target.innerHTML = empty("Run report could not be loaded.");
    showNotice(error.message, true);
  }
}

async function showDatasetReport(datasetId) {
  const target = $("#report-output");
  target.innerHTML = empty("Loading dataset quality summary…");
  try {
    const [summary, history] = await Promise.all([
      api(`/api/datasets/${encodeURIComponent(datasetId)}/quality-summary`),
      api(`/api/datasets/${encodeURIComponent(datasetId)}/history?limit=30`),
    ]);
    target.innerHTML = `<div class="metric-grid">${[
      ["Runs", summary.total_runs], ["Succeeded", summary.successful_runs], ["Failed", summary.failed_runs],
      ["Input", summary.input_records], ["Clean", summary.clean_records],
      ["Quarantined", summary.quarantined_records], ["Quality pass", formatPercent(summary.quality_pass_percentage)],
    ].map(([label, value]) => `<div class="metric-card"><span>${escapeHtml(label)}</span><strong>${escapeHtml(value)}</strong></div>`).join("")}</div>
    <div class="panel"><h2>Quality trend</h2><div class="table-wrap">${table(["Run ID", "Status", "Pass rate", "Input", "Clean", "Quarantined"], summary.quality_trend.map((item) => `<tr><td><code>${escapeHtml(item.run_id)}</code></td><td>${runBadge(item.status)}</td><td>${formatPercent(item.quality_pass_percentage)}</td><td>${item.input_records}</td><td>${item.clean_records}</td><td>${item.quarantined_records}</td></tr>`), "No completed run results yet.")}</div></div>
    <div class="panel"><h2>Publication and run history</h2><div class="table-wrap">${table(["Run ID", "Status", "Input", "Clean", "Quarantined", "Published"], history.runs.map((item) => `<tr><td><code>${escapeHtml(item.run_id)}</code></td><td>${runBadge(item.status)}</td><td>${item.input_records ?? 0}</td><td>${item.clean_records ?? 0}</td><td>${item.quarantined_records ?? 0}</td><td>${escapeHtml(item.published_at || "—")}</td></tr>`), "No dataset history yet.")}</div></div>`;
  } catch (error) {
    target.innerHTML = empty("Dataset report could not be loaded.");
    showNotice(error.message, true);
  }
}

async function loadQuarantine(runId) {
  const target = $("#quarantine-list");
  target.innerHTML = empty("Loading quarantined records…");
  try {
    const records = await api(`/api/runs/${encodeURIComponent(runId)}/quarantine?limit=100`);
    target.innerHTML = table(
      ["Dataset", "Source file", "Row", "Record ID", "Findings", "Action"],
      records.map((item) => `<tr><td>${escapeHtml(item.dataset_name)}</td><td>${escapeHtml(item.source_file_name)}</td><td>${escapeHtml(item.source_row_number)}</td><td><code>${escapeHtml(item.run_record_id)}</code></td><td>${item.violations.length + item.processing_errors.length}</td><td><button class="action-button" data-quarantine-record="${escapeHtml(item.run_record_id)}" data-run="${escapeHtml(runId)}">Details</button></td></tr>`),
      "No records are quarantined in this run.",
    );
  } catch (error) {
    target.innerHTML = empty("Quarantine records could not be loaded.");
    showNotice(error.message, true);
  }
}

document.addEventListener("click", async (event) => {
  const viewButton = event.target.closest("[data-view]");
  if (viewButton) {
    event.preventDefault();
    activateView(viewButton.dataset.view);
    return;
  }
  const runButton = event.target.closest("[data-run]");
  if (runButton) {
    const runId = runButton.dataset.run;
    activateView("run-status");
    await refreshRunStatus(runId);
    return;
  }
  const activateButton = event.target.closest("[data-activate-rule]");
  if (activateButton) {
    if (!window.confirm(`Activate rule version ${activateButton.dataset.version}?`)) return;
    try {
      await api(`/api/rules/${encodeURIComponent(activateButton.dataset.activateRule)}/versions/${activateButton.dataset.version}/activate`, { method: "POST" });
      showNotice("Rule version activated.");
      await loadVersions();
    } catch (error) { showNotice(error.message, true); }
    return;
  }
  const recordButton = event.target.closest("[data-quarantine-record]");
  if (recordButton) {
    try {
      const detail = await api(`/api/runs/${encodeURIComponent(recordButton.dataset.run)}/quarantine/${encodeURIComponent(recordButton.dataset.quarantineRecord)}`);
      const output = $("#quarantine-detail");
      output.textContent = JSON.stringify(detail, null, 2);
      output.hidden = false;
    } catch (error) { showNotice(error.message, true); }
    return;
  }
  const schemaButton = event.target.closest("[data-activate-schema]");
  if (schemaButton) {
    if (!window.confirm(`Activate schema version ${schemaButton.dataset.version}?`)) return;
    try {
      await api(`/api/datasets/${encodeURIComponent(schemaButton.dataset.activateSchema)}/schemas/${schemaButton.dataset.version}/activate`, { method: "POST" });
      showNotice("Schema version activated.");
      await loadSchemas();
      await loadDatasets();
    } catch (error) { showNotice(error.message, true); }
    return;
  }
  const editDatasetButton = event.target.closest("[data-edit-dataset]");
  if (editDatasetButton) {
    const dataset = datasets.find((item) => item.dataset_id === editDatasetButton.dataset.editDataset);
    if (!dataset) return;
    const description = window.prompt("Update dataset description:", dataset.description || "");
    if (description === null) return;
    try {
      await api(`/api/datasets/${encodeURIComponent(dataset.dataset_id)}`, {
        method: "PATCH",
        body: JSON.stringify({ description }),
      });
      showNotice("Dataset description updated.");
      await loadDatasets();
    } catch (error) { showNotice(error.message, true); }
  }
});

$("#dataset-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  const data = new FormData(form);
  try {
    await api("/api/datasets", { method: "POST", body: JSON.stringify({ name: data.get("name"), description: data.get("description") || null }) });
    form.reset();
    showNotice("Dataset created.");
    await loadDatasets();
  } catch (error) { showNotice(error.message, true); }
});

$("#schema-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  try {
    const schema = JSON.parse(new FormData(form).get("schema"));
    await api(`/api/datasets/${encodeURIComponent(form.elements.dataset_id.value)}/schemas`, { method: "POST", body: JSON.stringify(schema) });
    showNotice("Schema created and activated.");
    await loadSchemas();
    await loadDatasets();
  } catch (error) { showNotice(error instanceof SyntaxError ? "Schema document must be valid JSON." : error.message, true); }
});

$("#rule-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  const data = new FormData(form);
  try {
    const configuration = JSON.parse(data.get("configuration"));
    const datasetId = data.get("dataset_id");
    const identity = await api(`/api/datasets/${encodeURIComponent(datasetId)}/rules`, {
      method: "POST",
      body: JSON.stringify({ name: data.get("name"), rule_type: data.get("rule_type"), description: null }),
    });
    await api(`/api/rules/${encodeURIComponent(identity.rule_id)}/versions`, {
      method: "POST",
      body: JSON.stringify({
        configuration, severity: data.get("severity"), enabled: data.has("enabled"),
        blocks_record: data.has("blocks_record"),
        reference_dataset_id: data.get("reference_dataset_id") || null,
      }),
    });
    showNotice("Rule and initial version created.");
    form.reset();
    form.elements.enabled.checked = true;
    await loadRules();
    await loadRuleOptions();
  } catch (error) { showNotice(error instanceof SyntaxError ? "Rule configuration must be valid JSON." : error.message, true); }
});

$("#rule-version-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  const data = new FormData(form);
  try {
    const configuration = JSON.parse(data.get("configuration"));
    await api(`/api/rules/${encodeURIComponent(data.get("rule_id"))}/versions`, {
      method: "POST",
      body: JSON.stringify({
        configuration,
        severity: data.get("severity"),
        enabled: data.has("enabled"),
        blocks_record: data.has("blocks_record"),
        reference_dataset_id: data.get("reference_dataset_id") || null,
      }),
    });
    showNotice("Rule version created and activated.");
    await loadVersions();
  } catch (error) {
    showNotice(error instanceof SyntaxError ? "Rule configuration must be valid JSON." : error.message, true);
  }
});

$("#upload-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  const data = new FormData(form);
  const datasetId = data.get("dataset_id");
  const file = data.get("file");
  const headers = {};
  if (data.get("idempotency_key")) headers["Idempotency-Key"] = data.get("idempotency_key");
  $("#upload-result").hidden = false;
  $("#upload-result").textContent = "Uploading and queueing run…";
  try {
    const result = await api(`/api/datasets/${encodeURIComponent(datasetId)}/uploads`, { method: "POST", body: new FormData(form), headers });
    $("#upload-result").innerHTML = `<h2>Run queued</h2><p>Run ID: <code>${escapeHtml(result.run_id)}</code> · ${runBadge(result.status)}</p><button class="button secondary" type="button" data-run="${escapeHtml(result.run_id)}">Monitor run</button>`;
    showNotice("CSV accepted and run submitted.");
  } catch (error) {
    $("#upload-result").textContent = error.message;
    showNotice(error.message, true);
  }
});

$("#run-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  const data = new FormData(form);
  try {
    const request = JSON.parse(data.get("request"));
    const headers = {};
    if (data.get("idempotency_key")) headers["Idempotency-Key"] = data.get("idempotency_key");
    const run = await api("/api/runs", { method: "POST", body: JSON.stringify(request), headers });
    $("#run-submit-result").hidden = false;
    $("#run-submit-result").innerHTML = `<h2>Run submitted</h2><p><code>${escapeHtml(run.run_id)}</code> · ${runBadge(run.status)}</p><button class="button secondary" type="button" data-run="${escapeHtml(run.run_id)}">Monitor run</button>`;
    showNotice("Pipeline run submitted.");
  } catch (error) { showNotice(error instanceof SyntaxError ? "Run request must be valid JSON." : error.message, true); }
});

$("#status-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  await refreshRunStatus(new FormData(event.currentTarget).get("run_id"));
});

$("#cancel-run").addEventListener("click", async () => {
  if (!currentRunId || !window.confirm("Cancel this pipeline run?")) return;
  try {
    window.clearTimeout(pollTimer);
    renderRunStatus(await api(`/api/runs/${encodeURIComponent(currentRunId)}/cancel`, { method: "POST" }));
    showNotice("Cancellation requested.");
  } catch (error) { showNotice(error.message, true); }
});

$("#load-run-report").addEventListener("click", () => {
  const runId = $("#report-run").value;
  if (runId) showRunReport(runId);
});

$("#load-dataset-report").addEventListener("click", () => {
  const datasetId = $("#report-dataset").value;
  if (datasetId) showDatasetReport(datasetId);
});

$("#quarantine-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  await loadQuarantine(new FormData(event.currentTarget).get("run_id"));
});

$("#dataset-quarantine-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  try {
    const datasetId = new FormData(event.currentTarget).get("dataset_id");
    const records = await api(`/api/datasets/${encodeURIComponent(datasetId)}/quarantine?limit=100`);
    $("#dataset-quarantine-list").innerHTML = table(
      ["Dataset", "Run ID", "Source file", "Row", "Record ID"],
      records.map((item) => `<tr><td>${escapeHtml(item.dataset_name)}</td><td><code>${escapeHtml(item.run_id)}</code></td><td>${escapeHtml(item.source_file_name)}</td><td>${escapeHtml(item.source_row_number)}</td><td><code>${escapeHtml(item.run_record_id)}</code></td></tr>`),
      "No dataset records are quarantined.",
    );
  } catch (error) { showNotice(error.message, true); }
});

$("#rules-filter").addEventListener("change", loadRules);
$("#rules-filter").addEventListener("change", loadSchemas);
$("#schema-form [name=dataset_id]").addEventListener("change", loadSchemas);
$("#version-rule").addEventListener("change", loadVersions);
$("#refresh-datasets").addEventListener("click", loadDatasets);
$("#refresh-schemas").addEventListener("click", loadSchemas);
$("#refresh-rules").addEventListener("click", loadRules);
$("#refresh-history").addEventListener("click", loadRunHistory);
$("#refresh-overview").addEventListener("click", loadOverview);

loadHealth();
loadDatasets().then(loadOverview).catch(() => {});
