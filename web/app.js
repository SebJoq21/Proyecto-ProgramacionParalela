const PAGE_SIZE = 25;

let currentMetadata = null;
let currentPage = 0;
let isSearchMode = false;

const el = (id) => document.getElementById(id);

function showBanner(message, isError = false) {
  const banner = el("statusBanner");
  banner.textContent = message;
  banner.classList.remove("hidden", "error");
  if (isError) banner.classList.add("error");
}

function hideBanner() {
  el("statusBanner").classList.add("hidden");
}

function formatBytes(bytes) {
  if (!bytes || bytes <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB"];
  let idx = 0;
  let val = bytes;
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024;
    idx++;
  }
  return `${val.toFixed(idx === 0 ? 0 : 2)} ${units[idx]}`;
}

function escapeHtml(text) {
  return String(text ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

async function apiFetch(url, options = {}) {
  const res = await fetch(url, options);
  const data = await res.json();
  if (!res.ok) {
    throw new Error(data.error || `Error HTTP ${res.status}`);
  }
  return data;
}

// ==================== CARGA DE DATASETS REALES ====================

async function loadDatasetsList() {
  try {
    const data = await apiFetch("/api/datasets");
    const select = el("datasetSelect");
    select.innerHTML = "";
    if (!data.datasets || data.datasets.length === 0) {
      select.innerHTML = `<option value="">(Coloca un .csv real en dataset/)</option>`;
      return;
    }
    data.datasets.forEach((name) => {
      const opt = document.createElement("option");
      opt.value = name;
      opt.textContent = name;
      select.appendChild(opt);
    });
  } catch (err) {
    showBanner(`Error listando datasets: ${err.message}`, true);
  }
}

async function uploadSelectedCsv(event) {
  const file = event.target.files && event.target.files[0];
  if (!file) return;
  setButtonsDisabled(true);
  showBanner(`Subiendo e importando "${file.name}" (${formatBytes(file.size)}) a formato binario LSDFS...`);
  try {
    const res = await apiFetch(`/api/datasets/upload?file=${encodeURIComponent(file.name)}`, {
      method: "POST",
      headers: { "Content-Type": "text/csv" },
      body: file,
    });
    currentPage = 0;
    isSearchMode = false;
    await loadDatasetsList();
    el("datasetSelect").value = res.file;
    renderMetadata(res.metadata);
    await Promise.all([loadMetrics(), loadRecords()]);
    showBanner(`Dataset "${res.file}" subido e importado en ${res.loadTimeMs} ms (${res.metadata.totalRecords.toLocaleString()} registros).`);
  } catch (err) {
    showBanner(`Error subiendo CSV: ${err.message}`, true);
  } finally {
    event.target.value = "";
    setButtonsDisabled(false);
  }
}

async function loadSelectedCsv() {
  const file = el("datasetSelect").value;
  if (!file) {
    showBanner("Coloca un archivo .csv real dentro de la carpeta Proyecto/dataset/ primero.", true);
    return;
  }
  setButtonsDisabled(true);
  showBanner(`Importando dataset real "${file}" a formato binario LSDFS...`);
  try {
    const res = await apiFetch(`/api/datasets/load?file=${encodeURIComponent(file)}`, { method: "POST" });
    currentPage = 0;
    isSearchMode = false;
    renderMetadata(res.metadata);
    await Promise.all([loadMetrics(), loadRecords()]);
    showBanner(`Dataset "${file}" cargado en ${res.loadTimeMs} ms (${res.metadata.totalRecords} registros).`);
  } catch (err) {
    showBanner(`Error cargando CSV: ${err.message}`, true);
  } finally {
    setButtonsDisabled(false);
  }
}

// ==================== METADATA ====================

async function loadMetadata() {
  const meta = await apiFetch("/api/metadata");
  renderMetadata(meta);
}

function renderMetadata(meta) {
  currentMetadata = meta;
  el("cpuBadge").textContent = `vCPUs: ${meta.availableCores ?? "-"}`;

  if (!meta || !meta.loaded) {
    el("metaDataset").textContent = "Sin cargar";
    el("metaTotal").textContent = "0";
    el("metaActive").textContent = "0";
    el("metaDeleted").textContent = "0";
    el("metaFrag").textContent = "0%";
    el("metaSize").textContent = "0 B";
    el("schemaBody").innerHTML = `<tr><td colspan="3" class="muted">Coloca un CSV real en dataset/ y cárgalo arriba</td></tr>`;
    el("indexesBody").innerHTML = `<tr><td colspan="4" class="muted">Sin índices</td></tr>`;
    el("dynamicFields").innerHTML = "";
    return;
  }

  el("metaDataset").textContent = meta.datasetName;
  el("metaTotal").textContent = meta.totalRecords.toLocaleString();
  el("metaActive").textContent = meta.activeRecords.toLocaleString();
  el("metaDeleted").textContent = meta.deletedRecords.toLocaleString();
  el("metaFrag").textContent = `${meta.fragmentationPercent}%`;
  el("metaSize").textContent = formatBytes(meta.dataFileSizeBytes);

  // Esquema
  el("schemaBody").innerHTML = meta.schema
    .map(
      (f) => `<tr>
        <td><strong>${escapeHtml(f.name)}</strong></td>
        <td><code>${escapeHtml(f.type)}</code></td>
        <td>${f.indexable ? '<span class="badge badge-ok">Sí</span>' : '<span class="muted">No</span>'}</td>
      </tr>`
    )
    .join("");

  // Indices binarios
  if (!meta.indexes || meta.indexes.length === 0) {
    el("indexesBody").innerHTML = `<tr><td colspan="4" class="muted">Ejecuta INDEX() para construir los archivos .bin</td></tr>`;
  } else {
    el("indexesBody").innerHTML = meta.indexes
      .map(
        (idx) => `<tr>
          <td><strong>${escapeHtml(idx.fieldName)}</strong></td>
          <td>${idx.entryCount.toLocaleString()}</td>
          <td>${formatBytes(idx.fileSizeBytes)}</td>
          <td>${
            idx.upToDate
              ? '<span class="badge badge-ok">Actualizado</span>'
              : '<span class="badge badge-warn">Desactualizado</span>'
          }</td>
        </tr>`
      )
      .join("");
  }

  // Selector de campo de busqueda
  const searchField = el("searchField");
  const prevSelection = searchField.value;
  const indexableFields = meta.schema.filter((f) => f.indexable);
  searchField.innerHTML = indexableFields
    .map((f) => `<option value="${escapeHtml(f.name)}">${escapeHtml(f.name)} (${f.type})</option>`)
    .join("");
  if (prevSelection && indexableFields.some((f) => f.name === prevSelection)) {
    searchField.value = prevSelection;
  }

  // Formulario dinamico (solo regenerar si no estamos editando)
  if (!el("editOffset").value) {
    renderDynamicForm(meta.schema);
  }
}

function renderDynamicForm(schema, values = null) {
  const container = el("dynamicFields");
  container.innerHTML = schema
    .map((f, i) => {
      const val = values ? values[i] ?? "" : "";
      const inputType = f.type === "INT" || f.type === "LONG" || f.type === "DOUBLE" ? "number" : "text";
      const step = f.type === "DOUBLE" ? 'step="any"' : "";
      const req = i === 0 ? "required" : "";
      return `<label>
        ${escapeHtml(f.name)} (${f.type})
        <input type="${inputType}" ${step} name="${escapeHtml(f.name)}" value="${escapeHtml(val)}" ${req} />
      </label>`;
    })
    .join("");
}

// ==================== SERVICIO INDEX() Y PACK() ====================

async function runIndex() {
  const strategy = el("indexStrategy").value;
  const threads = el("indexThreads").value;
  setButtonsDisabled(true);
  showBanner(`Ejecutando INDEX() con estrategia ${strategy} y ${threads} hilo(s)...`);
  try {
    const res = await apiFetch(`/api/index?strategy=${encodeURIComponent(strategy)}&threads=${threads}`, {
      method: "POST",
    });
    renderMetadata(res.metadata);
    await loadMetrics();
    const b = res.benchmark;
    showBanner(
      `INDEX() [${b.strategy}, ${b.threads} hilos] completado en ${b.executionTimeMs} ms ` +
        `(Response Time: ${b.responseTimeMs} ms | Speedup: ${b.speedup}x | Eficiencia: ${b.efficiencyPercent}%).`
    );
  } catch (err) {
    showBanner(`Error en INDEX(): ${err.message}`, true);
  } finally {
    setButtonsDisabled(false);
  }
}

async function runPack() {
  const strategy = el("packStrategy").value;
  const threads = el("packThreads").value;
  const reindex = el("packReindex").checked;
  const indexStrategy = el("indexStrategy").value;
  setButtonsDisabled(true);
  showBanner(`Ejecutando PACK() binario (${strategy}, ${threads} hilo(s))...`);
  try {
    const url =
      `/api/pack?strategy=${encodeURIComponent(strategy)}&threads=${threads}` +
      `&reindex=${reindex}&indexStrategy=${encodeURIComponent(indexStrategy)}`;
    const res = await apiFetch(url, { method: "POST" });
    renderMetadata(res.metadata);
    await Promise.all([loadMetrics(), loadRecords()]);
    const b = res.benchmark;
    showBanner(
      `PACK() [${b.strategy}, ${b.threads} hilos] completado en ${b.executionTimeMs} ms | ` +
        `Espacio recuperado: ${b.spaceRecoveredPercent}% (${formatBytes(b.bytesBefore)} -> ${formatBytes(b.bytesAfter)}) | ` +
        `Speedup: ${b.speedup}x.`
    );
  } catch (err) {
    showBanner(`Error en PACK(): ${err.message}`, true);
  } finally {
    setButtonsDisabled(false);
  }
}

async function runBatchDelete() {
  setButtonsDisabled(true);
  showBanner("Marcando 30% de registros activos como eliminados (Flag = 0)...");
  try {
    const res = await apiFetch("/api/data/delete-batch?percent=30", { method: "POST" });
    await Promise.all([loadMetadata(), loadRecords()]);
    showBanner(`Se marcaron ${res.deletedCount.toLocaleString()} registros como eliminados (Flag = 0). Ahora puedes ejecutar PACK().`);
  } catch (err) {
    showBanner(`Error en borrado lógico por lote: ${err.message}`, true);
  } finally {
    setButtonsDisabled(false);
  }
}

// ==================== METRICAS HPC ====================

async function loadMetrics() {
  const list = await apiFetch("/api/metrics");
  const tbody = el("metricsBody");
  if (!list || list.length === 0) {
    tbody.innerHTML = `<tr><td colspan="9" class="muted">Ejecuta INDEX() o PACK() para registrar métricas comparativas</td></tr>`;
    return;
  }
  tbody.innerHTML = list
    .slice()
    .reverse()
    .map(
      (b) => `<tr>
        <td><strong>${escapeHtml(b.operation)}</strong></td>
        <td><code>${escapeHtml(b.strategy)}</code></td>
        <td>${b.threads}</td>
        <td><strong>${b.executionTimeMs}</strong> ms</td>
        <td>${b.responseTimeMs} ms</td>
        <td><strong>${b.speedup}x</strong></td>
        <td>${b.efficiencyPercent}%</td>
        <td>${b.ioThroughputMBs} MB/s</td>
        <td>${b.spaceRecoveredPercent > 0 ? `<span class="badge badge-ok">${b.spaceRecoveredPercent}%</span>` : "-"}</td>
      </tr>`
    )
    .join("");
}

// ==================== GESTION Y CONSULTA DE DATOS ====================

async function loadRecords() {
  if (!currentMetadata || !currentMetadata.loaded) {
    el("dataBody").innerHTML = `<tr><td colspan="3" class="muted">Sin datos cargados</td></tr>`;
    return;
  }
  isSearchMode = false;
  el("searchLatencyBadge").classList.add("hidden");
  const onlyActive = el("onlyActiveCheck").checked;
  const skip = currentPage * PAGE_SIZE;
  const res = await apiFetch(`/api/data?skip=${skip}&limit=${PAGE_SIZE}&onlyActive=${onlyActive}`);
  renderRecordsTable(res.records);
  el("pageInfo").textContent = `Página ${currentPage + 1} · Mostrando ${res.count} registros`;
  el("btnPrevPage").disabled = currentPage === 0;
  el("btnNextPage").disabled = res.count < PAGE_SIZE;
}

async function searchRecords() {
  const field = el("searchField").value;
  const value = el("searchValue").value.trim();
  if (!field || !value) {
    showBanner("Selecciona un campo indexado e ingresa un valor a buscar.", true);
    return;
  }
  try {
    const res = await apiFetch(
      `/api/data/search?field=${encodeURIComponent(field)}&value=${encodeURIComponent(value)}&limit=100`
    );
    isSearchMode = true;
    renderRecordsTable(res.records);
    const badge = el("searchLatencyBadge");
    badge.textContent = `Búsqueda binaria O(log N): ${res.searchTimeMs} ms (${res.count} resultados)`;
    badge.classList.remove("hidden");
    el("pageInfo").textContent = `Resultados de búsqueda en índice "${field}" = "${value}"`;
    el("btnPrevPage").disabled = true;
    el("btnNextPage").disabled = true;
    hideBanner();
  } catch (err) {
    showBanner(`Error buscando en índice: ${err.message}`, true);
  }
}

function renderRecordsTable(records) {
  const schema = currentMetadata.schema;
  const headerRow = el("dataHeaderRow");
  headerRow.innerHTML =
    `<th>Offset (B)</th><th>Estado</th>` +
    schema.map((f) => `<th>${escapeHtml(f.name)}</th>`).join("") +
    `<th>Acciones</th>`;

  const tbody = el("dataBody");
  if (!records || records.length === 0) {
    tbody.innerHTML = `<tr><td colspan="${schema.length + 3}" class="muted">No se encontraron registros</td></tr>`;
    return;
  }

  tbody.innerHTML = records
    .map((r) => {
      const cells = r.values.map((v) => `<td>${escapeHtml(v)}</td>`).join("");
      const statusBadge = r.active
        ? `<span class="badge badge-ok">Flag = 1</span>`
        : `<span class="badge badge-warn">Flag = 0</span>`;
      const actions = r.active
        ? `<button class="btn btn-outline btn-sm btn-edit" data-offset="${r.offset}">Editar</button>
           <button class="btn btn-danger-outline btn-sm btn-del" data-offset="${r.offset}">Eliminar</button>`
        : `<span class="muted">Eliminado</span>`;
      return `<tr>
        <td><code>${r.offset}</code></td>
        <td>${statusBadge}</td>
        ${cells}
        <td>${actions}</td>
      </tr>`;
    })
    .join("");

  tbody.querySelectorAll(".btn-edit").forEach((btn, idx) => {
    const rec = records.find((r) => String(r.offset) === btn.dataset.offset);
    btn.addEventListener("click", () => startEditRecord(rec));
  });

  tbody.querySelectorAll(".btn-del").forEach((btn) => {
    btn.addEventListener("click", () => deleteRecord(btn.dataset.offset));
  });
}

function startEditRecord(record) {
  el("editOffset").value = record.offset;
  el("recordFormTitle").textContent = `Actualizar Registro (Offset ${record.offset})`;
  el("btnSaveRecord").textContent = "Actualizar Registro";
  el("btnCancelEdit").classList.remove("hidden");
  renderDynamicForm(currentMetadata.schema, record.values);
  el("recordForm").scrollIntoView({ behavior: "smooth", block: "center" });
}

function cancelEdit() {
  el("editOffset").value = "";
  el("recordFormTitle").textContent = "Insertar Nuevo Registro";
  el("btnSaveRecord").textContent = "Guardar Registro";
  el("btnCancelEdit").classList.add("hidden");
  if (currentMetadata && currentMetadata.loaded) {
    renderDynamicForm(currentMetadata.schema);
  }
}

async function saveRecord(event) {
  event.preventDefault();
  if (!currentMetadata || !currentMetadata.loaded) return;

  const formData = new FormData(el("recordForm"));
  const body = new URLSearchParams();
  for (const [k, v] of formData.entries()) {
    body.append(k, v);
  }

  const editOffset = el("editOffset").value;
  try {
    if (editOffset) {
      await apiFetch(`/api/data?offset=${encodeURIComponent(editOffset)}`, {
        method: "PUT",
        headers: { "Content-Type": "application/x-www-form-urlencoded" },
        body: body.toString(),
      });
      showBanner(`Registro actualizado (el offset ${editOffset} pasó a Flag=0 y se anexó la nueva versión). Reindexa si deseas buscarlo.`);
      cancelEdit();
    } else {
      const res = await apiFetch("/api/data", {
        method: "POST",
        headers: { "Content-Type": "application/x-www-form-urlencoded" },
        body: body.toString(),
      });
      showBanner(`Registro insertado en offset ${res.offset}.`);
      renderDynamicForm(currentMetadata.schema);
    }
    await Promise.all([loadMetadata(), loadRecords()]);
  } catch (err) {
    showBanner(`Error guardando registro: ${err.message}`, true);
  }
}

async function deleteRecord(offset) {
  try {
    await apiFetch(`/api/data?offset=${encodeURIComponent(offset)}`, { method: "DELETE" });
    showBanner(`Registro en offset ${offset} marcado como eliminado (Flag = 0).`);
    await Promise.all([loadMetadata(), isSearchMode ? searchRecords() : loadRecords()]);
  } catch (err) {
    showBanner(`Error eliminando registro: ${err.message}`, true);
  }
}

function setButtonsDisabled(disabled) {
  ["btnLoadDataset", "btnUploadCsv", "btnRunIndex", "btnRunPack", "btnBatchDelete"].forEach((id) => {
    const node = el(id);
    if (node) node.disabled = disabled;
  });
}

// ==================== INICIALIZACION ====================

async function refreshAll() {
  await loadDatasetsList();
  await loadMetadata();
  await loadMetrics();
  await loadRecords();
}

document.addEventListener("DOMContentLoaded", () => {
  el("btnLoadDataset").addEventListener("click", loadSelectedCsv);
  el("btnUploadCsv").addEventListener("click", () => el("csvFileInput").click());
  el("csvFileInput").addEventListener("change", uploadSelectedCsv);
  el("btnRefreshAll").addEventListener("click", refreshAll);
  el("btnRunIndex").addEventListener("click", runIndex);
  el("btnRunPack").addEventListener("click", runPack);
  el("btnBatchDelete").addEventListener("click", runBatchDelete);
  el("btnClearMetrics").addEventListener("click", async () => {
    await apiFetch("/api/metrics", { method: "DELETE" });
    await loadMetrics();
  });
  el("btnSearch").addEventListener("click", searchRecords);
  el("btnResetList").addEventListener("click", () => {
    el("searchValue").value = "";
    currentPage = 0;
    loadRecords();
  });
  el("onlyActiveCheck").addEventListener("change", () => {
    currentPage = 0;
    loadRecords();
  });
  el("btnPrevPage").addEventListener("click", () => {
    if (currentPage > 0) {
      currentPage--;
      loadRecords();
    }
  });
  el("btnNextPage").addEventListener("click", () => {
    currentPage++;
    loadRecords();
  });
  el("recordForm").addEventListener("submit", saveRecord);
  el("btnCancelEdit").addEventListener("click", cancelEdit);

  refreshAll().catch((err) => showBanner(`Error inicializando: ${err.message}`, true));
});
