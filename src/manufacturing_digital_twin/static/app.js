const state = {
  meta: null,
  overview: null,
  devices: [],
  alerts: [],
  pipeline: null,
  selectedDevice: null,
  series: null,
  lineFilter: "all",
  inFlight: false,
};

const $ = (id) => document.getElementById(id);
const numberFormatter = new Intl.NumberFormat("ru-RU");

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}

function fmtNumber(value, digits = 2) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) return "—";
  return Number(value).toLocaleString("ru-RU", {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  });
}

function fmtInt(value) {
  if (value === null || value === undefined) return "—";
  return numberFormatter.format(Number(value));
}

function formatTime(iso) {
  if (!iso) return "—";
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "—";
  return date.toLocaleTimeString("ru-RU", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function formatDateTime(iso) {
  if (!iso) return "—";
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "—";
  return date.toLocaleString("ru-RU", {
    day: "2-digit",
    month: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function showError(message) {
  const el = $("errorBanner");
  if (!message) {
    el.hidden = true;
    el.textContent = "";
    return;
  }
  el.hidden = false;
  el.textContent = message;
}

async function fetchJson(url) {
  const response = await fetch(url, { cache: "no-store" });
  if (!response.ok) {
    throw new Error(`${url}: HTTP ${response.status}`);
  }
  return response.json();
}

function statusLabel(status) {
  if (status === "ok") return "Поток активен";
  if (status === "stale") return "Данные устарели";
  if (status === "no_data") return "Нет данных";
  return status || "Неизвестно";
}

function deviceStatusLabel(status) {
  if (status === "ok") return "Норма";
  if (status === "alarm") return "Авария";
  if (status === "stale") return "Устарело";
  return "Нет данных";
}

function alertTypeLabel(type) {
  if (type === "temperature") return "Температура";
  if (type === "vibration") return "Вибрация";
  return type || "Событие";
}

function alertSeverityLabel(severity) {
  if (severity === "critical") return "критично";
  if (severity === "warning") return "внимание";
  return severity || "";
}

function populateLineFilter() {
  const select = $("lineFilter");
  const current = select.value;
  select.innerHTML = '<option value="all">Все линии</option>';
  for (const line of state.meta?.lines || []) {
    const option = document.createElement("option");
    option.value = line.line_id;
    option.textContent = line.name;
    select.appendChild(option);
  }
  select.value = current || "all";
  state.lineFilter = select.value;
}

function populateDeviceFilter() {
  const select = $("deviceFilter");
  const previous = select.value;
  const filtered = state.devices.filter(
    (device) => state.lineFilter === "all" || device.line_id === state.lineFilter,
  );
  select.innerHTML = "";
  for (const device of filtered) {
    const option = document.createElement("option");
    option.value = device.device_id;
    option.textContent = device.device_id;
    select.appendChild(option);
  }
  if (filtered.some((device) => device.device_id === previous)) {
    select.value = previous;
  } else if (filtered.some((device) => device.device_id === state.selectedDevice)) {
    select.value = state.selectedDevice;
  } else if (filtered.length) {
    select.value = filtered[0].device_id;
  }
  state.selectedDevice = select.value || null;
}

function setSelectedDevice(deviceId, updateFilter = true) {
  if (!deviceId) return;
  state.selectedDevice = deviceId;
  state.series = null;
  if (updateFilter) {
    $("deviceFilter").value = deviceId;
  }
  const filter = $("deviceFilter");
  if (filter.value !== deviceId && [...filter.options].some((o) => o.value === deviceId)) {
    filter.value = deviceId;
  }
  renderDevices();
  refreshSeries();
}

function renderOverview() {
  const overview = state.overview;
  if (!overview) return;
  $("sourceLabel").textContent = `Источник: ${overview.source_label || "—"}`;
  const pill = $("statusPill");
  pill.className = `status-pill ${overview.status}`;
  pill.textContent = statusLabel(overview.status);
  $("updatedAt").textContent = `Обновление: ${formatTime(overview.updated_at)}`;

  $("kpiRate").textContent = fmtNumber(overview.events_per_second, 1);
  $("kpiRateNote").textContent = `${fmtInt(overview.processed_total)} событий обработано`;
  $("kpiDevices").textContent = `${overview.active_devices} / ${overview.total_devices}`;
  $("kpiDevicesNote").textContent = `${overview.total_lines} линии`;
  $("kpiAlerts").textContent = fmtInt(overview.active_alerts);
  $("kpiAlertsNote").textContent = `${fmtInt(overview.alerts_total)} срабатываний всего`;
  $("kpiLag").textContent = overview.consumer_lag === null ? "н/д" : fmtInt(overview.consumer_lag);
  $("kpiLagNote").textContent = "сообщений в telemetry.raw";

  $("processedTotal").textContent = fmtInt(overview.processed_total);
  $("duplicateTotal").textContent = fmtInt(overview.duplicate_total);
  $("lateTotal").textContent = fmtInt(overview.late_total);
  $("invalidTotal").textContent = fmtInt(overview.invalid_total);
  $("processingErrors").textContent = fmtInt(overview.processing_errors_total);
  $("windowsTotal").textContent = `${fmtInt(overview.metric_windows_total)} / ${fmtInt(overview.session_windows_total)}`;
  $("instancesCount").textContent = `${overview.instances} экземпляр(ов) обработчика`;
}

function renderDevices() {
  const body = $("devicesBody");
  const filtered = state.devices.filter(
    (device) => state.lineFilter === "all" || device.line_id === state.lineFilter,
  );
  if (!filtered.length) {
    body.innerHTML = '<tr><td colspan="6" class="empty-cell">Для выбранной линии нет устройств</td></tr>';
    return;
  }
  body.innerHTML = filtered
    .map((device) => {
      const selected = device.device_id === state.selectedDevice ? "selected" : "";
      return `
        <tr class="${selected}" data-device-id="${escapeHtml(device.device_id)}" tabindex="0">
          <td><span class="badge ${escapeHtml(device.status)}">${escapeHtml(deviceStatusLabel(device.status))}</span></td>
          <td>
            <div class="device-id">${escapeHtml(device.device_id)}</div>
            <div class="device-type">${escapeHtml(device.device_type)}</div>
          </td>
          <td>${escapeHtml(device.line_name)}</td>
          <td>
            <div class="metric-value">${fmtNumber(device.avg_temperature_c)}</div>
            <div class="metric-muted">макс. ${fmtNumber(device.max_temperature_c)}</div>
          </td>
          <td>
            <div class="metric-value">${fmtNumber(device.avg_vibration_mm_s)}</div>
            <div class="metric-muted">макс. ${fmtNumber(device.max_vibration_mm_s)}</div>
          </td>
          <td class="metric-muted">${formatTime(device.last_seen)}</td>
        </tr>`;
    })
    .join("");

  body.querySelectorAll("tr[data-device-id]").forEach((row) => {
    const choose = () => setSelectedDevice(row.dataset.deviceId);
    row.addEventListener("click", choose);
    row.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        choose();
      }
    });
  });
}

function renderAlerts() {
  const list = $("alertsList");
  $("alertsCount").textContent = `${state.alerts.length} последних`;
  if (!state.alerts.length) {
    list.innerHTML = '<p class="empty-cell">Оповещений нет</p>';
    return;
  }
  list.innerHTML = state.alerts
    .map((item) => {
      const resolved = item.status === "resolved";
      const timestamp = resolved ? item.resolved_at : item.created_at;
      return `
        <article class="alert-item ${escapeHtml(item.status)} ${escapeHtml(item.severity || "")}">
          <span class="alert-dot" aria-hidden="true"></span>
          <div>
            <div class="alert-title">${escapeHtml(item.device_id)} · ${escapeHtml(alertTypeLabel(item.alert_type))}</div>
            <div class="alert-detail">${escapeHtml(item.message || "—")} · ${fmtNumber(item.value)} / порог ${fmtNumber(item.threshold)}</div>
            <span class="alert-status">${resolved ? "завершено" : "активно"} · ${escapeHtml(alertSeverityLabel(item.severity))}</span>
          </div>
          <div class="alert-time">${formatDateTime(timestamp)}</div>
        </article>`;
    })
    .join("");
}

function renderPipeline() {
  const pipeline = state.pipeline;
  if (!pipeline) return;
  const dlq = $("dlqList");
  if (!pipeline.dead_letters?.length) {
    dlq.innerHTML = '<p class="empty-cell">Нет сообщений</p>';
    return;
  }
  dlq.innerHTML = pipeline.dead_letters
    .map(
      (item) => `
        <div class="dlq-item">
          <span><strong>${escapeHtml(item.message_key || "без ключа")}</strong> · ${escapeHtml(item.error || "ошибка")}</span>
          <span>${formatDateTime(item.failed_at)}</span>
        </div>`,
    )
    .join("");
}

function renderDetail() {
  const device = state.devices.find((item) => item.device_id === state.selectedDevice);
  if (!device) {
    $("detailTitle").textContent = "Выбранное устройство";
    $("detailMeta").textContent = "Выберите устройство";
    $("detailStats").innerHTML = "";
    drawChart($("tempChart"), [], "avg_temperature_c", "max_temperature_c", null, "°C");
    drawChart($("vibChart"), [], "avg_vibration_mm_s", "max_vibration_mm_s", null, "мм/с");
    return;
  }
  $("detailTitle").textContent = device.device_id;
  $("detailMeta").textContent = `${device.line_name} · ${device.device_type}`;
  const last = state.series?.series?.[state.series.series.length - 1];
  $("detailStats").innerHTML = `
    <div><span>Температура</span><strong>${fmtNumber(last?.avg_temperature_c)} °C</strong></div>
    <div><span>Вибрация</span><strong>${fmtNumber(last?.avg_vibration_mm_s)} мм/с</strong></div>
    <div><span>Событий в окне</span><strong>${fmtInt(last?.event_count)}</strong></div>
    <div><span>Последнее окно</span><strong>${formatTime(last?.window_end)}</strong></div>`;
  const thresholds = state.series?.thresholds;
  drawChart(
    $("tempChart"),
    state.series?.series || [],
    "avg_temperature_c",
    "max_temperature_c",
    thresholds ? [thresholds.temperature_warn_c, thresholds.temperature_crit_c] : null,
    "°C",
  );
  drawChart(
    $("vibChart"),
    state.series?.series || [],
    "avg_vibration_mm_s",
    "max_vibration_mm_s",
    thresholds ? [thresholds.vibration_warn_mm_s, thresholds.vibration_crit_mm_s] : null,
    "мм/с",
  );
}

function drawChart(canvas, rows, avgKey, maxKey, thresholds, unit) {
  const ctx = canvas.getContext("2d");
  const width = canvas.clientWidth || 600;
  const height = canvas.clientHeight || 220;
  const dpr = window.devicePixelRatio || 1;
  canvas.width = Math.floor(width * dpr);
  canvas.height = Math.floor(height * dpr);
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, width, height);
  ctx.font = "10px system-ui, sans-serif";
  if (!rows?.length) {
    ctx.fillStyle = "#8295a6";
    ctx.textAlign = "center";
    ctx.fillText("Нет данных для выбранного устройства", width / 2, height / 2);
    return;
  }
  const left = 36;
  const right = 10;
  const top = 12;
  const bottom = 24;
  const plotWidth = Math.max(width - left - right, 1);
  const plotHeight = Math.max(height - top - bottom, 1);
  const values = [];
  for (const row of rows) {
    if (row[avgKey] !== null && row[avgKey] !== undefined) values.push(Number(row[avgKey]));
    if (row[maxKey] !== null && row[maxKey] !== undefined) values.push(Number(row[maxKey]));
  }
  for (const threshold of thresholds || []) {
    if (threshold !== null && threshold !== undefined) values.push(Number(threshold));
  }
  if (!values.length) return;
  let minValue = Math.min(...values);
  let maxValue = Math.max(...values);
  const pad = Math.max((maxValue - minValue) * 0.12, 1);
  minValue -= pad;
  maxValue += pad;
  const range = maxValue - minValue || 1;
  const xFor = (index) => left + (rows.length === 1 ? plotWidth / 2 : (index / (rows.length - 1)) * plotWidth);
  const yFor = (value) => top + (1 - (value - minValue) / range) * plotHeight;

  ctx.strokeStyle = "rgba(130, 149, 166, 0.14)";
  ctx.lineWidth = 1;
  for (let i = 0; i <= 3; i += 1) {
    const y = top + (plotHeight / 3) * i;
    ctx.beginPath();
    ctx.moveTo(left, y);
    ctx.lineTo(width - right, y);
    ctx.stroke();
    const value = maxValue - (range / 3) * i;
    ctx.fillStyle = "#6f8293";
    ctx.textAlign = "right";
    ctx.fillText(value.toFixed(1), left - 6, y + 3);
  }

  if (thresholds?.length) {
    thresholds.forEach((threshold, index) => {
      if (threshold === null || threshold === undefined) return;
      const y = yFor(Number(threshold));
      ctx.setLineDash([4, 4]);
      ctx.strokeStyle = index === 0 ? "rgba(244, 185, 95, 0.4)" : "rgba(255, 107, 107, 0.4)";
      ctx.beginPath();
      ctx.moveTo(left, y);
      ctx.lineTo(width - right, y);
      ctx.stroke();
      ctx.setLineDash([]);
    });
  }

  const drawLine = (key, color) => {
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.8;
    ctx.beginPath();
    let hasPoint = false;
    rows.forEach((row, index) => {
      const raw = row[key];
      if (raw === null || raw === undefined || Number.isNaN(Number(raw))) return;
      const x = xFor(index);
      const y = yFor(Number(raw));
      if (!hasPoint) {
        ctx.moveTo(x, y);
        hasPoint = true;
      } else {
        ctx.lineTo(x, y);
      }
    });
    ctx.stroke();
  };
  drawLine(avgKey, "#4bd5e8");
  drawLine(maxKey, "#f4b95f");

  ctx.fillStyle = "#6f8293";
  ctx.textAlign = "left";
  ctx.fillText(formatTime(rows[0].window_end), left, height - 7);
  ctx.textAlign = "right";
  ctx.fillText(formatTime(rows[rows.length - 1].window_end), width - right, height - 7);
  ctx.textAlign = "right";
  ctx.fillText(unit, width - right, top + 9);
}

async function refreshSeries() {
  if (!state.selectedDevice) return;
  try {
    state.series = await fetchJson(
      `/api/devices/${encodeURIComponent(state.selectedDevice)}/series?limit=90`,
    );
    renderDetail();
  } catch (error) {
    showError(`Не удалось загрузить ряд устройства: ${error.message}`);
  }
}

async function refreshData() {
  if (state.inFlight) return;
  state.inFlight = true;
  try {
    const [overview, devices, alerts, pipeline] = await Promise.all([
      fetchJson("/api/overview"),
      fetchJson("/api/devices"),
      fetchJson("/api/alerts?status=all&limit=30"),
      fetchJson("/api/pipeline"),
    ]);
    state.overview = overview;
    state.devices = devices.devices;
    state.alerts = alerts.alerts;
    state.pipeline = pipeline;
    if (!state.selectedDevice && state.devices.length) {
      state.selectedDevice = state.devices[0].device_id;
    }
    populateDeviceFilter();
    if (!state.selectedDevice && state.devices.length) {
      state.selectedDevice = state.devices[0].device_id;
    }
    renderOverview();
    renderDevices();
    renderAlerts();
    renderPipeline();
    await refreshSeries();
    showError("");
  } catch (error) {
    showError(`Нет связи с API: ${error.message}`);
  } finally {
    state.inFlight = false;
  }
}

async function bootstrap() {
  try {
    state.meta = await fetchJson("/api/meta");
    populateLineFilter();
    await refreshData();
  } catch (error) {
    showError(`Не удалось загрузить конфигурацию: ${error.message}`);
  }
}

$("lineFilter").addEventListener("change", (event) => {
  state.lineFilter = event.target.value;
  populateDeviceFilter();
  renderDevices();
  refreshSeries();
});
$("deviceFilter").addEventListener("change", (event) => {
  setSelectedDevice(event.target.value);
});
window.addEventListener("resize", () => {
  renderDetail();
});

bootstrap();
setInterval(refreshData, 2000);
