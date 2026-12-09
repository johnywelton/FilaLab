"use strict";

const $ = (id) => document.getElementById(id);
const statuses = {
  na_fila: ["Na fila", "queued"],
  em_processamento: ["Em processamento", "processing"],
  concluida: ["Concluída", "done"],
  falhou: ["Com falha", "failed"],
  dlq: ["Na DLQ", "dead-letter"]
};
const categories = { acesso: "Acesso", cadastro: "Cadastro", faturamento: "Faturamento" };
const scenarios = {
  normal: "Normal", lento: "Lento", falha: "Falha controlada",
  transitoria: "Falha transitória", permanente: "Falha permanente"
};
const scenarioHints = {
  normal: "O worker processa a solicitação no tempo habitual.",
  lento: "O worker demora mais para concluir esta solicitação.",
  falha: "O worker registra uma falha na primeira tentativa. Você pode reprocessá-la pelo histórico.",
  transitoria: "A solicitação falha duas vezes e conclui na terceira tentativa. Os intervalos são de 2 e 4 segundos.",
  permanente: "Após três tentativas com falha, a solicitação vai para a fila de falhas definitivas (DLQ)."
};
const mixedScenarios = ["normal", "lento", "falha"];
const timeFormat = new Intl.DateTimeFormat("pt-BR", { timeStyle: "medium" });
const dateFormat = new Intl.DateTimeFormat("pt-BR", { dateStyle: "short", timeStyle: "medium" });
let live = true;
let syncState = "connecting";
let lastSyncTime = null;
let pendingRead = null;
let listSignature = null;
let selectedId = null;
let detailVersion = 0;
let detailSignature = null;
let retrying = false;
let draft = null;
let batch = null;
let batchRunning = false;
let stopRequested = false;
let labRead = null;
let activeIncident = null;
let incidentKnown = false;
let incidentChanging = false;
const incidentKinds = {
  worker_pausado: "Worker pausado",
  mongo_lento: "Latência no MongoDB"
};
const percent = new Intl.NumberFormat("pt-BR", { style: "percent", maximumFractionDigits: 2 });

function element(tag, content, className) {
  const node = document.createElement(tag);
  if (content !== undefined) node.textContent = content;
  if (className) node.className = className;
  return node;
}

function message(id, text, isError = false) {
  const node = $(id);
  if (node.textContent !== text) node.textContent = text;
  node.classList.toggle("danger", isError);
  node.hidden = !text;
}

function protocol(id) {
  return "#" + String(id).slice(-8).toUpperCase();
}

function uuid() {
  if (typeof crypto.randomUUID === "function") return crypto.randomUUID();
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6] & 15) | 64;
  bytes[8] = (bytes[8] & 63) | 128;
  const hex = Array.from(bytes, (item) => item.toString(16).padStart(2, "0")).join("");
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join("-");
}

async function api(path, options = {}) {
  const controller = new AbortController();
  const abort = () => controller.abort();
  if (options.signal?.aborted) abort();
  else options.signal?.addEventListener("abort", abort);
  const timer = setTimeout(abort, 12000);
  let response;
  let data;
  try {
    response = await fetch(path, { cache: "no-store", ...options, signal: controller.signal });
    data = await response.json();
  } catch (error) {
    if (options.signal?.aborted) throw error;
    if (!response || response.ok || controller.signal.aborted) {
      const reason = controller.signal.aborted ? "O serviço demorou a responder." : "Falha de conexão com o serviço.";
      throw Object.assign(new Error(reason), { transient: true });
    }
    data = {};
  } finally {
    clearTimeout(timer);
    options.signal?.removeEventListener("abort", abort);
  }
  if (!response.ok) {
    const reason = typeof data?.error === "string" ? data.error : "Falha ao consultar o serviço (HTTP " + response.status + ").";
    const error = new Error(reason + (data?.request_id ? " ID da requisição: " + data.request_id : ""));
    error.transient = [408, 502, 503, 504].includes(response.status);
    throw error;
  }
  return data;
}

function createTicket(category, scenario, key) {
  return api("/api/solicitacoes", {
    method: "POST", headers: { "Content-Type": "application/json", "Idempotency-Key": key },
    body: JSON.stringify({ category, scenario })
  });
}

function badge(status) {
  const [label, style] = statuses[status] || [status, ""];
  return element("span", label, "badge " + style);
}

function timestamp(value, full = false) {
  const date = new Date(value);
  if (!value || Number.isNaN(date.getTime())) return element("span", "—");
  const text = full || date.toDateString() !== new Date().toDateString()
    ? dateFormat.format(date) : timeFormat.format(date);
  const node = element("time", text);
  node.dateTime = date.toISOString();
  node.title = dateFormat.format(date);
  return node;
}

function renderList(items) {
  const signature = JSON.stringify([$("status-filter").value, items.map((item) => [item.id, item.status, item.updated_at])]);
  if (listSignature === signature) return;
  listSignature = signature;
  const focusedTicket = document.activeElement?.dataset.ticket;
  const body = document.createDocumentFragment();
  let nextFocus;
  items.forEach((ticket) => {
    const row = element("tr");
    const button = element("button", protocol(ticket.id), "ticket-link");
    button.type = "button";
    button.dataset.ticket = ticket.id;
    button.setAttribute("aria-label", "Ver histórico do protocolo " + protocol(ticket.id));
    const linkCell = element("td");
    linkCell.append(button);
    if (ticket.id === focusedTicket) nextFocus = button;
    const stateCell = element("td");
    stateCell.append(badge(ticket.status));
    const timeCell = element("td");
    timeCell.append(timestamp(ticket.created_at));
    row.append(linkCell, element("td", categories[ticket.category] || ticket.category), stateCell, timeCell);
    body.append(row);
  });
  $("tickets").replaceChildren(body);
  nextFocus?.focus({ preventScroll: true });
  $("empty-queue").hidden = items.length > 0;
  const filtered = Boolean($("status-filter").value);
  $("empty-title").textContent = filtered ? "Nenhuma solicitação nesta situação" : "A fila ainda está vazia";
  $("empty-description").textContent = filtered ? "Escolha outra situação para ver mais protocolos." : "Crie uma solicitação para acompanhar a primeira tentativa.";
}

function inLab() {
  return location.hash === "#laboratorio";
}

function showSync(state) {
  syncState = state;
  const button = $("sync-toggle");
  button.dataset.state = state;
  button.setAttribute("aria-pressed", String(live));
  button.title = live ? "Pausar atualização automática" : "Ativar atualização automática";
  const labels = { connecting: "Conectando", online: "Ao vivo", offline: "Reconectando" };
  button.lastElementChild.textContent = live ? labels[state] : "Pausado";
  $("last-sync").textContent = lastSyncTime ? "Última atualização às " + lastSyncTime : "Aguardando dados da fila";
}

async function refresh(force = false) {
  if (pendingRead && !force) return;
  pendingRead?.abort();
  const controller = new AbortController();
  pendingRead = controller;
  const options = { signal: controller.signal };
  const status = $("status-filter").value;
  const query = status ? "?status=" + encodeURIComponent(status) : "";
  try {
    const [summary, page] = await Promise.all([
      api("/api/resumo", options),
      inLab() ? null : api("/api/solicitacoes" + query, options)
    ]);
    if (pendingRead !== controller) return;
    Object.keys(statuses).forEach((key) => {
      $("n-" + key).textContent = (summary.counts[key] ?? 0).toLocaleString("pt-BR");
    });
    if (page) {
      renderList(page.items);
      $("total-count").textContent = page.items.length + " em exibição · " +
        summary.total.toLocaleString("pt-BR") + " no total";
    }
    lastSyncTime = timeFormat.format(new Date());
    showSync("online");
    message("load-error", "");
    if (draft?.waiting) {
      draft.waiting = false;
      message("create-message", "Conexão restabelecida. Envie a solicitação novamente para confirmar o protocolo.");
    }
    if (batch?.waiting && live && !document.hidden) sendBatch();
  } catch (error) {
    if (pendingRead !== controller || error.name === "AbortError") return;
    showSync("offline");
    if (listSignature === null) {
      $("empty-title").textContent = "Aguardando dados da fila";
      $("total-count").textContent = "Consulta indisponível";
    }
    const reason = error.transient ? "O painel tenta novamente enquanto a atualização ao vivo está ativa." : error.message;
    message("load-error", "Os dados da fila não foram atualizados. " + reason, true);
  } finally {
    if (pendingRead === controller) pendingRead = null;
  }
}

function renderIncident() {
  const active = Boolean(activeIncident);
  $("incident-kind").disabled = active || !incidentKnown || incidentChanging;
  $("incident-duration").disabled = active || !incidentKnown || incidentChanging;
  $("incident-start").hidden = active;
  $("incident-start").disabled = !incidentKnown || incidentChanging;
  $("incident-stop").hidden = !active;
  $("incident-stop").disabled = !incidentKnown || incidentChanging;
  if (!incidentKnown) {
    $("incident-state").textContent = "Estado do incidente indisponível.";
    return;
  }
  if (active) {
    const end = new Date(activeIncident.expires_at);
    $("incident-state").textContent = incidentKinds[activeIncident.kind] + " · encerramento automático às " +
      timeFormat.format(end) + ".";
  } else {
    $("incident-state").textContent = "Nenhum incidente ativo.";
  }
}

function renderSlo(slo) {
  const hasSample = slo.eligible > 0 && Number.isFinite(slo.ratio);
  const meets = hasSample && slo.ratio >= slo.target;
  $("slo-objective").textContent = "Meta de " + percent.format(slo.target) +
    " das solicitações normais concluídas em até " + slo.threshold_seconds + " segundos, incluindo a espera na fila.";
  $("slo-ratio").textContent = hasSample ? percent.format(slo.ratio) : "—";
  $("slo-status").textContent = hasSample ? (meets ? "Meta atingida" : "Abaixo da meta") : "Sem amostra";
  $("slo-status").dataset.state = hasSample ? (meets ? "met" : "missed") : "empty";
  $("slo-fill").style.width = (hasSample ? 100 * slo.ratio : 0) + "%";
  $("slo-fill").dataset.state = meets ? "met" : "missed";
  $("slo-target").style.left = (100 * slo.target) + "%";
  for (const key of ["good", "missed", "eligible"]) $("slo-" + key).textContent = slo[key].toLocaleString("pt-BR");
  $("slo-window").textContent = "Janela de " + (slo.window_seconds / 60).toLocaleString("pt-BR") +
    " minutos. Entram na conta os protocolos cujo prazo já terminou. Avaliado às " +
    timeFormat.format(new Date(slo.evaluated_at)) + ".";
}

async function refreshLab(force = false) {
  if (!inLab() || (labRead && !force)) return;
  labRead?.abort();
  const controller = new AbortController();
  labRead = controller;
  const options = { signal: controller.signal };
  const [incident, slo] = await Promise.allSettled([
    api("/api/laboratorio/incidente", options), api("/api/laboratorio/slo", options)
  ]);
  if (labRead !== controller) return;
  labRead = null;
  if (!inLab() || controller.signal.aborted) return;
  incidentKnown = incident.status === "fulfilled";
  if (incidentKnown) activeIncident = incident.value.incident;
  renderIncident();
  if (slo.status === "fulfilled") {
    renderSlo(slo.value);
    message("slo-error", "");
  } else {
    $("slo-status").textContent = "Consulta indisponível";
    $("slo-status").dataset.state = "empty";
    message("slo-error", "A avaliação do SLO não foi atualizada. " + slo.reason.message, true);
  }
}

async function changeIncident(stop) {
  if (!incidentKnown || incidentChanging || Boolean(activeIncident) !== stop) return;
  const path = "/api/laboratorio/incidente";
  incidentChanging = true;
  labRead?.abort();
  renderIncident();
  message("incident-message", "");
  try {
    const result = stop ? await api(path + "/" + encodeURIComponent(activeIncident.id), { method: "DELETE" })
      : await api(path, {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ kind: $("incident-kind").value, duration_seconds: Number($("incident-duration").value) })
      });
    activeIncident = result.incident;
    message("incident-message", stop ? "Incidente encerrado." : "Incidente iniciado.");
  } catch (error) {
    incidentKnown = false;
    message("incident-message", error.message, true);
  } finally {
    incidentChanging = false;
    renderIncident();
    await refreshLab(true);
  }
}

$("incident-kind").addEventListener("change", () => {
  $("incident-hint").textContent = $("incident-kind").value === "worker_pausado"
    ? "Novas solicitações continuam entrando. Trabalhos em andamento podem terminar."
    : "As consultas de resumo, lista e detalhe recebem 2 segundos de atraso simulado.";
});
$("incident-form").addEventListener("submit", (event) => {
  event.preventDefault();
  return changeIncident(false);
});
$("incident-stop").addEventListener("click", () => changeIncident(true));
$("lab-refresh").addEventListener("click", () => {
  refresh(true);
  return refreshLab(true);
});

function selectView() {
  const lab = inLab();
  $("queue-view").hidden = lab;
  $("lab-view").hidden = !lab;
  const current = lab ? "nav-lab" : "nav-queue";
  ["nav-queue", "nav-lab"].forEach((id) => {
    if (id === current) $(id).setAttribute("aria-current", "page");
    else $(id).removeAttribute("aria-current");
  });
  $("section-name").textContent = lab ? "Laboratório" : "Fila";
  $("page-title").textContent = lab ? "Laboratório de tráfego" : "Central de solicitações";
  $("page-intro").textContent = lab ? "Experimente perfis de carga e observe os sinais de cada execução." :
    "Acompanhe o caminho de cada solicitação, da entrada ao resultado.";
  document.title = $("page-title").textContent + " · FilaLab";
  refresh(true);
  if (lab) refreshLab(true);
  else labRead?.abort();
}

$("open-dlq").addEventListener("click", () => {
  $("status-filter").value = "dlq";
  clearFilteredList();
  if (inLab()) location.hash = "#fila";
  else {
    refresh(true);
    $("status-filter").focus();
  }
});

function clearFilteredList() {
  $("tickets").replaceChildren();
  listSignature = null;
  $("empty-title").textContent = "Consultando a situação selecionada…";
  $("empty-description").textContent = "";
  $("empty-queue").hidden = false;
}
$("status-filter").addEventListener("change", () => {
  clearFilteredList();
  refresh(true);
});
$("refresh").addEventListener("click", () => refresh(true));
$("sync-toggle").addEventListener("click", () => {
  live = !live;
  showSync(syncState);
  if (live) updateVisible();
});
function updateVisible() {
  if (document.hidden || !live) return;
  refresh();
  if (inLab()) refreshLab();
  if (selectedId && !retrying) readDetail(selectedId);
}
window.addEventListener("hashchange", selectView);
window.addEventListener("online", updateVisible);
document.addEventListener("visibilitychange", updateVisible);
window.setInterval(updateVisible, 5000);

$("scenario").addEventListener("change", () => {
  $("scenario-hint").textContent = scenarioHints[$("scenario").value];
});
$("create-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  if ($("create-submit").disabled) return;
  const category = $("category").value;
  const scenario = $("scenario").value;
  if (!draft || draft.category !== category || draft.scenario !== scenario) {
    draft = { category, scenario, key: uuid() };
  }
  draft.waiting = false;
  $("create-submit").disabled = true;
  message("create-message", "Enviando solicitação…");
  try {
    const ticket = await createTicket(category, scenario, draft.key);
    draft = null;
    message("create-message", "Solicitação " + protocol(ticket.id) + " registrada.");
    await refresh(true);
  } catch (error) {
    draft.waiting = error.transient;
    message("create-message", error.message, true);
  } finally {
    $("create-submit").disabled = false;
  }
});

function detailField(dl, label, value, wide = false) {
  const group = element("div", undefined, wide ? "wide" : "");
  const dd = element("dd");
  dd.append(value);
  group.append(element("dt", label), dd);
  dl.append(group);
}

const reasonLabels = {
  falha_simulada: "Falha controlada do cenário.",
  falha_transitoria: "Ocorreu a falha transitória prevista no cenário.",
  falha_persistente: "A falha persistiu nesta tentativa.",
  retry_agendado: "Retentativa automática agendada.",
  limite_tentativas: "O limite de tentativas do ciclo foi atingido."
};

function tracePanel(ticket) {
  const section = element("section", undefined, "trace-panel");
  section.append(element("h3", "Rastreamento"));
  let waiting = 0;
  let working = 0;
  const history = ticket.history || [];
  for (let i = 1; i < history.length; i++) {
    const previous = history[i - 1];
    const duration = Date.parse(history[i].at) - Date.parse(previous.at);
    if (!(duration >= 0)) continue;
    if (previous.status === "na_fila") waiting += duration;
    if (previous.status === "em_processamento") working += duration;
  }
  const seconds = (ms) => (ms / 1000).toLocaleString("pt-BR", { maximumFractionDigits: 3 }) + " s";
  const times = element("dl", undefined, "trace-times");
  detailField(times, "Espera na fila", seconds(waiting));
  detailField(times, "Processamento", seconds(working));
  section.append(times, element("p", "Soma dos intervalos encerrados no histórico deste protocolo.", "hint"));
  if (!ticket.trace_id) {
    section.append(element("p", "Trace ID indisponível para este protocolo.", "muted"));
    return section;
  }
  const id = element("code", ticket.trace_id, "code");
  const controls = element("div", undefined, "trace-controls");
  controls.append(id);
  if (navigator.clipboard?.writeText) {
    const copy = element("button", "Copiar ID", "ghost");
    copy.type = "button";
    copy.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(ticket.trace_id);
        message("detail-message", "Trace ID copiado.");
      } catch {
        message("detail-message", "Selecione o Trace ID e copie pelo teclado.");
      }
    });
    controls.append(copy);
  }
  if (ticket.trace_url && /^https?:\/\//i.test(ticket.trace_url)) {
    const link = element("a", "Abrir no Jaeger ↗", "trace-link");
    link.href = ticket.trace_url;
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    controls.append(link);
  }
  section.append(element("p", "Trace ID", "muted"), controls);
  return section;
}

function renderDetail(ticket) {
  const signature = JSON.stringify(ticket);
  if (signature === detailSignature) return;
  const dl = element("dl", undefined, "details-grid");
  detailField(dl, "Situação atual", badge(ticket.status));
  detailField(dl, "Tentativa", ticket.cycle_attempt && ["transitoria", "permanente"].includes(ticket.scenario)
    ? ticket.attempt + " · " + ticket.cycle_attempt + " de 3 no ciclo" : String(ticket.attempt));
  if (ticket.next_attempt_at) detailField(dl, "Próxima tentativa", timestamp(ticket.next_attempt_at, true));
  detailField(dl, "Categoria", categories[ticket.category] || ticket.category);
  detailField(dl, "Cenário inicial", scenarios[ticket.scenario] || ticket.scenario);
  detailField(dl, "Identificador completo", element("span", ticket.id, "code"), true);
  detailField(dl, "ID da requisição", element("span", ticket.request_id, "code"), true);
  const events = element("ol", undefined, "timeline");
  let attempt = 0;
  for (const record of ticket.history || []) {
    const li = element("li");
    if (record.status === "na_fila") attempt++;
    li.append(badge(record.status));
    if (record.attempt || record.status === "na_fila") li.append(element("small", " · Tentativa " + (record.attempt || attempt)));
    li.append(timestamp(record.at, true));
    if (record.reason) li.append(element("div", reasonLabels[record.reason] || record.reason, "hint"));
    if (record.next_attempt_at) {
      const next = element("div", "Agendada para ", "hint");
      next.append(timestamp(record.next_attempt_at, true));
      const delay = (Date.parse(record.next_attempt_at) - Date.parse(record.at)) / 1000;
      if (delay >= 0) next.append(" · intervalo de " + delay.toLocaleString("pt-BR") + " s");
      li.append(next);
    }
    if (record.request_id) li.append(element("span", "Requisição " + record.request_id, "code"));
    events.append(li);
  }
  $("detail-body").replaceChildren(dl, tracePanel(ticket), element("h3", "Linha do tempo"), events);
  $("retry").hidden = !["falhou", "dlq"].includes(ticket.status);
  $("retry").firstChild.textContent = ticket.status === "dlq" ? "Reenviar da DLQ " : "Reprocessar solicitação ";
  detailSignature = signature;
}

async function readDetail(id) {
  const version = ++detailVersion;
  try {
    const ticket = await api("/api/solicitacoes/" + encodeURIComponent(id));
    if (version !== detailVersion || selectedId !== id) return;
    renderDetail(ticket);
    if ($("detail-message").dataset.readError === "yes") {
      message("detail-message", "");
      delete $("detail-message").dataset.readError;
    }
  } catch (error) {
    if (version === detailVersion && selectedId === id) {
      message("detail-message", error.message, true);
      $("detail-message").dataset.readError = "yes";
    }
  } finally {
    if (version === detailVersion && selectedId === id) $("detail-body").setAttribute("aria-busy", "false");
  }
}

$("tickets").addEventListener("click", (event) => {
  const button = event.target.closest("[data-ticket]");
  if (!button) return;
  selectedId = button.dataset.ticket;
  detailSignature = null;
  $("detail-title").textContent = "Protocolo " + protocol(selectedId);
  $("detail-body").replaceChildren(element("p", "Consultando histórico…", "muted"));
  $("detail-body").setAttribute("aria-busy", "true");
  message("detail-message", "");
  delete $("detail-message").dataset.readError;
  $("retry").hidden = true;
  $("detail").showModal();
  readDetail(selectedId);
});
$("close-detail").addEventListener("click", () => $("detail").close());
$("detail").addEventListener("close", () => {
  detailVersion++;
  selectedId = null;
});
$("retry").addEventListener("click", async () => {
  const id = selectedId;
  if (!id || retrying) return;
  detailVersion++;
  retrying = true;
  $("retry").disabled = true;
  delete $("detail-message").dataset.readError;
  try {
    const ticket = await api("/api/solicitacoes/" + encodeURIComponent(id) + "/reprocessar", { method: "POST" });
    if (selectedId === id) {
      renderDetail(ticket);
      message("detail-message", "Solicitação devolvida à fila.");
    }
    await refresh(true);
  } catch (error) {
    if (selectedId === id) message("detail-message", error.message, true);
  } finally {
    retrying = false;
    $("retry").disabled = false;
  }
});

function resetBatch() {
  batch = null;
  $("run-batch").firstChild.textContent = "Iniciar lote ";
  $("progress-block").hidden = true;
  message("batch-message", "");
  const profile = $("lab-profile").value;
  $("lab-preview").textContent = profile === "misto"
    ? "O perfil misto alterna solicitações normais, lentas e com falha."
    : scenarioHints[profile];
}
$("lab-size").addEventListener("change", resetBatch);
$("lab-profile").addEventListener("change", resetBatch);
$("stop-batch").addEventListener("click", () => {
  stopRequested = true;
  if (!batchRunning && batch) {
    const result = batch.sent + " de " + batch.keys.length + " solicitações confirmadas.";
    resetBatch();
    $("stop-batch").hidden = true;
    ["lab-size", "lab-profile"].forEach((id) => { $(id).disabled = false; });
    message("batch-message", "Lote interrompido. " + result);
    return;
  }
  $("stop-batch").disabled = true;
  message("batch-message", "Interrompendo após o envio em andamento…");
});
$("lab-form").addEventListener("submit", (event) => {
  event.preventDefault();
  if (batchRunning) return;
  const size = Number($("lab-size").value);
  const profile = $("lab-profile").value;
  if (![3, 6, 12].includes(size) || !(profile === "misto" || Object.hasOwn(scenarios, profile))) return;
  if (!batch) batch = { sent: 0, profile, keys: Array.from({ length: size }, uuid) };
  return sendBatch();
});

async function sendBatch() {
  if (!batch || batchRunning) return;
  const run = batch;
  const size = run.keys.length;
  run.waiting = false;
  const categoryOrder = Object.keys(categories);
  batchRunning = true;
  stopRequested = false;
  ["lab-size", "lab-profile", "run-batch"].forEach((id) => { $(id).disabled = true; });
  $("stop-batch").hidden = false;
  $("stop-batch").disabled = false;
  $("progress-block").hidden = false;
  $("batch-progress").max = size;
  $("batch-progress").value = run.sent;
  try {
    while (run.sent < size && !stopRequested) {
      const index = run.sent;
      const scenario = run.profile === "misto" ? mixedScenarios[index % mixedScenarios.length] : run.profile;
      await createTicket(categoryOrder[index % categoryOrder.length], scenario, run.keys[index]);
      run.sent++;
      $("batch-progress").value = run.sent;
      message("batch-message", run.sent + " de " + size + " solicitações confirmadas.");
      if (run.sent < size && !stopRequested) await new Promise((resolve) => setTimeout(resolve, 350));
    }
    batch = null;
    const result = run.sent === size ? "Lote enviado." : "Lote interrompido.";
    message("batch-message", result + " " + run.sent + " de " + size + " solicitações confirmadas.");
  } catch (error) {
    if (stopRequested) {
      batch = null;
      message("batch-message", "Lote interrompido. " + run.sent + " de " + size + " solicitações confirmadas.");
    } else {
      run.waiting = Boolean(error.transient);
      const reason = run.waiting ? "Com a atualização ao vivo ativa, o envio continua quando a conexão voltar." : error.message;
      message("batch-message", "Lote pausado após " + run.sent + " confirmações. " + reason, true);
    }
  } finally {
    batchRunning = false;
    ["lab-size", "lab-profile"].forEach((id) => { $(id).disabled = run.waiting; });
    $("run-batch").disabled = false;
    $("run-batch").firstChild.textContent = batch ? "Retomar lote " : "Iniciar lote ";
    $("stop-batch").hidden = !run.waiting;
    if (!run.waiting) await refresh(true);
  }
}
showSync("connecting");
selectView();
