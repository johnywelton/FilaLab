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
const pageSize = 10;
const shareFormat = new Intl.NumberFormat("pt-BR", { style: "percent", maximumFractionDigits: 1 });
const rateFormat = new Intl.NumberFormat("pt-BR", { maximumFractionDigits: 2 });
let recentTickets = [];
let currentPage = 0;
let listSignature = null;
let selectedId = null;
let detailVersion = 0;
let detailSignature = null;
let retrying = false;
let draft = null;
let batch = null;
let labRead = null;
let activeIncident = null;
let incidentKnown = false;
let incidentChanging = false;
const incidentKinds = {
  worker_pausado: "Workers pausados",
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

function formatEta(seconds) {
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor(seconds / 60) % 60;
  const rest = seconds % 60;
  if (hours >= 24) return Math.floor(hours / 24) + " d" + (hours % 24 ? " " + hours % 24 + " h" : "");
  if (hours) return hours + " h" + (minutes ? " " + minutes + " min" : "");
  if (minutes) return minutes + " min" + (rest ? " " + rest + " s" : "");
  return rest + " s";
}

function renderProcessing(sample) {
  const workers = sample?.workers;
  const hasRate = Number.isFinite(sample?.per_second);
  $("workers-active").textContent = workers ? String(workers.active) : "—";
  $("workers-capacity").textContent = workers ? "/ " + workers.configured : "";
  $("workers-detail").textContent = workers
    ? workers.busy + (workers.busy === 1 ? " ocupado" : " ocupados") + " · " +
      workers.instances + (workers.instances === 1 ? " instância" : " instâncias")
    : "Sem amostra recente";
  $("processing-rate").textContent = hasRate ? rateFormat.format(sample.per_second) : "—";
  $("processing-detail").textContent = hasRate
    ? "Média dos últimos " + sample.window_seconds + " s" : "Sem amostra recente";

  let eta = "—";
  let detail = "Estimativa indisponível";
  if (sample?.eta_seconds === 0) {
    eta = "Fila vazia";
    detail = "Sem itens pendentes";
  } else if (sample?.paused) {
    eta = "Pausada";
    detail = "Aguardando retomada";
  } else if (workers?.active === 0) {
    detail = "Nenhum worker ativo";
  } else if (sample?.eta_seconds > 0) {
    eta = formatEta(sample.eta_seconds);
    detail = "Sem novas entradas";
  } else if (sample?.per_second === 0) {
    detail = "Sem finalizações recentes";
  }
  $("queue-eta").textContent = eta;
  $("queue-eta-detail").textContent = detail;
}

function renderSummary(summary) {
  renderProcessing(summary.processing);
  const { counts } = summary;
  const total = summary.total ?? Object.values(counts).reduce((sum, n) => sum + n, 0);
  $("n-total").textContent = total.toLocaleString("pt-BR");
  $("show-all").dataset.long = String(total >= 10000);
  for (const key of Object.keys(statuses)) {
    const value = counts[key] ?? 0;
    const share = total ? value / total : 0;
    const count = $("n-" + key);
    count.textContent = value.toLocaleString("pt-BR");
    count.dataset.long = String(value >= 1000);
    $("share-" + key).textContent = total ? shareFormat.format(share) : "";
    $("bar-" + key).style.width = (share * 100) + "%";
  }
}

function ticketRow(ticket) {
  const row = element("tr");
  row.dataset.ticket = ticket.id;
  const button = element("button", protocol(ticket.id), "ticket-link");
  button.type = "button";
  button.dataset.ticket = ticket.id;
  button.setAttribute("aria-label", "Ver histórico do protocolo " + protocol(ticket.id));
  const linkCell = element("td");
  linkCell.append(button);

  const category = element("span", undefined, "category-name");
  if (Object.hasOwn(categories, ticket.category)) {
    category.append($("icon-" + ticket.category).content.cloneNode(true));
  }
  category.append(categories[ticket.category] || ticket.category);
  const categoryCell = element("td");
  categoryCell.append(category);
  const stateCell = element("td");
  stateCell.append(badge(ticket.status));
  const timeCell = element("td");
  timeCell.append(timestamp(ticket.created_at));
  const arrowCell = element("td");
  arrowCell.append($("icon-detail").content.cloneNode(true));
  row.append(linkCell, categoryCell, element("td", scenarios[ticket.scenario] || "—"),
    stateCell, element("td", String(ticket.attempt ?? "—")), timeCell, arrowCell);
  return { row, button };
}

function renderList() {
  const query = $("ticket-search").value.trim().replace(/^#/, "").toLowerCase();
  const items = query ? recentTickets.filter(({ id }) => {
    const searchId = query.length <= 8 ? id.slice(-8) : id;
    return searchId.toLowerCase().includes(query);
  }) : recentTickets;
  const pageCount = Math.ceil(items.length / pageSize);
  currentPage = Math.max(0, Math.min(currentPage, pageCount - 1));
  const start = currentPage * pageSize;
  const page = items.slice(start, start + pageSize);
  const focusedTicket = document.activeElement?.dataset.ticket;
  const body = document.createDocumentFragment();
  let nextFocus;
  for (const ticket of page) {
    const { row, button } = ticketRow(ticket);
    body.append(row);
    if (ticket.id === focusedTicket) nextFocus = button;
  }
  $("tickets").replaceChildren(body);
  nextFocus?.focus({ preventScroll: true });
  $("empty-queue").hidden = items.length > 0;
  const filtered = Boolean($("status-filter").value);
  $("clear-filters").hidden = !query && !filtered;
  $("empty-lab").hidden = Boolean(query || filtered);
  if (query) {
    $("empty-title").textContent = "Protocolo não encontrado";
    $("empty-description").textContent = "A busca considera os 50 protocolos mais recentes da lista selecionada.";
  } else if (filtered) {
    $("empty-title").textContent = "Nenhuma solicitação nesta situação";
    $("empty-description").textContent = "Escolha outra situação para ver mais protocolos.";
  } else {
    $("empty-title").textContent = "A fila está vazia";
    $("empty-description").textContent = "Crie uma solicitação para acompanhar o processamento.";
  }

  const size = recentTickets.length;
  const scope = size === 50 ? "Últimas 50 solicitações" : size + (size === 1 ? " registro" : " registros");
  $("total-count").textContent = query ? items.length + " de " + size + " na busca" : scope;
  $("pagination").hidden = pageCount <= 1;
  $("page-range").textContent = items.length ? (start + 1) + "–" + (start + page.length) + " de " + items.length : "";
  $("previous-page").disabled = currentPage === 0;
  $("next-page").disabled = currentPage + 1 >= pageCount;
}

function updateList(items) {
  const signature = JSON.stringify(items.map((item) => [item.id, item.status, item.updated_at]));
  if (listSignature === signature) return;
  listSignature = signature;
  recentTickets = items;
  renderList();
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
  if (force) $("refresh").setAttribute("aria-busy", "true");
  const options = { signal: controller.signal };
  const status = $("status-filter").value;
  const query = status ? "?status=" + encodeURIComponent(status) : "";
  try {
    const [summary, page] = await Promise.all([
      api("/api/resumo", options),
      inLab() ? null : api("/api/solicitacoes" + query, options)
    ]);
    if (pendingRead !== controller) return;
    renderSummary(summary);
    if (page) updateList(page.items);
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
    renderProcessing(null);
    showSync("offline");
    if (listSignature === null) {
      $("empty-title").textContent = "Aguardando dados da fila";
      $("total-count").textContent = "Consulta indisponível";
    }
    const reason = error.transient ? "Use Atualizar para tentar novamente ou deixe a atualização ao vivo ativa." : error.message;
    message("load-error", "Os dados da fila não foram atualizados. " + reason, true);
  } finally {
    if (pendingRead === controller) {
      pendingRead = null;
      $("refresh").removeAttribute("aria-busy");
    }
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

function selectView() {
  const lab = inLab();
  $("queue-view").hidden = lab;
  $("lab-view").hidden = !lab;
  $("open-create").hidden = lab;
  const current = lab ? "nav-lab" : "nav-queue";
  ["nav-queue", "nav-lab"].forEach((id) => {
    if (id === current) $(id).setAttribute("aria-current", "page");
    else $(id).removeAttribute("aria-current");
  });
  $("page-title").textContent = lab ? "Laboratório de tráfego" : "Central de solicitações";
  document.title = $("page-title").textContent + " · FilaLab";
  updateMetricSelection();
  refresh(true);
  if (lab) refreshLab(true);
  else labRead?.abort();
}

function updateMetricSelection() {
  for (const button of $("metrics").children) {
    const active = !inLab() && button.dataset.status === $("status-filter").value;
    button.setAttribute("aria-pressed", String(active));
  }
}

function filterQueue(status) {
  $("status-filter").value = status;
  if (inLab()) $("ticket-search").value = "";
  recentTickets = [];
  currentPage = 0;
  listSignature = null;
  $("tickets").replaceChildren();
  $("total-count").textContent = "Carregando solicitações…";
  $("empty-title").textContent = "Consultando a fila…";
  $("empty-description").textContent = "";
  $("empty-queue").hidden = false;
  $("clear-filters").hidden = true;
  $("empty-lab").hidden = true;
  $("pagination").hidden = true;
  updateMetricSelection();
  if (inLab()) location.hash = "#fila";
  else refresh(true);
}

$("metrics").addEventListener("click", (event) => {
  const button = event.target.closest("[data-status]");
  if (!button) return;
  const status = button.dataset.status;
  filterQueue(!inLab() && status === $("status-filter").value ? "" : status);
});
$("show-all").addEventListener("click", () => {
  $("ticket-search").value = "";
  filterQueue("");
  if (!inLab()) $("feed-title").focus();
});
$("clear-filters").addEventListener("click", () => {
  $("ticket-search").value = "";
  filterQueue("");
  $("ticket-search").focus();
});
$("status-filter").addEventListener("change", () => filterQueue($("status-filter").value));
$("ticket-search").addEventListener("input", () => {
  currentPage = 0;
  if (listSignature !== null) renderList();
});

function turnPage(offset) {
  currentPage += offset;
  renderList();
  $("feed-title").focus();
}

$("previous-page").addEventListener("click", () => turnPage(-1));
$("next-page").addEventListener("click", () => turnPage(1));
$("refresh").addEventListener("click", () => {
  refresh(true);
  if (inLab()) refreshLab(true);
});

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

let confirmationTimer;
function hideConfirmation() {
  clearTimeout(confirmationTimer);
  $("created").hidden = true;
}

function showConfirmation(text, failed = false) {
  clearTimeout(confirmationTimer);
  $("created").dataset.result = failed ? "error" : "success";
  $("created-text").textContent = text;
  $("created").hidden = false;
  if (!failed) confirmationTimer = setTimeout(hideConfirmation, 5500);
}

$("dismiss-created").addEventListener("click", hideConfirmation);
$("open-create").addEventListener("click", () => {
  hideConfirmation();
  $("create-dialog").showModal();
});
$("close-create").addEventListener("click", () => $("create-dialog").close());
$("cancel-create").addEventListener("click", () => $("create-dialog").close());

$("scenario").addEventListener("change", () => {
  $("scenario-hint").textContent = scenarioHints[$("scenario").value];
});
$("create-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  if ($("create-submit").disabled) return;
  const category = $("create-form").elements.category.value;
  const scenario = $("scenario").value;
  if (!draft || draft.category !== category || draft.scenario !== scenario) {
    draft = { category, scenario, key: uuid() };
  }
  draft.waiting = false;
  $("create-submit").disabled = true;
  $("cancel-create").textContent = "Fechar";
  message("create-message", "Enviando solicitação…");
  try {
    const ticket = await createTicket(category, scenario, draft.key);
    draft = null;
    message("create-message", "");
    $("create-dialog").close();
    showConfirmation("Solicitação " + protocol(ticket.id) + " registrada.");
    refresh(true);
  } catch (error) {
    draft.waiting = error.transient;
    message("create-message", error.message, true);
    if (!$("create-dialog").open) {
      showConfirmation("Envio sem confirmação. Abra Nova solicitação para revisar.", true);
    }
  } finally {
    $("cancel-create").textContent = "Cancelar";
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

const batchFields = ["lab-size", "lab-concurrency", "lab-custom-size", "lab-profile"];
const batchNumbers = new Intl.NumberFormat("pt-BR", { maximumFractionDigits: 1 });

function batchSettings() {
  const preset = $("lab-size").value;
  const size = Number(preset === "custom" ? $("lab-custom-size").value : preset);
  const profile = $("lab-profile").value;
  const intensity = $("lab-concurrency").value;
  if (!Number.isInteger(size) || size < 1 || size > 10000) return null;
  if (profile !== "misto" && !Object.hasOwn(scenarios, profile)) return null;
  if (!["auto", "1", "5", "10", "20", "50"].includes(intensity)) return null;

  const automatic = size <= 12 ? 1 : size <= 100 ? 5 : size <= 500 ? 10 : 20;
  const concurrency = Math.min(size, intensity === "auto" ? automatic : Number(intensity));
  return { size, profile, concurrency, paced: intensity === "auto" && size <= 12 };
}

function batchControls() {
  const custom = $("lab-size").value === "custom";
  $("custom-size-field").hidden = !custom;
  for (const id of batchFields) {
    $(id).disabled = Boolean(batch) || (id === "lab-custom-size" && !custom);
  }
  $("run-batch").disabled = Boolean(batch?.running);
  $("run-batch").firstChild.textContent = batch && !batch.running ? "Retomar lote " : "Iniciar lote ";
  $("stop-batch").hidden = !batch;
  $("stop-batch").disabled = Boolean(batch?.stopped);
}

function previewBatch() {
  if (batch) return;
  batchControls();
  $("progress-block").hidden = true;
  message("batch-message", "");
  const profile = $("lab-profile").value;
  $("lab-preview").textContent = profile === "misto"
    ? "O perfil misto alterna solicitações normais, lentas e com falha."
    : scenarioHints[profile];
  const settings = batchSettings();
  $("load-warning").hidden = !settings || (settings.size < 1000 && settings.concurrency < 20);
  if (!settings) {
    $("load-preview").textContent = "Escolha uma quantidade inteira entre 1 e 10.000.";
    return;
  }
  const { size, concurrency, paced } = settings;
  const volume = size === 1 ? "1 solicitação" : batchNumbers.format(size) + " solicitações";
  const mode = concurrency === 1 ? "1 por vez" : "até " + concurrency + " simultâneas";
  $("load-preview").textContent = volume + " · " + mode +
    (paced && size > 1 ? " · intervalo de 350 ms" : "");
}
for (const id of batchFields) {
  $(id).addEventListener(id === "lab-custom-size" ? "input" : "change", previewBatch);
}
previewBatch();

function showBatchProgress(run, elapsed) {
  $("batch-progress").value = run.sent;
  $("batch-count").textContent = batchNumbers.format(run.sent) + " / " + batchNumbers.format(run.size);
  $("batch-rate").textContent = elapsed > 0
    ? "Média de " + batchNumbers.format(run.sent * 1000 / elapsed) + " por segundo" : "";
}

function finishBatch(run) {
  batch = null;
  batchControls();
  message("batch-message", run.sent === run.size
    ? "Lote enviado. Acompanhe o processamento na fila."
    : "Lote interrompido. Os protocolos já criados foram mantidos.");
}

$("stop-batch").addEventListener("click", () => {
  if (!batch) return;
  if (!batch.running) {
    finishBatch(batch);
    return;
  }
  batch.stopped = true;
  $("stop-batch").disabled = true;
  message("batch-message", "Interrompendo o lote. Aguardando os envios em andamento…");
});

$("lab-form").addEventListener("submit", (event) => {
  event.preventDefault();
  if (!batch) {
    const settings = batchSettings();
    if (!settings) {
      message("batch-message", "Revise o tamanho do lote, os envios simultâneos e o perfil.", true);
      return;
    }
    batch = { ...settings, sent: 0, next: 0, retries: [], elapsed: 0 };
  }
  return sendBatch();
});

async function sendBatch() {
  if (!batch || batch.running) return;
  const run = batch;
  run.waiting = false;
  run.running = true;
  batchControls();
  message("batch-message", "");
  $("progress-block").hidden = false;
  $("batch-progress").max = run.size;
  showBatchProgress(run, run.elapsed);

  const categoryOrder = Object.keys(categories);
  const started = performance.now();
  let lastRender = started;
  let failure = null;

  // Cada envio reserva um índice antes de aguardar a rede. Só as falhas precisam
  // manter a chave para uma retomada, mesmo com respostas fora de ordem.
  async function sendNext() {
    while (!run.stopped && !failure && (run.retries.length || run.next < run.size)) {
      const item = run.retries.shift() ?? { index: run.next++, key: uuid() };
      const category = categoryOrder[item.index % categoryOrder.length];
      const scenario = run.profile === "misto" ? mixedScenarios[item.index % mixedScenarios.length] : run.profile;
      try {
        await createTicket(category, scenario, item.key);
      } catch (error) {
        run.retries.push(item);
        if (!failure || failure.transient) failure = error;
        return;
      }
      run.sent++;
      const now = performance.now();
      if (now - lastRender >= 150) {
        showBatchProgress(run, run.elapsed + now - started);
        lastRender = now;
      }
      if (run.paced && run.sent < run.size && !run.stopped) {
        await new Promise((resolve) => setTimeout(resolve, 350));
      }
    }
  }

  await Promise.all(Array.from({ length: run.concurrency }, sendNext));
  run.elapsed += performance.now() - started;
  run.running = false;
  showBatchProgress(run, run.elapsed);
  if (failure && !run.stopped) {
    run.waiting = Boolean(failure.transient);
    const reason = run.waiting ? "Com a atualização ao vivo ativa, o envio continua quando a conexão voltar." : failure.message;
    message("batch-message", "Lote pausado. " + reason, true);
    batchControls();
  } else {
    finishBatch(run);
  }
  if (!run.waiting) await refresh(true);
}

function setTheme(theme) {
  document.documentElement.dataset.theme = theme;
  const dark = theme === "dark";
  $("theme-toggle").setAttribute("aria-pressed", String(dark));
  $("theme-toggle").title = dark ? "Ativar tema claro" : "Ativar tema escuro";
}

try {
  if (window.localStorage?.getItem("filalab-theme") === "dark") setTheme("dark");
} catch {
  // A navegação privada pode bloquear o armazenamento de preferências.
}
$("theme-toggle").addEventListener("click", () => {
  const theme = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
  setTheme(theme);
  try {
    window.localStorage.setItem("filalab-theme", theme);
  } catch {
    // Com armazenamento bloqueado, a escolha vale para a página aberta.
  }
});

showSync("connecting");
selectView();
