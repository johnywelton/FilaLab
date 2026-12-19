/* Execute com node --test tests/test_painel.cjs (Node 22+). */
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const path = require("node:path");
const { test } = require("node:test");
const vm = require("node:vm");
const { webcrypto } = require("node:crypto");

const app = path.join(__dirname, "../filalab");
const script = readFileSync(path.join(app, "static/app.js"), "utf8");
const html = readFileSync(path.join(app, "templates/index.html"), "utf8");
const counts = { na_fila: 1, em_processamento: 0, concluida: 0, falhou: 0 };
const settle = () => new Promise((resolve) => setImmediate(resolve));
const response = (status, body) => ({ ok: status < 400, status, json: async () => body });

const slo = { target: .95, threshold_seconds: 10, window_seconds: 300, eligible: 0, good: 0,
  missed: 0, ratio: null, evaluated_at: "2026-12-09T12:00:00Z" };

function panel(fetch, labFetch = (url) => response(200, url.endsWith("/slo") ? slo : { incident: null }), hash = "#laboratorio") {
  const nodes = {};
  function makeNode() {
    const listeners = {};
    const attributes = new Map();
    return {
      value: "", textContent: "", dataset: {}, style: {}, classList: { toggle() {} }, lastElementChild: {}, firstChild: {},
      children: [], append(...items) { this.children.push(...items); }, focus() {},
      replaceChildren(...items) { this.children = items; },
      addEventListener(type, callback) { listeners[type] = callback; },
      send(type, event = { preventDefault() {} }) { return listeners[type](event); },
      setAttribute(name, value) { attributes.set(name, String(value)); },
      getAttribute(name) { return attributes.get(name) ?? null; },
      removeAttribute(name) { attributes.delete(name); },
      showModal() { this.open = true; },
      close() { this.open = false; listeners.close?.(); }
    };
  }
  for (const [, id] of html.matchAll(/\bid="([^"]+)"/g)) nodes[id] = makeNode();
  for (const [, id] of html.matchAll(/<template id="([^"]+)"/g)) nodes[id].content = { cloneNode: makeNode };
  const metricButtons = Array.from(html.matchAll(/<button\b([^>]*\bdata-status="([^"]+)"[^>]*)>/g), ([, attrs, status]) => {
    const id = attrs.match(/\bid="([^"]+)"/)?.[1];
    const node = nodes[id] ?? makeNode();
    node.dataset.status = status;
    node.setAttribute("aria-pressed", "false");
    return node;
  });
  nodes.metrics.append(...metricButtons);
  nodes["incident-kind"].value = "worker_pausado";
  nodes["incident-duration"].value = "30";
  nodes["lab-size"].value = "3";
  nodes["lab-custom-size"].value = "1000";
  nodes["lab-custom-size"].disabled = true;
  nodes["lab-concurrency"].value = "auto";
  nodes["lab-profile"].value = "misto";
  let poll;
  const windowEvents = {};
  const deadlines = new Set();
  const context = vm.createContext({
    AbortController, performance, fetch: (url, options) => url.startsWith("/api/laboratorio/")
      ? labFetch(url, options) : fetch(url, options), navigator: {}, crypto: webcrypto, location: { hash },
    document: { documentElement: makeNode(), getElementById: (id) => nodes[id], createElement: makeNode, createDocumentFragment: makeNode, addEventListener() {}, hidden: false },
    window: { addEventListener(type, callback) { windowEvents[type] = callback; }, setInterval(callback) { poll = callback; } },
    setTimeout(callback, delay) {
      if (delay === 350) queueMicrotask(callback);
      else deadlines.add(callback);
      return callback;
    },
    clearTimeout: (callback) => deadlines.delete(callback)
  });
  vm.runInContext(script, context);
  return { nodes, poll, windowEvents, expire: () => deadlines.forEach((abort) => abort()), context };
}

test("recupera os contadores e retoma somente itens sem confirmação, com as mesmas chaves", async () => {
  let available = true;
  const keys = [];
  const stored = new Set();
  const { nodes, poll } = panel(async (url, options) => {
    if (options.method !== "POST") {
      return available ? response(200, { counts }) : response(503, { error: "Banco indisponível" });
    }
    const key = options.headers["Idempotency-Key"];
    keys.push(key);
    stored.add(key);
    if (keys.length === 2) {
      available = false;
      throw new TypeError("Resposta perdida após a gravação");
    }
    return response(201, { id: key });
  });
  await settle();
  await nodes["lab-form"].send("submit");
  poll();
  await settle();
  assert.equal(nodes["sync-toggle"].lastElementChild.textContent, "Reconectando");
  assert.equal(nodes["batch-progress"].value, 1);
  assert.equal(nodes["n-na_fila"].textContent, "1");
  available = true;
  poll();
  poll();
  await settle();
  assert.equal(nodes["sync-toggle"].lastElementChild.textContent, "Ao vivo");
  assert.equal(nodes["load-error"].hidden, true);
  assert.equal(nodes["batch-progress"].value, 3);
  assert.equal(keys[1], keys[2]);
  assert.equal(stored.size, 3);
  assert.equal(keys.length, 4);
});

test("pedido de interrupção cancela a retomada automática", async () => {
  let posts = 0;
  const { nodes, poll } = panel(async (url, options) => {
    if (options.method !== "POST") return response(200, { counts });
    posts++;
    return response(503, { error: "Banco indisponível" });
  });
  await settle();
  await nodes["lab-form"].send("submit");
  nodes["stop-batch"].send("click");
  poll();
  await settle();
  assert.equal(posts, 1);
  assert.match(nodes["batch-message"].textContent, /Lote interrompido/);
});

test("conflitos de negócio não disparam reenvios automáticos", async () => {
  let posts = 0;
  const { nodes, poll } = panel(async (url, options) => {
    if (options.method !== "POST") return response(200, { counts });
    posts++;
    return response(409, { error: "Conflito de criação" });
  });
  await settle();
  await nodes["lab-form"].send("submit");
  poll();
  await settle();
  assert.equal(posts, 1);
  assert.match(nodes["batch-message"].textContent, /Conflito de criação/);
});

function startBatch(nodes, size, concurrency) {
  nodes["lab-size"].value = String(size);
  nodes["lab-size"].send("change");
  nodes["lab-concurrency"].value = String(concurrency);
  nodes["lab-concurrency"].send("change");
  return nodes["lab-form"].send("submit");
}

// O teste libera as primeiras respostas na ordem desejada. As demais são imediatas.
async function controlledBatch(size, concurrency) {
  const writes = [], pending = [];
  const { nodes, poll } = panel((url, options) => {
    if (options.method !== "POST") return response(200, { counts });
    const key = options.headers["Idempotency-Key"];
    writes.push({ key, body: options.body });
    if (writes.length <= concurrency) return new Promise(resolve => pending.push(resolve));
    return response(201, { id: key });
  });
  await settle();
  const running = startBatch(nodes, size, concurrency);
  await settle();
  assert.equal(writes.length, Math.min(size, concurrency));
  return { nodes, poll, running, writes, pending };
}

test("o modo automático ajusta a carga e informa o limite antes do envio", async () => {
  let active = 0, peak = 0;
  const { nodes } = panel(async (url, options) => {
    if (options.method !== "POST") return response(200, { counts });
    peak = Math.max(peak, ++active);
    await Promise.resolve();
    active--;
    return response(201, { id: options.headers["Idempotency-Key"] });
  });
  await settle();
  for (const [size, cap] of [[12, 1], [50, 5], [100, 5], [500, 10], [1000, 20]]) {
    peak = 0;
    await startBatch(nodes, size, "auto");
    assert.equal(peak, cap);
    assert.ok(nodes["load-preview"].textContent.includes(cap === 1 ? "350 ms" : "até " + cap + " simultâneas"));
    assert.equal(nodes["load-warning"].hidden, size < 1000);
  }
});

test("a média de confirmações exclui o tempo em que o lote ficou pausado", async () => {
  let time = 0, attempts = 0;
  const { nodes, context } = panel((url, options) => {
    if (options.method !== "POST") return response(200, { counts });
    time += 250;
    if (++attempts === 2) return response(503, { error: "Banco indisponível" });
    return response(201, { id: attempts });
  });
  context.performance = { now: () => time };
  await settle();
  await startBatch(nodes, 3, 1);
  assert.equal(nodes["batch-count"].textContent, "1 / 3");
  time += 60000;
  await nodes["lab-form"].send("submit");
  assert.equal(nodes["batch-count"].textContent, "3 / 3");
  assert.match(nodes["batch-rate"].textContent, /3 por segundo/);
});

test("um lote de 10.000 solicitações usa no máximo 50 envios simultâneos e chaves distintas", async () => {
  const keys = new Set();
  let posts = 0, active = 0, peak = 0;
  const { nodes } = panel(async (url, options) => {
    if (options.method !== "POST") return response(200, { counts });
    const key = options.headers["Idempotency-Key"];
    keys.add(key);
    posts++;
    peak = Math.max(peak, ++active);
    await Promise.resolve();
    active--;
    return response(201, { id: key });
  });
  await settle();
  await startBatch(nodes, 10000, 50);
  assert.equal(peak, 50);
  assert.equal(posts, 10000);
  assert.equal(keys.size, 10000);
  assert.equal(nodes["batch-progress"].max, 10000);
  assert.equal(nodes["batch-progress"].value, 10000);
  assert.equal(nodes["lab-concurrency"].disabled, false);
});

test("o tamanho personalizado só aceita inteiros entre 1 e 10.000", async () => {
  let posts = 0;
  const { nodes } = panel((url, options) => {
    if (options.method !== "POST") return response(200, { counts });
    return response(201, { id: ++posts });
  });
  await settle();
  nodes["lab-size"].value = "custom";
  nodes["lab-size"].send("change");
  assert.equal(nodes["custom-size-field"].hidden, false);
  assert.equal(nodes["lab-custom-size"].disabled, false);
  for (const value of ["", "0", "-5", "2.5", "10001", "abc"]) {
    nodes["lab-custom-size"].value = value;
    await nodes["lab-form"].send("submit");
    assert.equal(posts, 0, "Tamanho inválido aceito: " + value);
  }
  for (const size of [1, 17]) {
    nodes["lab-custom-size"].value = String(size);
    await nodes["lab-form"].send("submit");
    assert.equal(nodes["batch-progress"].value, size);
  }
  assert.equal(posts, 18);
  nodes["lab-size"].value = "6";
  nodes["lab-size"].send("change");
  assert.equal(nodes["custom-size-field"].hidden, true);
  assert.equal(nodes["lab-custom-size"].disabled, true);
});

test("interromper um lote aguarda os envios em andamento sem iniciar novos", async () => {
  const { nodes, poll, running, writes, pending } = await controlledBatch(500, 10);
  assert.equal(nodes["lab-concurrency"].disabled, true);
  nodes["stop-batch"].send("click");
  pending.forEach((resolve, i) => resolve(response(201, { id: i })));
  await running;
  poll();
  await settle();
  assert.equal(writes.length, 10);
  assert.equal(nodes["batch-progress"].value, 10);
  assert.match(nodes["batch-message"].textContent, /Lote interrompido/);
  assert.equal(nodes["run-batch"].disabled, false);
});

test("falhas em paralelo preservam as chaves e as confirmações recebidas fora de ordem", async () => {
  const { nodes, poll, running, writes, pending } = await controlledBatch(12, 5);
  pending[3](response(503, { error: "Banco indisponível" }));
  await settle();
  pending[4](response(201, { id: writes[4].key }));
  pending[1](response(503, { error: "Banco indisponível" }));
  pending[2](response(201, { id: writes[2].key }));
  pending[0](response(201, { id: writes[0].key }));
  await running;
  assert.equal(writes.length, 5);
  assert.equal(nodes["batch-progress"].value, 3);
  poll();
  await settle();
  assert.equal(nodes["batch-progress"].value, 12);
  assert.equal(writes.length, 14);
  assert.equal(new Set(writes.map(write => write.key)).size, 12);
  for (const i of [1, 3]) {
    const retries = writes.slice(5).filter(write => write.key === writes[i].key);
    assert.deepEqual(retries, [writes[i]]);
  }
});

test("um conflito entre falhas transitórias impede a retomada automática do lote", async () => {
  const { nodes, poll, running, writes, pending } = await controlledBatch(3, 5);
  pending[0](response(503, { error: "Banco indisponível" }));
  pending[1](response(409, { error: "Conflito de criação" }));
  pending[2](response(503, { error: "Banco indisponível" }));
  await running;
  poll();
  await settle();
  assert.equal(writes.length, 3);
  assert.match(nodes["batch-message"].textContent, /Conflito de criação/);
});

test("uma consulta pendurada expira e libera a próxima atualização", async () => {
  let attempts = 0;
  const { nodes, poll, expire } = panel(async (url, { signal }) => {
    if (++attempts > 1) return response(200, { counts });
    return new Promise((_, reject) => {
      signal.addEventListener("abort", () => reject(signal.reason));
    });
  });
  expire();
  await settle();
  assert.equal(nodes["sync-toggle"].lastElementChild.textContent, "Reconectando");
  poll();
  await settle();
  assert.equal(nodes["sync-toggle"].lastElementChild.textContent, "Ao vivo");
  assert.equal(attempts, 2);
});

test("inicia incidente compartilhado, exibe o fim previsto e cancela pelo ID", async () => {
  const requests = [];
  let current = null;
  const lab = panel(async () => response(200, { counts }), (url, options) => {
    if (url.endsWith("/slo")) return response(200, slo);
    if (options.method === "POST") {
      requests.push(JSON.parse(options.body));
      current = { ...requests[0], id: "inc-1", expires_at: "2026-12-09T12:01:00Z" };
    }
    if (options.method === "DELETE") {
      requests.push(url);
      current = null;
    }
    return response(200, { incident: current });
  });
  await settle();
  await lab.nodes["incident-form"].send("submit");
  assert.equal(lab.nodes["incident-stop"].hidden, false);
  assert.match(lab.nodes["incident-state"].textContent, /Workers pausados/);
  assert.deepEqual(requests[0], { kind: "worker_pausado", duration_seconds: 30 });
  await lab.nodes["incident-stop"].send("click");
  assert.match(lab.nodes["incident-state"].textContent, /Nenhum incidente ativo/);
  assert.equal(requests[1], "/api/laboratorio/incidente/inc-1");
});

test("SLO distingue janela vazia, violação e falta de acesso ao banco", async () => {
  let sample = response(200, slo);
  const lab = panel(async () => response(200, { counts }), (url) =>
    url.endsWith("/slo") ? sample : response(200, { incident: null }));
  await settle();
  assert.equal(lab.nodes["slo-status"].textContent, "Sem amostra");
  sample = response(200, { ...slo, eligible: 4, good: 3, missed: 1, ratio: .75 });
  lab.poll(); await settle();
  assert.equal(lab.nodes["slo-ratio"].textContent, "75%");
  assert.equal(lab.nodes["slo-status"].textContent, "Abaixo da meta");
  sample = response(503, { error: "Indisponível" });
  lab.poll(); await settle();
  assert.equal(lab.nodes["slo-status"].textContent, "Consulta indisponível");
  assert.equal(lab.nodes["slo-error"].hidden, false);
  assert.equal(lab.nodes["sync-toggle"].lastElementChild.textContent, "Ao vivo");
});

test("protocolo DLQ oferece reenvio, rastreamento e tempos dos intervalos encerrados", async () => {
  const lab = panel(async () => response(200, { counts }));
  await settle();
  lab.context.ticket = {
    id: "012345678901234567890123", status: "dlq", category: "acesso", scenario: "permanente",
    attempt: 3, cycle_attempt: 3, request_id: "req", trace_id: "c".repeat(32),
    trace_url: "http://localhost:16686/trace/" + "c".repeat(32),
    history: [{ at: "2026-12-09T12:00:00Z", status: "na_fila" },
      { at: "2026-12-09T12:00:02Z", status: "em_processamento" },
      { at: "2026-12-09T12:00:05Z", status: "dlq", reason: "limite_tentativas" }]
  };
  vm.runInContext("renderDetail(ticket)", lab.context);
  const flattened = [];
  function visit(node) {
    if (typeof node === "object") { flattened.push(node); node.children?.forEach(visit); }
  }
  visit(lab.nodes["detail-body"]);
  assert.equal(lab.nodes.retry.hidden, false);
  assert.match(lab.nodes.retry.firstChild.textContent, /Reenviar da DLQ/);
  assert.ok(flattened.some(node => node.href === lab.context.ticket.trace_url));
  assert.ok(flattened.some(node => node.textContent === lab.context.ticket.trace_id));
  assert.ok(flattened.some(node => node.textContent.includes("limite de tentativas")));
  assert.ok(flattened.some(node => node.children.includes("2 s")));
  assert.ok(flattened.some(node => node.children.includes("3 s")));
});

test("falha isolada no controle de incidentes impede mutações até a próxima leitura válida", async () => {
  let unavailable = true;
  let writes = 0;
  const lab = panel(async () => response(200, { counts }), (url, options) => {
    if (url.endsWith("/slo")) return response(200, slo);
    if (options.method === "POST") writes++;
    return unavailable ? response(503, { error: "Controle indisponível" }) : response(200, { incident: null });
  });
  await settle();
  assert.equal(lab.nodes["sync-toggle"].lastElementChild.textContent, "Ao vivo");
  assert.match(lab.nodes["incident-state"].textContent, /indisponível/);
  assert.equal(lab.nodes["incident-start"].disabled, true);
  await lab.nodes["incident-form"].send("submit");
  assert.equal(writes, 0);
  unavailable = false;
  lab.poll(); await settle();
  assert.equal(lab.nodes["incident-start"].disabled, false);
});

test("o resumo exibe o total e a participação por situação em laboratório, inclusive em uma fila vazia", async () => {
  let summary = { total: 4, counts: { na_fila: 2, concluida: 1, falhou: 1 } };
  const { nodes, poll } = panel(() => response(200, summary));
  await settle();
  assert.equal(nodes["n-total"].textContent, "4");
  assert.equal(nodes["n-concluida"].textContent, "1");
  assert.equal(nodes["share-concluida"].textContent, "25%");
  assert.equal(nodes["bar-concluida"].style.width, "25%");

  summary = { counts: { em_processamento: 2, dlq: 3 } };
  poll(); await settle();
  assert.equal(nodes["n-total"].textContent, "5");
  assert.equal(nodes["share-dlq"].textContent, "60%");

  summary = { total: 0, counts: {} };
  poll(); await settle();
  assert.equal(nodes["n-total"].textContent, "0");
  assert.equal(nodes["share-concluida"].textContent, "");
  assert.equal(nodes["bar-concluida"].style.width, "0%");
});

const processingSample = {
  workers: { active: 5, busy: 3, configured: 5, instances: 1 },
  per_second: 2.53, window_seconds: 30, eta_seconds: 125, paused: false
};

test("a fila atualiza os workers, a taxa de processamento e o tempo estimado a cada consulta", async () => {
  let summary = { counts: { na_fila: 313, em_processamento: 3 }, total: 316, processing: processingSample };
  const { nodes, poll } = panel(url => response(200, url === "/api/resumo" ? summary : { items: [] }),
    undefined, "#fila");
  await settle();
  assert.match(nodes["workers-active"].textContent, /^5\b/);
  assert.match(nodes["workers-detail"].textContent, /\b3\b/);
  assert.match(nodes["processing-rate"].textContent, /^2,53\b/);
  assert.match(nodes["queue-eta"].textContent, /^2\s*min\s*0?5\s*s$/);

  summary = { counts: { na_fila: 11, em_processamento: 1 }, total: 12, processing: {
    ...processingSample, workers: { active: 4, busy: 1, configured: 5, instances: 1 },
    per_second: 1.2, eta_seconds: 10
  } };
  poll(); await settle();
  assert.match(nodes["workers-active"].textContent, /^4\b/);
  assert.match(nodes["processing-rate"].textContent, /^1,20?\b/);
  assert.match(nodes["queue-eta"].textContent, /^10\s*s$/);
});

test("a estimativa distingue processamento pausado, ausência de vazão e fila vazia", async () => {
  const workers = { ...processingSample.workers, busy: 0 };
  let summary = { counts, total: 1, processing: { ...processingSample, workers, paused: true, eta_seconds: null } };
  const { nodes, poll } = panel(() => response(200, summary));
  await settle();
  assert.equal(nodes["queue-eta"].textContent, "Pausada");
  assert.match(nodes["workers-active"].textContent, /^5\b/);

  summary.processing = { ...summary.processing, paused: false, per_second: 0 };
  poll(); await settle();
  assert.match(nodes["processing-rate"].textContent, /^0(?:,0+)?\b/);
  assert.equal(nodes["queue-eta"].textContent, "—");
  assert.ok(nodes["queue-eta-detail"].textContent.trim());

  summary = { counts: { concluida: 10 }, total: 10, processing: { ...summary.processing, eta_seconds: 0 } };
  poll(); await settle();
  assert.equal(nodes["queue-eta"].textContent, "Fila vazia");
});

test("a indisponibilidade da telemetria, um resumo antigo e erros HTTP não mantêm valores obsoletos", async () => {
  const valid = response(200, { counts, processing: processingSample });
  let current = valid;
  const { nodes, poll } = panel(() => current);
  await settle();
  const values = () => ["workers-active", "processing-rate", "queue-eta"].map(id => nodes[id].textContent);
  const original = values();
  current = response(200, { counts, processing: { ...processingSample, workers: null, paused: null, eta_seconds: null } });
  poll(); await settle();
  assert.deepEqual(values(), ["—", original[1], "—"]);

  for (const missing of [response(200, { counts }), response(503, { error: "Banco indisponível" })]) {
    current = valid;
    poll(); await settle();
    assert.deepEqual(values(), original);
    current = missing;
    poll(); await settle();
    assert.deepEqual(values(), ["—", "—", "—"]);
  }
});

test("selecionar um cartão no laboratório abre a fila filtrada e mantém cartões e seletor sincronizados", async () => {
  const reads = [];
  const { nodes, windowEvents, context } = panel((url) => {
    if (url === "/api/resumo") return response(200, { counts, total: 1 });
    reads.push(url);
    return response(200, { items: [] });
  });
  await settle();
  assert.equal(nodes["queue-view"].hidden, true);
  const selected = nodes.metrics.children.find(button => button.dataset.status === "concluida");
  const dlq = nodes["open-dlq"];
  const click = { target: { closest: selector => selector === "[data-status]" ? selected : null } };
  nodes.metrics.send("click", click);
  assert.equal(context.location.hash, "#fila");
  windowEvents.hashchange();
  await settle();
  assert.equal(nodes["queue-view"].hidden, false);
  assert.equal(nodes["status-filter"].value, "concluida");
  assert.equal(selected.getAttribute("aria-pressed"), "true");
  assert.equal(reads.at(-1), "/api/solicitacoes?status=concluida");

  nodes.metrics.send("click", click);
  await settle();
  assert.equal(nodes["status-filter"].value, "");
  assert.equal(selected.getAttribute("aria-pressed"), "false");
  assert.equal(reads.at(-1), "/api/solicitacoes");

  nodes["status-filter"].value = "dlq";
  nodes["status-filter"].send("change");
  await settle();
  assert.equal(dlq.getAttribute("aria-pressed"), "true");
  assert.equal(reads.at(-1), "/api/solicitacoes?status=dlq");
});

test("a busca por protocolo percorre toda a lista recente e a paginação respeita seus limites", async () => {
  const items = Array.from({ length: 50 }, (_, i) => ({
    id: "abcde123ff001122" + (0xface0000 + i).toString(16),
    status: "na_fila", category: "acesso", scenario: "normal", attempt: 1,
    created_at: "2026-12-09T12:00:00Z", updated_at: "2026-12-09T12:00:00Z"
  }));
  const { nodes } = panel(url => response(200, url === "/api/resumo"
    ? { counts: { na_fila: 60 }, total: 60 } : { items }), undefined, "#fila");
  await settle();
  // O mock de replaceChildren retém o DocumentFragment com as linhas da página.
  const rows = () => nodes.tickets.children[0].children;
  const firstId = () => rows()[0].dataset.ticket;
  assert.equal(rows().length, 10);
  assert.equal(firstId(), items[0].id);
  assert.equal(nodes["previous-page"].disabled, true);

  for (let page = 1; page < 5; page++) {
    nodes["next-page"].send("click");
    assert.equal(rows().length, 10);
    assert.equal(firstId(), items[page * 10].id);
  }
  assert.equal(nodes["next-page"].disabled, true);
  nodes["previous-page"].send("click");
  assert.equal(firstId(), items[30].id);

  const last = items.at(-1).id;
  for (const query of ["#" + last.slice(-8).toUpperCase(), last]) {
    nodes["ticket-search"].value = query;
    nodes["ticket-search"].send("input");
    assert.equal(rows().length, 1);
    assert.equal(firstId(), last);
  }
  nodes["ticket-search"].value = "#11111111";
  nodes["ticket-search"].send("input");
  assert.equal(rows().length, 0);
  assert.equal(nodes["empty-queue"].hidden, false);
  assert.equal(nodes["clear-filters"].hidden, false);
  nodes["clear-filters"].send("click");
  await settle();
  assert.equal(nodes["ticket-search"].value, "");
  assert.equal(firstId(), items[0].id);
});

test("a criação pelo diálogo preserva o rascunho após falha e confirma o protocolo recebido", async () => {
  const writes = [];
  const { nodes } = panel((url, options) => {
    if (url === "/api/resumo") return response(200, { counts, total: 1 });
    if (options.method !== "POST") return response(200, { items: [] });
    writes.push(options);
    return writes.length === 1 ? response(503, { error: "Banco indisponível" })
      : response(201, { id: "abcde123ff001122face001a" });
  }, undefined, "#fila");
  await settle();
  nodes["open-create"].send("click");
  assert.equal(nodes["create-dialog"].open, true);
  nodes["create-form"].elements = { category: { value: "faturamento" } };
  nodes.scenario.value = "transitoria";

  await nodes["create-form"].send("submit");
  assert.equal(nodes["create-dialog"].open, true);
  assert.equal(nodes["create-message"].hidden, false);
  assert.equal(nodes["create-submit"].disabled, false);
  await nodes["create-form"].send("submit");
  assert.deepEqual(JSON.parse(writes[1].body), { category: "faturamento", scenario: "transitoria" });
  assert.ok(writes[0].headers["Idempotency-Key"]);
  assert.equal(writes[0].headers["Idempotency-Key"], writes[1].headers["Idempotency-Key"]);
  assert.equal(nodes["create-dialog"].open, false);
  assert.equal(nodes.created.hidden, false);
  assert.match(nodes["created-text"].textContent, /#FACE001A/);
  nodes["dismiss-created"].send("click");
  assert.equal(nodes.created.hidden, true);
});
