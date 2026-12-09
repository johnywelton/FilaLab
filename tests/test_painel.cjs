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

function panel(fetch, labFetch = (url) => response(200, url.endsWith("/slo") ? slo : { incident: null })) {
  const nodes = {};
  function makeNode() {
    const listeners = {};
    return {
      value: "", textContent: "", dataset: {}, style: {}, classList: { toggle() {} }, lastElementChild: {}, firstChild: {},
      children: [], append(...items) { this.children.push(...items); }, focus() {},
      replaceChildren(...items) { this.children = items; },
      addEventListener(type, callback) { listeners[type] = callback; },
      send(type, event = { preventDefault() {} }) { return listeners[type](event); },
      setAttribute() {}, removeAttribute() {}
    };
  }
  for (const [, id] of html.matchAll(/\bid="([^"]+)"/g)) nodes[id] = makeNode();
  nodes["incident-kind"].value = "worker_pausado";
  nodes["incident-duration"].value = "30";
  nodes["lab-size"].value = "3";
  nodes["lab-profile"].value = "misto";
  let poll;
  const deadlines = new Set();
  const context = vm.createContext({
    AbortController, fetch: (url, options) => url.startsWith("/api/laboratorio/")
      ? labFetch(url, options) : fetch(url, options), navigator: {}, crypto: webcrypto, location: { hash: "#laboratorio" },
    document: { getElementById: (id) => nodes[id], createElement: makeNode, createDocumentFragment: makeNode, addEventListener() {}, hidden: false },
    window: { addEventListener() {}, setInterval(callback) { poll = callback; } },
    setTimeout(callback, delay) {
      if (delay === 350) queueMicrotask(callback);
      else deadlines.add(callback);
      return callback;
    },
    clearTimeout: (callback) => deadlines.delete(callback)
  });
  vm.runInContext(script, context);
  return { nodes, poll, expire: () => deadlines.forEach((abort) => abort()), context };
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
  assert.match(lab.nodes["incident-state"].textContent, /Worker pausado/);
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
