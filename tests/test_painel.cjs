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

function panel(fetch) {
  const nodes = {};
  for (const [, id] of html.matchAll(/\bid="([^"]+)"/g)) {
    const listeners = {};
    nodes[id] = {
      value: "", dataset: {}, classList: { toggle() {} }, lastElementChild: {}, firstChild: {},
      addEventListener(type, callback) { listeners[type] = callback; },
      send(type) { return listeners[type]({ preventDefault() {} }); },
      setAttribute() {}, removeAttribute() {}
    };
  }
  nodes["lab-size"].value = "3";
  nodes["lab-profile"].value = "misto";
  let poll;
  const deadlines = new Set();
  vm.runInNewContext(script, {
    AbortController, fetch, crypto: webcrypto, location: { hash: "#laboratorio" },
    document: { getElementById: (id) => nodes[id], addEventListener() {}, hidden: false },
    window: { addEventListener() {}, setInterval(callback) { poll = callback; } },
    setTimeout(callback, delay) {
      if (delay === 350) queueMicrotask(callback);
      else deadlines.add(callback);
      return callback;
    },
    clearTimeout: (callback) => deadlines.delete(callback)
  });
  return { nodes, poll, expire: () => deadlines.forEach((abort) => abort()) };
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
