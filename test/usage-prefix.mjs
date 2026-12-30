// Isolated regression test for usage model-id normalization.
// Spawns a standalone proxy on an ephemeral loopback port with throwaway
// usage files, seeds a JSONL log and a lifetime snapshot containing both the
// bare and the coralbricks/-prefixed spelling of glm-5.4-abliterated-value,
// then asserts GET /usage merges them under the prefixed id while preserving
// request and token counts.
import { spawn } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import net from "node:net";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const PLUGIN = path.join(path.dirname(fileURLToPath(import.meta.url)), "..", "index.js");
const RUNTIME = process.execPath;

const BARE = "glm-5.4-abliterated-value";
const PREFIXED = "coralbricks/glm-5.4-abliterated-value";

function check(cond, name, extra = "") {
  if (!cond) {
    console.error(`FAIL ${name} ${extra}`);
    throw new Error(`FAIL ${name} ${extra}`);
  }
  console.log(`PASS ${name}`);
}

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const { port } = srv.address();
      srv.close(() => resolve(port));
    });
  });
}

const TMP = fs.mkdtempSync(path.join(os.tmpdir(), "coralbricks-usage-prefix-"));
const USAGE_FILE = path.join(TMP, "usage.json");
const USAGE_LOG = path.join(TMP, "usage.jsonl");
const KEYS_FILE = path.join(TMP, "keys.json");
const LOG_FILE = path.join(TMP, "proxy.log");

const now = Date.now();
// Record shape: n=requests, i=input, o=output, r=reasoning, c=cached, gm=genMs.
const records = [
  { t: now - 4000, m: BARE, k: 1, n: 2, i: 100, o: 40, r: 5, c: 10, gm: 500, ms: 1000, ttft: 100, sr: true },
  { t: now - 3000, m: PREFIXED, k: 1, n: 1, i: 50, o: 20, r: 0, c: 5, gm: 300, ms: 500, ttft: 50, sr: true },
  { t: now - 2000, m: BARE, k: 2, n: 1, i: 200, o: 80, r: 8, c: 20, gm: 800, ms: 1200, ttft: 120, sr: true },
  { t: now - 1000, m: PREFIXED, k: 2, n: 3, i: 30, o: 10, r: 2, c: 0, gm: 250, ms: 400, ttft: 40, sr: true },
];
fs.writeFileSync(USAGE_LOG, records.map((r) => JSON.stringify(r)).join("\n") + "\n", "utf8");

const lifetimeSeed = {
  [BARE]: { requests: 10, input: 1000, output: 500, reasoning: 25, cached: 100, genMs: 4000 },
  [PREFIXED]: { requests: 20, input: 2000, output: 800, reasoning: 15, cached: 200, genMs: 6000 },
};
fs.writeFileSync(USAGE_FILE, JSON.stringify({ since: now - 5000, lifetime: lifetimeSeed }), "utf8");

let proxy = null;
try {
  const PORT = await freePort();
  proxy = spawn(RUNTIME, [PLUGIN], {
    env: {
      ...process.env,
      CORALBRICKS_PROXY_KEYS: "",
      CORALBRICKS_PROXY_KEYS_FILE: KEYS_FILE,
      CORALBRICKS_PROXY_LOG_FILE: LOG_FILE,
      CORALBRICKS_PROXY_USAGE_FILE: USAGE_FILE,
      CORALBRICKS_PROXY_USAGE_LOG: USAGE_LOG,
      CORALBRICKS_PROXY_PORT: String(PORT),
      CORALBRICKS_PROXY_UPSTREAM: `http://127.0.0.1:${PORT}/v1`,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let proxyOutput = "";
  proxy.stdout.on("data", (d) => { proxyOutput += d; });
  proxy.stderr.on("data", (d) => { proxyOutput += d; });

  let healthy = false;
  for (let i = 0; i < 100; i++) {
    try {
      const h = await fetch(`http://127.0.0.1:${PORT}/healthz`);
      if (h.ok) { healthy = true; break; }
    } catch {}
    await delay(100);
  }
  check(healthy, "proxy starts on ephemeral loopback port", proxyOutput.slice(-1000));

  const res = await fetch(`http://127.0.0.1:${PORT}/usage`);
  check(res.ok, "GET /usage ok", `status=${res.status}`);
  const usage = await res.json();

  // ---- models.all (all records in the JSONL, bare + prefixed merged) ----
  const modelsAll = usage.models?.all || {};
  check(Object.keys(modelsAll).length === 1, "models.all has one model bucket", JSON.stringify(Object.keys(modelsAll)));
  check(Object.hasOwn(modelsAll, PREFIXED), "models.all keyed by coralbricks/glm-5.4-abliterated-value");
  check(!Object.hasOwn(modelsAll, BARE), "models.all has no bare duplicate");
  const mA = modelsAll[PREFIXED] || {};
  check(mA.requests === 7, "models.all preserves requests", `got=${mA.requests}`);
  check(mA.input === 380, "models.all preserves input tokens", `got=${mA.input}`);
  check(mA.output === 150, "models.all preserves output tokens", `got=${mA.output}`);
  check(mA.reasoning === 15, "models.all preserves reasoning tokens", `got=${mA.reasoning}`);
  check(mA.cached === 35, "models.all preserves cached tokens", `got=${mA.cached}`);

  // ---- perKey.all: each key's bare + prefixed records merge ----
  const perKeyAll = usage.perKey?.all || {};
  check(Object.hasOwn(perKeyAll, "1"), "perKey.all has key slot 1");
  check(Object.hasOwn(perKeyAll, "2"), "perKey.all has key slot 2");
  for (const [slot, expected] of Object.entries({
    1: { requests: 3, input: 150, output: 60, reasoning: 5, cached: 15 },
    2: { requests: 4, input: 230, output: 90, reasoning: 10, cached: 20 },
  })) {
    const models = perKeyAll[slot]?.models || {};
    check(Object.keys(models).length === 1, `perKey.all[${slot}] has one model bucket`, JSON.stringify(Object.keys(models)));
    check(Object.hasOwn(models, PREFIXED), `perKey.all[${slot}] keyed by ${PREFIXED}`);
    check(!Object.hasOwn(models, BARE), `perKey.all[${slot}] has no bare duplicate`);
    const s = models[PREFIXED] || {};
    check(s.requests === expected.requests, `perKey.all[${slot}] preserves requests`, `got=${s.requests}`);
    check(s.input === expected.input, `perKey.all[${slot}] preserves input tokens`, `got=${s.input}`);
    check(s.output === expected.output, `perKey.all[${slot}] preserves output tokens`, `got=${s.output}`);
    check(s.reasoning === expected.reasoning, `perKey.all[${slot}] preserves reasoning tokens`, `got=${s.reasoning}`);
    check(s.cached === expected.cached, `perKey.all[${slot}] preserves cached tokens`, `got=${s.cached}`);
  }
  const keyTotal = perKeyAll["1"]?.total || {};
  check(keyTotal.requests === 3 && keyTotal.input === 150 && keyTotal.output === 60,
    "perKey.all[1].total preserves requests and tokens", JSON.stringify(keyTotal));

  // ---- lifetime snapshot merge ----
  const lifetime = usage.lifetime || {};
  check(Object.hasOwn(lifetime, PREFIXED), `lifetime keyed by ${PREFIXED}`);
  check(!Object.hasOwn(lifetime, BARE), "lifetime has no bare duplicate");
  const lt = lifetime[PREFIXED] || {};
  check(lt.requests === 30, "lifetime merges requests", `got=${lt.requests}`);
  check(lt.input === 3000, "lifetime merges input tokens", `got=${lt.input}`);
  check(lt.output === 1300, "lifetime merges output tokens", `got=${lt.output}`);
  check(lt.reasoning === 40, "lifetime merges reasoning tokens", `got=${lt.reasoning}`);
  check(lt.cached === 300, "lifetime merges cached tokens", `got=${lt.cached}`);
  check(lt.genMs === 10000, "lifetime merges genMs", `got=${lt.genMs}`);

  console.log("ALL USAGE PREFIX TESTS PASSED");
} finally {
  if (proxy && !proxy.killed) {
    proxy.kill();
    await Promise.race([
      new Promise((resolve) => proxy.once("exit", resolve)),
      delay(3000),
    ]);
    if (proxy.exitCode === null) proxy.kill("SIGKILL");
  }
  try { fs.rmSync(TMP, { recursive: true, force: true }); } catch {}
}
