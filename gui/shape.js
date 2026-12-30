// Turns the proxy's payloads into what the tab draws. Pure: no UI, no clock of
// its own, and every missing field is treated as zero so a half-loaded report
// renders a quiet page instead of throwing.
const { fmtTokens, fmtCost, displayName, familyOf } = require("./format");

const ZERO = Object.freeze({
  requests: 0, input: 0, output: 0, reasoning: 0, cached: 0, estimated: 0, seeded: 0, cost: 0,
  avgTps: 0, meanTps: 0, lastTps: 0, medTps: 0, tpsN: 0, ttftMs: 0, ttftN: 0, avgMs: 0,
  cachedReal: 0, inputReal: 0, cachedPct: 0,
});

function num(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n : 0;
}

// One usage stat block (a window total or a model's row) with every field numeric.
function statOf(value) {
  const out = {};
  for (const key of Object.keys(ZERO)) out[key] = num(value && value[key]);
  return out;
}

const STRIP_LABELS = { "24u": "Midnight", "24h": "24h ago", "7d": "7d ago", "30d": "30d ago" };

// Key slots from /status: index, name, hint, sessions.
function keyRows(status) {
  const slots = status && Array.isArray(status.keySlots) ? status.keySlots : [];
  return slots.map((s) => ({
    index: num(s && s.index),
    name: (s && s.name) || "",
    hint: String((s && s.hint) || ""),
    sessions: num(s && s.sessions),
  }));
}

// The newest few upstream failures recorded by the proxy (newest first).
function errorRows(status, limit = 5) {
  const list = status && Array.isArray(status.recentErrors) ? status.recentErrors : [];
  return list.slice(0, limit).map((e) => ({
    at: num(e && e.at),
    kind: String((e && e.kind) || "error"),
    status: e && Number.isFinite(e.status) ? e.status : null,
    model: e && e.model ? displayName(e.model) : "",
    detail: String((e && e.detail) || "").slice(0, 160),
  }));
}

// Folds the proxy's bins into `cols` columns, summing one field and keeping each
// column's token-dominant model for its colour.
function groupBins(bins, cols, mode) {
  const n = bins.length;
  const count = Math.max(1, Math.min(cols, n));
  const list = [];
  let peak = 0;
  for (let b = 0; b < count; b++) {
    const s0 = Math.floor((b / count) * n);
    const s1 = Math.min(n, Math.max(s0 + 1, Math.floor(((b + 1) / count) * n)));
    let value = 0;
    let top = null;
    let topTokens = -1;
    const byModel = Object.create(null);
    for (let i = s0; i < s1; i++) {
      const bin = bins[i] || {};
      value += num(bin[mode]);
      if (bin.model) {
        byModel[bin.model] = (byModel[bin.model] || 0) + num(bin.tokens);
        if (byModel[bin.model] > topTokens) { topTokens = byModel[bin.model]; top = bin.model; }
      }
    }
    value = +value.toFixed(6);
    if (value > peak) peak = value;
    list.push({ value, family: top ? familyOf(top) : "other" });
  }
  let total = 0;
  for (const item of list) {
    total += item.value;
    item.h = peak > 0 ? Math.max(0, item.value / peak) : 0;
  }
  return { list, peak, total: +total.toFixed(6) };
}

function amount(mode, value) {
  if (mode === "cost") return fmtCost(value);
  if (mode === "requests") return `${Math.round(value)} request${Math.round(value) === 1 ? "" : "s"}`;
  return fmtTokens(value);
}

function binsOf(series, win, timeMode, cols) {
  const seriesWindow = win === "all" ? "30d" : win;
  const out = { available: false, window: seriesWindow, cols: Math.max(1, num(cols) || 1), list: [], leftText: STRIP_LABELS[seriesWindow] || "", midText: "", rightText: "" };
  if (!series || !Array.isArray(series.bins) || series.bins.length === 0) return out;
  const grouped = groupBins(series.bins, out.cols, timeMode === "cost" ? "cost" : timeMode === "requests" ? "requests" : "tokens");
  out.available = true;
  out.list = grouped.list;
  out.cols = grouped.list.length;
  out.midText = grouped.peak > 0 ? `peak ${amount(timeMode, grouped.peak)}` : "";
  out.rightText = grouped.total > 0 ? `total ${amount(timeMode, grouped.total)}` : "";
  return out;
}

function heroOf(totals) {
  return { pct: null, window: null, field: null, text: fmtTokens(totals.input + totals.output), requests: totals.requests, cachePct: totals.cachedPct };
}

function buildView({ usage, status, series, win = "24h", timeMode = "tokens", cols = 36, now = Date.now() } = {}) {
  const u = usage && typeof usage === "object" ? usage : {};
  const totals = statOf((u.windows || {})[win]);
  const modelMap = (u.models || {})[win] || {};
  const rows = [];
  let sum = 0;
  for (const [id, value] of Object.entries(modelMap)) {
    const st = statOf(value);
    const tokens = st.input + st.output;
    if (tokens <= 0) continue;
    sum += tokens;
    rows.push({
      id,
      name: displayName(id),
      switchId: u.switchIds?.[id] || id,
      family: familyOf(id),
      tokens,
      requests: st.requests,
      input: st.input,
      output: st.output,
      reasoning: st.reasoning,
      cached: st.cached,
      uncached: Math.max(0, st.input - st.cached),
      cachedPct: st.cachedPct,
      cost: st.cost,
      avgTps: st.avgTps,
      tpsN: st.tpsN,
      ttftMs: st.ttftMs,
      ttftN: st.ttftN,
      avgMs: st.avgMs,
      share: 0,
    });
  }
  rows.sort((a, b) => b.tokens - a.tokens || (a.id < b.id ? -1 : 1));
  for (const r of rows) r.share = sum > 0 ? r.tokens / sum : 0;

  const rail = rows.filter((r) => r.share >= 0.0025).map((r) => ({ id: r.id, family: r.family, value: r.tokens, share: r.share }));

  // Tiles: each model with at least a 1.8% share, the rest folded into one tile.
  const tileItems = [];
  let rest = 0;
  for (const r of rows) {
    if (r.share >= 0.018) tileItems.push({ id: r.id, label: r.name, family: r.family, value: r.tokens, share: r.share });
    else rest += r.tokens;
  }
  if (rest > 0) tileItems.push({ id: "__other", label: "Other models", family: "other", value: rest, share: sum > 0 ? rest / sum : 0 });

  const bins = binsOf(series, win, timeMode, cols);
  return {
    win,
    now: num(now),
    totals,
    hero: heroOf(totals),
    rail,
    tileItems,
    rows,
    bins,
    seriesWindow: bins.window,
    keys: keyRows(status),
    errors: errorRows(status),
  };
}

module.exports = { buildView };
