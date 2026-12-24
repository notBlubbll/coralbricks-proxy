// Coralbricks Desktop tab, window half: registers the "Coralbricks" panel and keeps its
// data fresh from the proxy's own RPC (coralbricks.panel). The page itself lives in
// panel.js and is loaded the first time the tab is drawn.
const plugin = require("@opencode/plugin");

const REFRESH_MS = 5000;
const SERIES_BINS = 48;
const WINDOWS = ["24u", "24h", "7d", "30d", "all"];
const TIME_MODES = ["requests", "tokens", "cost"];

// Async work goes through the host's task runner; a plain promise stands in
// when there is none, which is also what the tests provide.
function spawn(fn) {
  return typeof task !== "undefined" && task && typeof task.spawn === "function" ? task.spawn(fn) : Promise.resolve().then(fn);
}

module.exports = plugin.defineWindow((ctx) => {
  const service = (name) => {
    try {
      return ctx.GetService(name);
    } catch {
      return null;
    }
  };
  const changed = ctx.CreateSignal();
  const state = {
    status: "loading",
    error: "",
    win: "24h",
    timeMode: "tokens",
    selected: null,
    focus: null,
    showAll: false,
    usage: null,
    statusReport: null,
    series: null,
    seriesWindow: "",
    seriesMissing: false,
    updated: 0,
    attempt: 0,
    inFlight: false,
    rev: 0,
    active: false,
    closed: false,
  };
  const env = {
    state,
    Server: service("Server"),
    Theme: service("Theme"),
    Toast: service("Toast"),
    Composer: service("Composer"),
    Layout: service("Layout"),
    refresh: null,
    reload: null,
    onRender: null,
  };
  const bump = () => {
    state.rev += 1;
    changed.Fire();
  };
  env.refresh = bump;

  const seriesWindowFor = (win) => (win === "all" ? "30d" : win);

  // The app hands a plugin an RPC result as { ok, status, json: { output }, text }:
  // the method's return value sits under `output`. Anything without that wrapper
  // (an error body, for one) is returned as it is.
  function payload(response) {
    const json = response && response.json;
    if (json && typeof json === "object" && json.output && typeof json.output === "object") return json.output;
    return json;
  }

  // The most useful reason a failed call gives: its error text, the proxy's own
  // error body, or the HTTP status.
  function reasonOf(response) {
    if (!response || typeof response !== "object") return "no answer";
    if (response.error) return String(response.error).slice(0, 160);
    const body = response.json;
    if (body && typeof body === "object" && (body.message || body.type || body._tag)) {
      return `${body.type || body._tag || "error"}${body.message ? `: ${body.message}` : ""}`.slice(0, 200);
    }
    return response.status ? `HTTP ${response.status}` : "no answer";
  }

  // One refresh reads usage, live status and, when the proxy has it, the time
  // series. A stale response never overwrites a newer one.
  async function refresh(force) {
    if (state.closed) return;
    const attempt = ++state.attempt;
    state.inFlight = true;
    const call = (method, input) => env.Server.RpcAsync("coralbricks.panel", method, input);
    const wantsSeries = force || !state.seriesMissing;
    const jobs = [call("usage", {}), call("status", {})];
    if (wantsSeries) jobs.push(call("series", { window: seriesWindowFor(state.win), bins: SERIES_BINS }));
    const settled = await Promise.allSettled(jobs);
    if (state.closed || attempt !== state.attempt) return;
    state.inFlight = false;
    const at = (index) => {
      const result = settled[index];
      if (result.status === "fulfilled") return result.value || {};
      return { ok: false, status: 0, error: String((result.reason && result.reason.message) || result.reason) };
    };
    const usageCall = at(0);
    const liveCall = at(1);
    const seriesCall = wantsSeries ? at(2) : null;
    const report = payload(usageCall);
    const live = payload(liveCall);
    const series = seriesCall ? payload(seriesCall) : null;

    // Remember that this proxy lacks the series method before any early return,
    // so a failing refresh cannot make the timer re-ask for it every cycle.
    if (seriesCall) state.seriesMissing = !(seriesCall.ok && series && Array.isArray(series.bins));

    if (!usageCall.ok || !report || typeof report !== "object" || !report.windows) {
      state.status = "error";
      state.error = `The proxy answered ${reasonOf(usageCall)}. Check that Coralbricks is running, then retry.`;
      bump();
      return;
    }
    state.usage = report;
    state.statusReport = liveCall.ok && live && typeof live === "object" ? live : null;
    if (!state.seriesMissing) {
      state.series = series;
      state.seriesWindow = seriesWindowFor(state.win);
    }
    state.status = "ready";
    state.updated = Date.now();
    bump();
  }
  env.reload = () => spawn(() => refresh(true));

  let timer = null;
  const stopTimer = () => {
    if (timer !== null) {
      clearInterval(timer);
      timer = null;
    }
  };
  const startTimer = () => {
    if (timer !== null) return;
    timer = setInterval(() => {
      if (state.closed) return stopTimer();
      if (state.active && !state.inFlight) spawn(() => refresh(false));
    }, REFRESH_MS);
    try {
      if (timer && typeof timer.unref === "function") timer.unref();
    } catch {}
  };

  env.onRender = (props) => {
    if (state.closed) {
      state.closed = false;
      state.status = "loading";
    }
    state.active = props.active !== false;
    startTimer();
    if (state.status === "loading" && !state.inFlight) spawn(() => refresh(false));
    else if (state.status === "ready" && state.active && !state.inFlight && Date.now() - state.updated >= REFRESH_MS) spawn(() => refresh(false));
  };

  ctx.BindHotState(
    () => ({ win: state.win, timeMode: state.timeMode }),
    (saved) => {
      if (!saved || typeof saved !== "object") return;
      if (WINDOWS.includes(saved.win)) state.win = saved.win;
      if (TIME_MODES.includes(saved.timeMode)) state.timeMode = saved.timeMode;
    },
  );

  let page = null;
  const loadPage = () => page || (page = require("./panel.js"));

  env.panel = ctx.AddPanel({
    id: "main",
    title: "Coralbricks",
    description: "Proxy usage: tokens by model, spend over time, keys and recent errors",
    icon: "window-analytics",
    render: (view, props) => loadPage().render(env, view, props),
    onClose: () => {
      state.closed = true;
      state.active = false;
      stopTimer();
    },
  });

  ctx.AddCommand({
    id: "open",
    title: "Coralbricks: Show usage",
    run: () => {
      if (env.Layout) env.Layout.OpenPanel("main");
    },
  });
});
