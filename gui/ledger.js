// The row sections of the tab: "Models" (one row per model, expanding into the
// figures the old usage table had), "Keys" (the proxy's key pool) and "Recent
// errors" (the newest upstream failures /status records). Rows follow the
// layout of OpenCode's Context page ledger.
const ui = require("@opencode/ui");
const fmt = require("./format");
const { LINE, LINE_MED, MICRO, TINY, FAMILY_ICON, compact, rText } = require("./shared");
const { focusMatches } = require("./charts");

const VISIBLE_ROWS = 6;

function barWidth(innerW) {
  return Math.max(44, Math.min(116, Math.round(innerW * (innerW >= 420 ? 0.22 : 0.16))));
}

// A thin track with a filled part, the way the Context page draws a share.
function miniBar(barW, fw, fill, opacity) {
  return ui.box({ w: barW, h: 3, radius: 1.5, fill: "surface-3", shrink: false }, fw > 0 ? [
    ui.box({ w: Math.min(barW, Math.max(2, fw)), h: 3, radius: 1.5, fill, opacity }),
  ] : []);
}

function notify(env, message) {
  try {
    const toast = env.Toast;
    const show = toast && (toast.Show || toast.ShowAsync);
    if (typeof show === "function") show.call(toast, { title: message, variant: "info" });
  } catch {}
}

function switchModel(env, row) {
  try {
    env.Composer.SetModel("coralbricks", row.switchId || row.id);
    notify(env, `Switched this session to ${row.name}`);
  } catch {
    notify(env, `${row.name} isn't available right now`);
  }
}

function plural(n, word) {
  return `${Math.round(n)} ${word}${Math.round(n) === 1 ? "" : "s"}`;
}

function setFocus(env, id, ev) {
  const state = env.state;
  if (ev && ev.entered) {
    if (state.focus !== id) { state.focus = id; env.refresh(); }
  } else if (state.focus === id) {
    state.focus = null;
    env.refresh();
  }
}

function details(env, view, row, last) {
  const lines = [
    `${plural(row.requests, "request")} · ${fmt.fmtCost(row.cost)} · avg ${fmt.fmtMs(row.avgMs)}`,
    `Input ${fmt.fmtTokens(row.input)} · ${fmt.fmtPct(row.cachedPct)} cached · ${fmt.fmtTokens(row.uncached)} uncached`,
    `Output ${fmt.fmtTokens(row.output)}${row.reasoning > 0 ? ` · reasoning ${fmt.fmtTokens(row.reasoning)}` : ""}`,
    `${fmt.fmtTps(row)} decode · first token ${row.ttftN > 0 ? fmt.fmtMs(row.ttftMs) : "—"}`,
  ];
  const switchLabel = `Switch this session to ${row.name}`;
  return ui.col(
    { key: `row-x-${row.id}`, w: "full", py: 7, gap: 3, fill: "surface-1", corners: last ? [0, 0, 5.5, 5.5] : undefined },
    lines.map((text, i) => ui.row({ key: `row-x-${row.id}-${i}`, w: "full", pl: 33, pr: 12 }, [
      ui.text(text, { ...MICRO, color: "text-muted", wrap: true, shrink: true, minW: 0 }),
    ])).concat([
      ui.row(
        { key: `row-switch-${row.id}`, role: "button", label: switchLabel, w: "full", h: 24, pl: 33, pr: 12, gap: 6, align: "center", hover: "surface-hover", press: "surface-press", hoverTransition: 0.14, onPress: view.Handler(() => switchModel(env, row)) },
        [
          ui.icon("square-arrow-top-right", { size: 12, color: "icon-weak" }),
          ui.text(switchLabel, { ...MICRO, color: "text-interactive", noWrap: true }),
        ],
      ),
    ]),
  );
}

function buildModels(env, view, pal, v, innerW) {
  const state = env.state;
  const focus = state.selected || state.focus;
  const barW = barWidth(innerW);
  const bigIds = new Set(v.tileItems.map((t) => t.id).filter((id) => id !== "__other"));
  const visible = state.showAll ? v.rows : v.rows.slice(0, VISIBLE_ROWS);
  const rows = [];

  visible.forEach((row, index) => {
    const first = index === 0;
    const selected = state.selected === row.id;
    const last = index === visible.length - 1 && !selected;
    const lit = focusMatches(focus, row.id, bigIds);
    const corners = first && last ? [5.5, 5.5, 5.5, 5.5] : first ? [5.5, 5.5, 0, 0] : last ? [0, 0, 5.5, 5.5] : undefined;
    const cat = pal.family(row.family);
    const fw = Math.round(Math.max(0, Math.min(1, row.share)) * barW);
    const help = `${row.name} · ${fmt.fmtTokens(row.tokens)} tokens (${fmt.fmtPct(row.share * 100)}) · ${plural(row.requests, "request")} · ${fmt.fmtCost(row.cost)}`;
    rows.push(ui.frame(
      {
        key: `row-${row.id}`,
        role: "button",
        label: row.name,
        w: "full",
        h: 28,
        corners,
        fill: selected ? "surface-1" : lit && focus ? "surface-hover" : undefined,
        hover: "surface-hover",
        press: "surface-press",
        hoverTransition: 0.18,
        help,
        onHover: view.Handler((ev) => setFocus(env, row.id, ev)),
        onPress: view.Handler(() => {
          state.selected = selected ? null : row.id;
          env.refresh();
        }),
      },
      compact([
        !first && ui.box({ pin: { left: 0, right: 0, top: 0 }, h: 0.5, fill: "border-weak" }),
        ui.row({ pin: { left: 0, right: 0, top: 0, bottom: 0 }, px: 12, gap: 8, align: "center" }, compact([
          ui.icon(FAMILY_ICON[row.family] || "cube", { size: 13, color: selected || (lit && focus) ? "text-chrome" : cat.iconHex, opacity: lit ? 1 : 0.5 }),
          ui.text(row.name, { ...(selected ? LINE_MED : LINE), color: "text-chrome", truncate: true, shrink: true, minW: 0, grow: 1 }),
          miniBar(barW, fw, lit && focus ? "surface-inverse" : cat.dotHex, lit ? 1 : 0.4),
          rText(fmt.fmtTokens(row.tokens), 46, { ...LINE_MED, tabular: true, color: "text-chrome", noWrap: true }),
          rText(fmt.fmtPct(row.share * 100), 38, { ...MICRO, tabular: true, color: "text-faint", noWrap: true }),
        ])),
      ]),
    ));
    if (selected) rows.push(details(env, view, row, index === visible.length - 1));
  });

  if (!state.showAll && v.rows.length > VISIBLE_ROWS) {
    const label = `Show all ${v.rows.length} models`;
    rows.push(ui.row(
      { key: "rows-more", role: "button", label, w: "full", h: 24, px: 12, align: "center", hover: "surface-hover", press: "surface-press", hoverTransition: 0.14, onPress: view.Handler(() => { state.showAll = true; env.refresh(); }) },
      [ui.text(label, { ...MICRO, color: "text-faint" })],
    ));
  }

  return ui.col({ w: "full", radius: 6, fill: "bg-base", border: "border-base", borderWidth: 0.5, pad: 0.5 }, rows);
}

function buildKeys(env, view, pal, v, innerW) {
  const rows = [];
  if (!v.keys.length) {
    rows.push(ui.row({ key: "keys-none", w: "full", h: 28, px: 12, align: "center" }, [
      ui.text("No keys configured in the proxy's key pool.", { ...MICRO, color: "text-faint" }),
    ]));
  } else {
    for (const k of v.keys) {
      const label = k.name ? `${k.name} · ${k.hint}` : (k.hint || `key ${k.index}`);
      const busy = k.sessions > 0;
      const sessions = busy ? `${k.sessions} session${k.sessions === 1 ? "" : "s"}` : "idle";
      rows.push(ui.row({ key: `key-${k.index}`, w: "full", h: 28, px: 12, gap: 8, align: "center", help: `Key ${k.index}: ${label}` }, [
        ui.icon("lock", { size: 13, color: busy ? "status-success" : "icon-weak" }),
        ui.text(label, { ...LINE, color: "text-chrome", truncate: true, shrink: true, minW: 0, grow: 1 }),
        rText(sessions, 92, { ...MICRO, tabular: true, color: busy ? "text-muted" : "text-faint", noWrap: true }),
      ]));
    }
  }
  return ui.col({ w: "full", radius: 6, fill: "bg-base", border: "border-base", borderWidth: 0.5, pad: 0.5 }, rows);
}

function buildErrors(env, view, pal, v, innerW) {
  if (!v.errors.length) return null;
  const rows = v.errors.map((e, i) => {
    const statusText = e.status != null ? `HTTP ${e.status}` : e.kind;
    const head = `${fmt.fmtClock(e.at)} · ${statusText}${e.model ? ` · ${e.model}` : ""}`;
    return ui.row({ key: `err-${i}`, w: "full", px: 12, py: 5, gap: 8, align: "center", help: e.detail || head }, [
      ui.icon("warning", { size: 13, color: "icon-weak" }),
      ui.col({ gap: 1, shrink: true, minW: 0, grow: 1 }, [
        ui.text(head, { ...MICRO, color: "text-muted", noWrap: true }),
        ui.text(e.detail || "—", { ...TINY, color: "text-faint", truncate: true, shrink: true, minW: 0 }),
      ]),
    ]);
  });
  return ui.col({ w: "full", radius: 6, fill: "bg-base", border: "border-base", borderWidth: 0.5, pad: 0.5 }, rows);
}

module.exports = { buildModels, buildKeys, buildErrors };
