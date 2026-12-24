// The two charts of the tab: the tinted tile map ("Tokens by model") and the
// time strip ("Over time"). Both follow the layout of OpenCode's Context page.
const ui = require("@opencode/ui");
const { layoutTreemap } = require("./treemap");
const fmt = require("./format");
const { SUB, MICRO, TINY, FAMILY_ICON, compact, modeBtn, sectionHeader } = require("./shared");

const TIME_MODES = [
  ["requests", "Requests"],
  ["tokens", "Tokens"],
  ["cost", "Cost"],
];

function focusMatches(focus, id, bigIds) {
  if (!focus) return true;
  return focus === "__other" ? !bigIds.has(id) : focus === id;
}

// ---------------------------------------------------------------------------
// Tile map
// ---------------------------------------------------------------------------
function buildTiles(env, view, pal, v, innerW) {
  const state = env.state;
  const focus = state.selected || state.focus;
  const bigIds = new Set(v.tileItems.map((t) => t.id).filter((id) => id !== "__other"));
  const trayPad = 3;
  const mapW = Math.max(196, innerW - trayPad * 2 - 1);
  const mapH = innerW >= 500 ? 96 : 88;
  const rects = layoutTreemap(v.tileItems, 0, 0, mapW, mapH);

  const tiles = rects.map((r) => {
    const item = r.item;
    const cat = pal.family(item.family);
    // The hitbox spans the exact cell; a 1px inset keeps a crisp moat between tiles.
    const hx = Math.round(r.x);
    const hy = Math.round(r.y);
    const rightEdge = r.x + r.w >= mapW - 0.5;
    const bottomEdge = r.y + r.h >= mapH - 0.5;
    const hw = Math.max(2, (rightEdge ? mapW : Math.round(r.x + r.w)) - hx);
    const hh = Math.max(2, (bottomEdge ? mapH : Math.round(r.y + r.h)) - hy);
    const rw = Math.max(2, hw - 2);
    const rh = Math.max(2, hh - 2);
    const tall = rw >= 90 && rh >= 56;
    const showName = rw >= Math.ceil(item.label.length * 7.2) + 34 && rh >= 24;
    const showVal = rw >= 48 && rh >= 42;
    const lit = focusMatches(focus, item.id, bigIds);
    const pinned = state.selected === item.id;
    const pctText = fmt.fmtPct(item.share * 100);
    const tokText = fmt.fmtTokens(item.value);
    const tileRad = Math.max(2, Math.min(4, Math.floor(Math.min(rw, rh) * 0.45)));
    const iconName = FAMILY_ICON[item.family] || "cube";
    const help = `${item.label} · ${tokText} tokens (${pctText})`;

    const card = ui.frame(
      {
        w: "full",
        h: "full",
        radius: tileRad,
        fill: cat.fillHex,
        border: lit && focus ? "border-strong" : "border-base",
        borderWidth: pinned ? 1 : lit && focus ? 0.75 : 0.5,
        hover: "surface-hover",
        press: "surface-press",
        hoverTransition: 0.18,
        opacity: lit ? 1 : 0.5,
      },
      compact([
        !showName && rw >= 22 && rh >= 22 && ui.box({ pin: { left: 0, top: 0, right: 0, bottom: 0 }, center: true }, [
          ui.icon(iconName, { size: 14, color: cat.iconHex }),
        ]),
        showName && ui.col(
          { pin: { left: tall ? 9 : 6, top: tall ? 7 : 5, right: tall ? 8 : 5, bottom: tall ? 7 : 4 }, justify: tall ? "between" : "start", gap: 1 },
          compact([
            ui.row({ gap: 5, align: "center", w: "full" }, [
              ui.icon(iconName, { size: 12, color: cat.iconHex }),
              ui.text(item.label, { size: 11, weight: "medium", lineHeight: 14, tracking: -0.02, color: "text-chrome", truncate: true, shrink: true, minW: 0 }),
            ]),
            showVal && ui.row({ gap: 5, align: "end" }, compact([
              ui.text(pctText, { size: tall ? 14 : 11, weight: tall ? "medium" : "regular", lineHeight: tall ? 16 : 13, tracking: -0.03, tabular: true, color: tall ? "text-chrome" : "text-muted", noWrap: true }),
              tall && ui.text(tokText, { ...TINY, tabular: true, color: "text-faint", noWrap: true }),
            ])),
          ]),
        ),
      ]),
    );

    return ui.box(
      {
        key: `tile-${item.id}`,
        role: "button",
        label: item.label,
        pin: { left: hx, top: hy },
        w: hw,
        h: hh,
        pad: 1,
        help,
        onHover: view.Handler((ev) => setFocus(env, item.id, ev)),
        onPress: view.Handler(() => toggleSelected(env, item.id)),
      },
      [card],
    );
  });

  return ui.col({ key: "sec-tiles", w: "full", gap: 4 }, [
    sectionHeader("hdr-tiles", "Tokens by model"),
    ui.box(
      { w: "full", pad: trayPad, radius: 7, fill: "surface-1", border: "border-weak", borderWidth: 0.5 },
      [ui.frame({ key: "coralbricks-map", w: mapW, h: mapH }, tiles)],
    ),
  ]);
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

function toggleSelected(env, id) {
  const state = env.state;
  state.selected = state.selected === id ? null : id;
  env.refresh();
}

// ---------------------------------------------------------------------------
// Time strip
// ---------------------------------------------------------------------------
function barCell(key, h, fill, opacity) {
  return ui.box({ key, grow: 1, minW: 1, maxW: 28, h, radius: 1, fill: "surface-1" }, [
    ui.box({ w: "full", h: "full", radius: 1, fill, opacity }),
  ]);
}

function buildStrip(env, view, pal, v, innerW) {
  const state = env.state;
  const bins = v.bins;
  const header = ui.row({ key: "hdr-time", w: "full", h: 20, align: "center", justify: "between" }, [
    ui.text("Over time", { ...SUB, color: "text-muted", noWrap: true }),
    ui.row({ gap: 2 }, TIME_MODES.map(([id, label]) => modeBtn(view, `tm-${id}`, label, state.timeMode === id, () => {
      state.timeMode = id;
      env.refresh();
    }))),
  ]);

  let card;
  if (!bins.available) {
    const note = state.seriesMissing
      ? "This chart needs the updated proxy. Restart Coralbricks' proxy to see usage over time."
      : "Nothing to chart in this window yet.";
    card = ui.col({ key: "time-empty", w: "full", px: 10, py: 12, radius: 6, fill: "surface-1", border: "border-weak", borderWidth: 0.5 }, [
      ui.text(note, { ...MICRO, color: "text-faint", wrap: true, w: "full", minW: 0, shrink: true }),
    ]);
  } else {
    const chartH = 44;
    const padTop = 3;
    const padBottom = 1;
    const innerH = chartH - padTop - padBottom;
    const focus = state.selected || state.focus;
    const bars = bins.list.map((bin, i) => {
      const lit = !focus || focus === bin.family || focus === "__other" && bin.family === "other";
      const peak = bin.h >= 1;
      if (bin.value <= 0) return ui.box({ key: `tb-${i}`, grow: 1, minW: 1, h: 1, fill: "surface-3" });
      return barCell(`tb-${i}`, Math.max(3, Math.round(bin.h * innerH)), lit && peak ? "surface-inverse" : pal.family(bin.family).dotHex, lit ? (peak ? 0.96 : 0.8) : 0.3);
    });
    card = ui.col({ key: "time-card", w: "full", px: 10, pt: 8, pb: 5, gap: 4, radius: 6, fill: "surface-1", border: "border-weak", borderWidth: 0.5 }, [
      ui.frame({ key: "coralbricks-bars", w: "full", h: chartH, shrink: false }, [
        ui.row({ pin: { left: 0, right: 0, top: padTop, bottom: padBottom }, gap: 2, align: "end" }, bars),
      ]),
      ui.row({ key: "coralbricks-axis", w: "full", align: "center", justify: "between" }, [
        ui.text(bins.leftText, { ...TINY, tabular: true, color: "text-faint" }),
        ui.text(bins.midText, { ...TINY, tabular: true, color: "text-faint" }),
        ui.text(bins.rightText, { ...TINY, tabular: true, color: "text-muted" }),
      ]),
    ]);
  }

  return ui.col({ key: "sec-time", w: "full", gap: 4 }, [header, card]);
}

module.exports = { buildTiles, buildStrip, focusMatches };
