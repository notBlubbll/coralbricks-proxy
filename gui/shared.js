// Typography and small building blocks shared by the tab's render modules. The
// text sizes mirror OpenCode's own Context tab so the two pages sit together.
const ui = require("@opencode/ui");

const LINE = Object.freeze({ size: 13, weight: "regular", lineHeight: 16, tracking: -0.04 });
const LINE_MED = Object.freeze({ size: 13, weight: "medium", lineHeight: 16, tracking: -0.04 });
const SUB = Object.freeze({ size: 12, weight: "regular", lineHeight: 16, tracking: -0.02 });
const MICRO = Object.freeze({ size: 11, weight: "regular", lineHeight: 14, tracking: 0.02 });
const TINY = Object.freeze({ size: 10, weight: "regular", lineHeight: 12, tracking: 0 });

// Host icons (from the app's own icon set) for each model family.
const FAMILY_ICON = Object.freeze({
  claude: "comment",
  gpt: "code",
  glm: "brain",
  gemini: "globe",
  kimi: "speech-bubble",
  deepseek: "waveform",
  qwen: "graduation-cap",
  router: "fork",
  other: "cube",
});

function compact(list) {
  const out = [];
  for (const item of list) if (item) out.push(item);
  return out;
}

function gap(w) {
  return ui.box({ w, h: 1, shrink: false });
}

function inlineDot() {
  return ui.box({ w: 2, h: 2, center: true, shrink: false }, [ui.box({ w: 2, h: 2, radius: 1, fill: "icon-weak" })]);
}

// A number pushed to the right edge of a row, in a fixed-width column so the
// figures above and below it line up.
function rText(text, w, props) {
  return ui.row({ w, justify: "end", align: "center", shrink: false }, [ui.text(text, props)]);
}

// The small quiet text button the Context page uses for its mode switches.
function modeBtn(view, key, label, active, onPress) {
  return ui.row(
    { key, role: "button", label, h: 18, px: 4, align: "center", radius: 3, hover: "surface-hover", hoverTransition: 0.18, onPress: view.Handler(onPress) },
    [
      ui.text(label, {
        size: 11,
        weight: active ? "medium" : "regular",
        lineHeight: 14,
        color: active ? "text-muted" : "text-faint",
        opacity: active ? 0.92 : 0.48,
        noWrap: true,
      }),
    ],
  );
}

function sectionHeader(key, title, right) {
  return ui.row({ key, w: "full", h: 20, align: "center", justify: "between" }, compact([
    ui.text(title, { ...SUB, color: "text-muted", noWrap: true }),
    right || null,
  ]));
}

// A centred card for loading, error and empty states.
function statusCard(view, key, title, note, action) {
  return ui.col(
    { key, w: "full", py: 28, px: 16, center: true, gap: 6, radius: 6, fill: "bg-base", border: "border-base", borderWidth: 0.5 },
    compact([
      ui.text(title, { ...LINE_MED, color: "text-chrome", wrap: true, w: "full", minW: 0, shrink: true }),
      note && ui.text(note, { ...MICRO, color: "text-faint", wrap: true, w: "full", minW: 0, shrink: true }),
      action && ui.row(
        { key: `${key}-action`, role: "button", label: action.label, h: 24, px: 10, center: true, radius: 4, fill: "surface-2", hover: "surface-hover", hoverTransition: 0.18, onPress: view.Handler(action.onPress) },
        [ui.text(action.label, { ...MICRO, color: "text-chrome" })],
      ),
    ]),
  );
}

module.exports = { LINE, LINE_MED, SUB, MICRO, TINY, FAMILY_ICON, compact, gap, inlineDot, rText, modeBtn, sectionHeader, statusCard };
