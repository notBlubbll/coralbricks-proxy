// Theme colours for the tab. Structural surfaces use the host's semantic tokens
// by name; the per-model-family tints are mixed from those tokens so the tiles
// follow the active theme the same way OpenCode's own Context page does.
const FAMILIES = ["claude", "gpt", "glm", "gemini", "kimi", "deepseek", "qwen", "router", "other"];

function clamp(n) {
  return n < 0 ? 0 : n > 255 ? 255 : Math.round(n);
}

// "#RRGGBB" or "#RRGGBBAA" -> { r, g, b, a }
function parse(hex) {
  if (typeof hex !== "string") return { r: 128, g: 128, b: 128, a: 255 };
  const s = hex.charAt(0) === "#" ? hex.slice(1) : hex;
  if (s.length === 3) return { r: parseInt(s[0] + s[0], 16) || 0, g: parseInt(s[1] + s[1], 16) || 0, b: parseInt(s[2] + s[2], 16) || 0, a: 255 };
  if (s.length >= 6) {
    return {
      r: parseInt(s.slice(0, 2), 16) || 0,
      g: parseInt(s.slice(2, 4), 16) || 0,
      b: parseInt(s.slice(4, 6), 16) || 0,
      a: s.length >= 8 ? parseInt(s.slice(6, 8), 16) : 255,
    };
  }
  return { r: 128, g: 128, b: 128, a: 255 };
}

function mix(a, b, t) {
  const u = Math.max(0, Math.min(1, t));
  return { r: clamp(a.r * (1 - u) + b.r * u), g: clamp(a.g * (1 - u) + b.g * u), b: clamp(a.b * (1 - u) + b.b * u), a: 255 };
}

function over(fg, bg) {
  return mix(bg, fg, fg.a / 255);
}

function h2(n) {
  const s = clamp(n).toString(16);
  return s.length < 2 ? `0${s}` : s;
}

function hex(c) {
  return `#${h2(c.r)}${h2(c.g)}${h2(c.b)}ff`;
}

function linear(v) {
  const u = Math.max(0, Math.min(1, v / 255));
  return u <= 0.04045 ? u / 12.92 : ((u + 0.055) / 1.055) ** 2.4;
}

function luma(c) {
  return 0.2126 * linear(c.r) + 0.7152 * linear(c.g) + 0.0722 * linear(c.b);
}

function contrast(a, b) {
  const [hi, lo] = [luma(a), luma(b)].sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
}

// Lifts an ink toward `target` until it reads on `bg`.
function ensureContrast(ink, bg, target, minRatio) {
  if (contrast(ink, bg) >= minRatio) return ink;
  let lo = 0;
  let hi = 1;
  let best = target;
  for (let i = 0; i < 10; i++) {
    const mid = (lo + hi) / 2;
    const candidate = mix(ink, target, mid);
    if (contrast(candidate, bg) >= minRatio) {
      best = candidate;
      hi = mid;
    } else lo = mid;
  }
  return best;
}

// The theme's text colour is the usual direction to lift toward, but a tinted
// fill can sit on the wrong side of it. Try white and black too and keep the
// first result that reads, or the most readable one if none does.
function readableInk(ink, bg, target, minRatio) {
  const candidates = [target, { r: 255, g: 255, b: 255, a: 255 }, { r: 0, g: 0, b: 0, a: 255 }].map((t) => ensureContrast(ink, bg, t, minRatio));
  return candidates.find((c) => contrast(c, bg) >= minRatio) || candidates.sort((a, b) => contrast(b, bg) - contrast(a, bg))[0];
}

let cached = null;

function resolve(theme) {
  const info = theme.Current() || { id: "default" };
  const dark = !!theme.IsDark();
  const key = `${info.id}:${dark}`;
  if (cached && cached.key === key) return cached;

  const token = (name) => parse(theme.Resolve(name));
  const bg = token("bg-base");
  const flat = (name) => over(token(name), bg);
  const layer1 = flat("surface-1");
  const layer2 = flat("surface-2");
  const textStrong = flat("text-chrome");
  const textMuted = flat("text-muted");
  const textFaint = flat("text-faint");

  // Quiet tints: a theme colour lifted toward the text ink, washed thinly over a surface.
  const lift = dark ? textStrong : { r: 22, g: 22, b: 22, a: 255 };
  const tone = (seed, liftAmount, wash) => {
    const dot = mix(seed, lift, dark ? liftAmount : liftAmount * 0.25);
    const base = dark ? mix(layer1, layer2, 0.45) : layer1;
    return { dot, fill: mix(base, dot, dark ? wash : wash * 0.7) };
  };
  const seeds = {
    claude: [flat("avatar-purple"), 0.42, 0.14],
    gpt: [flat("status-info"), 0.12, 0.13],
    glm: [flat("status-success"), 0.10, 0.13],
    gemini: [flat("avatar-cyan"), 0.40, 0.14],
    kimi: [flat("avatar-pink"), 0.42, 0.15],
    deepseek: [flat("avatar-blue"), 0.40, 0.13],
    qwen: [flat("avatar-yellow"), 0.34, 0.14],
    router: [flat("avatar-orange"), 0.38, 0.15],
  };

  const cats = Object.create(null);
  for (const id of FAMILIES) {
    const made = seeds[id] ? tone(...seeds[id]) : { dot: mix(textFaint, textMuted, 0.5), fill: layer2 };
    const icon = readableInk(made.dot, mix(made.fill, { r: 255, g: 255, b: 255, a: 255 }, 0.06), lift, 6.4);
    cats[id] = { id, dotHex: hex(made.dot), iconHex: hex(icon), fillHex: hex(made.fill) };
  }

  cached = { key, dark, family: (id) => cats[id] || cats.other };
  return cached;
}

module.exports = { resolve, FAMILIES };
