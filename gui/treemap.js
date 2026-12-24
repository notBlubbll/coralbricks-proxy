// Squarified treemap (Bruls, Huizing and van Wijk): lays items out in a box so
// every item gets area proportional to its value and the rectangles stay as
// square as possible. Pure: returns plain rectangles for the tile tray to draw.

function worstAspect(row, rowSum, side, remSum, remArea) {
  if (rowSum <= 0 || side <= 0 || remSum <= 0 || remArea <= 0) return Infinity;
  const thickness = ((rowSum / remSum) * remArea) / side;
  if (thickness <= 0) return Infinity;
  let worst = 0;
  for (const item of row) {
    const length = ((item.value / remSum) * remArea) / thickness;
    const ratio = length > thickness ? length / thickness : thickness / Math.max(0.0001, length);
    if (ratio > worst) worst = ratio;
  }
  return worst;
}

function layoutTreemap(items, x0, y0, w0, h0) {
  const out = [];
  const list = (items || []).filter((it) => it && it.value > 0).sort((a, b) => b.value - a.value);
  const total = list.reduce((sum, it) => sum + it.value, 0);
  if (list.length === 0 || total <= 0 || w0 <= 0 || h0 <= 0) return out;

  let x = x0;
  let y = y0;
  let w = w0;
  let h = h0;
  let remaining = total;
  let index = 0;
  while (index < list.length) {
    const horizontal = w >= h;
    const side = horizontal ? h : w;
    const area = w * h;
    const row = [list[index]];
    let rowSum = list[index++].value;
    // Grow the row while it keeps the worst aspect ratio from getting worse.
    while (index < list.length) {
      const candidate = list[index];
      const current = worstAspect(row, rowSum, side, remaining, area);
      row.push(candidate);
      if (worstAspect(row, rowSum + candidate.value, side, remaining, area) <= current) {
        rowSum += candidate.value;
        index++;
      } else {
        row.pop();
        break;
      }
    }
    const fraction = Math.max(0, Math.min(1, rowSum / Math.max(1e-9, remaining)));
    if (horizontal) {
      const strip = w * fraction;
      let cursor = y;
      for (const item of row) {
        const ih = (h * item.value) / Math.max(1e-9, rowSum);
        out.push({ item, x, y: cursor, w: strip, h: ih });
        cursor += ih;
      }
      x += strip;
      w = Math.max(0, w - strip);
    } else {
      const strip = h * fraction;
      let cursor = x;
      for (const item of row) {
        const iw = (w * item.value) / Math.max(1e-9, rowSum);
        out.push({ item, x: cursor, y, w: iw, h: strip });
        cursor += iw;
      }
      y += strip;
      h = Math.max(0, h - strip);
    }
    remaining -= rowSum;
  }
  return out;
}

module.exports = { layoutTreemap };
