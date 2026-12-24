#!/usr/bin/env node

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const hoverScript = new vm.Script(
  readFileSync(new URL("../src/components/uplot_chart/hover_points.js", import.meta.url), "utf8"),
  { filename: "hover_points.js" },
);
function installHoverPoints(context) {
  context.document ??= { addEventListener() {} };
  hoverScript.runInContext(context);
  return context.window.__kymo_hp;
}
const { nullGaps, createHoverPointLookup, plotPosition } = installHoverPoints(vm.createContext({ window: {} }));
let passed = 0;
function test(name, run) {
  run();
  console.log(`ok ${++passed} - ${name}`);
}

test("browser startup exposes only the namespaced helpers and preserves them on reload", () => {
  const context = vm.createContext({ window: {} });
  const helper = installHoverPoints(context);
  assert.equal(typeof helper.createHoverPointLookup, "function");
  for (const name of ["nullColumn", "nullGaps", "hasHoverPoint", "createHoverPointLookup", "plotPosition", "clearHover", "KYMO_HOVER_POINTS"]) {
    assert.equal(vm.runInContext(`typeof ${name}`, context), "undefined", `${name} stays out of the global scope`);
  }
  assert.equal(installHoverPoints(context), helper);
  assert.equal(installHoverPoints(context).createHoverPointLookup, helper.createHoverPointLookup);
});

test("nullGaps copies every column but x with its NaN gaps nulled and every other value kept", () => {
  const x = Float64Array.from([0, 1, 2]), wire = [x, Float64Array.from([NaN, 1.5, Infinity]), Float64Array.from([-Infinity, -0, NaN])];
  const data = nullGaps(wire);
  assert.notEqual(data, wire);
  assert.equal(data[0], x, "x stays the typed column");
  assert.deepEqual(Array.from(data.slice(1), c => Array.from(c)), [[null, 1.5, Infinity], [-Infinity, -0, null]]);
});

test("the shared pointer mapping reads the live overlay rect, clamps x past a side to its exact bound, and rejects moves outside the plot band", () => {
  const chart = { over: { getBoundingClientRect: () => ({ left: 100.25, top: 50, width: 235.390625, height: 200 }) } };
  const inside = plotPosition(chart, 150.25, 60);
  assert.deepEqual([inside.left, inside.top], [50, 10]);
  const w = 235.390625;
  for (const x of [0, 0.5, 1, w - 1, w - 0.5, w]) assert.equal(plotPosition(chart, 100.25 + x, 60).left, x, `plot x ${x}`);
  assert.equal(plotPosition(chart, 80, 60).left, 0, "the left gutter reads the left edge");
  assert.equal(plotPosition(chart, 400, 60).left, w, "the right gutter reads the right edge");
  assert.equal(plotPosition(chart, 150, 49.9), null, "above the plot band");
  assert.equal(plotPosition(chart, 150, 250.1), null, "below the plot band");
  assert.equal(plotPosition({ over: { getBoundingClientRect: () => ({ left: 0, top: 0, width: 0, height: 200 }) } }, 0, 10), null, "an unsized plot");
});

test("clearHover clears the hover, or only its chart's, publishing the off-chart cursor while that chart is still the source", () => {
  const cursors = [];
  const window = { __kymo_hoversrc: "a", __kymo_charts: { a: { setCursor: ({ left, top }, _, publish) => cursors.push([left, top, publish, window.__kymo_hoversrc]) } } };
  const { clearHover } = installHoverPoints(vm.createContext({ window }));
  clearHover("b");
  assert.equal(window.__kymo_hoversrc, "a", "a peer leaves the source's hover");
  clearHover();
  assert.deepEqual(cursors, [[-10, -10, true, "a"]], "the source publishes the off-chart cursor to its peers before it lets go");
  assert.equal(window.__kymo_hoversrc, null);
  clearHover();
  assert.equal(cursors.length, 1, "no hover, nothing to clear");
  window.__kymo_hoversrc = "gone";
  clearHover();
  assert.equal(window.__kymo_hoversrc, null, "a source whose chart is gone still lets go");
});

test("a scroll drops the hover only when it carries the hovered chart", () => {
  const chart = {}, listeners = [];
  const document = { addEventListener: (type, listener, options) => listeners.push([type, listener, options.capture]), getElementById: (id) => (id === "a" ? chart : null) };
  const window = { __kymo_hoversrc: "a", __kymo_charts: { a: { setCursor() {} } } };
  installHoverPoints(vm.createContext({ window, document }));
  assert.equal(listeners.length, 1);
  const [type, onScroll, capture] = listeners[0];
  assert.deepEqual([type, capture], ["scroll", true], "a capturing scroll listener, since scroll events don't bubble");
  onScroll({ target: { contains: () => false } });
  assert.equal(window.__kymo_hoversrc, "a", "a scroller that doesn't hold the chart (a log, the run list) keeps the hover");
  onScroll({ target: { contains: (node) => node === chart } });
  assert.equal(window.__kymo_hoversrc, null, "a scroller that holds it drops the hover");
});

test("nearest is opt-in, measured by x, and keeps exact-column samples", () => {
  const lookup = createHoverPointLookup([
    [0, 90, 91, 92, 100], [7, null, null, null, 8],
  ], 1, 1, 2, 0);
  assert.equal(lookup(0, 1, false), -1);
  assert.equal(lookup(0, 1, true), 4);
  assert.equal(lookup(0, 0, true), 0);
});

test("ties prefer earlier samples and sparse endpoints remain available", () => {
  const lookup = createHoverPointLookup([
    [-1, 0, 5, 10, 11], [null, 7, null, 8, null],
  ], 1, 1, 2, 0);
  assert.equal(lookup(0, 2, true), 1);
  assert.equal(lookup(0, 0, true), 1);
  assert.equal(lookup(0, 4, true), 3);
});

test("marker-only samples are real points and empty runs remain absent", () => {
  const lookup = createHoverPointLookup([
    [0, 1, 2], [null, null, null], [null, null, null],
    [null, 2, null], [null, null, null],
  ], 1, 1, 3, 2);
  assert.equal(lookup(0, 1, false), 1);
  assert.equal(lookup(0, 0, true), 1);
  assert.equal(lookup(1, 0, true), -1);
});

test("fallback indices are cached instead of rescanning gaps per hover", () => {
  let reads = 0;
  const values = new Proxy([1, null, null, null, 2], {
    get(target, key) {
      if (/^\d+$/.test(String(key))) reads++;
      return target[key];
    },
  });
  const lookup = createHoverPointLookup([[0, 1, 2, 3, 4], values], 1, 1, 2, 0);
  lookup(0, 2, true);
  reads = 0;
  lookup(0, 3, true);
  assert.ok(reads <= 2, `cached fallback read ${reads} value slots`);
});

// Run the complete production hook with browser/uPlot boundaries mocked.
const hookSource = readFileSync(new URL("../src/components/uplot_chart/hover.js", import.meta.url), "utf8");
const hookScript = new vm.Script(`(${hookSource}\n)`, { filename: "hover.js" });

// Inspect the generated rows as cells, so moving metadata back into a value cannot pass on matching text alone.
function tooltipRows(tip) {
  return Array.from(tip.innerHTML.matchAll(/<div class="kymo-tip-row" data-r="(\d+)">([\s\S]*?)<\/div>/g), match => ({
    series: Number(match[1]),
    cells: Array.from(match[2].matchAll(/<span class="kymo-tip-([^" ]+)[^"]*"(?: style="([^"]*)")?>([^<]*)<\/span>/g), cell => ({
      role: cell[1], style: cell[2] ?? "", text: cell[3],
    })),
  }));
}
function tooltipCell(tip, series, role) {
  const row = tooltipRows(tip).find(row => row.series === series);
  assert.ok(row, `tooltip has series ${series}`);
  const cell = row.cells.find(cell => cell.role === role);
  assert.ok(cell, `series ${series} has a ${role} cell`);
  return cell;
}

// create.js's column layout follows from which columns the chart has, for the two runs.
function fixture({ hasRaw = false, hasRange = false, nanCols = 0, ...overrides } = {}) {
  const rawStride = (hasRaw ? 1 : 0) + (hasRange ? 2 : 0), lineBase = 1 + 2 * rawStride, nanBase = lineBase + 2;
  let enabled = null;
  let markup = "";
  let builds = 0;
  const tip = {
    style: {}, classList: { toggle() {} }, offsetWidth: 100, offsetHeight: 50,
    get innerHTML() { return markup; },
    set innerHTML(value) { markup = value; builds++; },
  };
  const hotpt = { style: {} };
  const el = {
    id: "chart-fixture",
    closest() { return null; },
    getBoundingClientRect() { return { left: 0, right: 500, top: 0, bottom: 200 }; },
  };
  const window = {
    innerWidth: 1000, innerHeight: 800, __kymo_hoversrc: el.id,
    __kymo_setHl(run, name, chartId) { this.hot = { run, name, chartId }; },
    __kymo_retagRows() {},
  };
  const context = {
    document: { documentElement: { getAttribute(name) { return name === "data-kymo-show-nearest-point" ? enabled : null; } } },
    window, el, tip, hotpt, devicePixelRatio: 1, createHoverPointLookup,
    labels: ["dense", "sparse"], colors: ["#ff0000", "#0000ff"],
    runIds: ["dense-run", "sparse-run"], runNames: ["Dense run", "Resumed run"],
    hasRaw, hasRange, nanCols, rawStride, sampleStride: rawStride || 1, lineBase, nanBase, xrBase: nanBase + nanCols,
    // Only smoothed charts ship a raw column.
    isSmoothed: hasRaw, hasXr: false, markR: 3, markGap: 2, xnanC: [0, 0], readoutXShift: 0,
    fmtX: value => String(value), ...overrides,
  };
  const hook = hookScript.runInNewContext(context);
  const chart = {
    data: [[0, 10, 20], [100, 100, 100], [5, null, 8]],
    cursor: { idx: 1, left: 10, top: 5 },
    bbox: { left: 0, top: 0, width: 500, height: 200 },
    scales: { x: { min: 0, max: 500 }, y: { min: 0, max: 200 } },
    valToPos: value => value,
  };
  return {
    chart, tip, hotpt, window, context,
    run() { hook(chart); },
    enable(value = "true") { enabled = value; },
    get builds() { return builds; },
  };
}

test("nearest readouts do not change the highlighted run or marker", () => {
  const f = fixture();
  f.run();
  assert.ok(!f.tip.innerHTML.includes("sparse"));
  assert.equal(f.window.hot.run, "dense-run");
  assert.equal(f.window.hot.chartId, "chart-fixture", "chart hover scopes line highlighting to the hovered chart");
  f.enable();
  f.run();
  assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0");
  assert.equal(f.window.hot.run, "dense-run", "a borrowed point cannot steal highlight even when nearer to the pointer");
  assert.equal(f.window.hot.name, "Dense run");
  assert.equal(f.hotpt.style.left, "10px");
  assert.equal(f.hotpt.style.top, "100px");
  const builds = f.builds;
  f.run();
  assert.equal(f.builds, builds, "steady hover reuses tooltip markup");
  f.enable("false");
  f.run();
  assert.ok(!f.tip.innerHTML.includes("sparse"));
});

test("production source and synced readouts use the same fallback and annotation", () => {
  const f = fixture();
  f.enable();
  f.run();
  assert.deepEqual(tooltipRows(f.tip).map(row => row.cells.map(cell => cell.role)), [["name", "val", "x"], ["name", "val", "x"]]);
  assert.equal(tooltipCell(f.tip, 0, "val").text, "100.0");
  assert.equal(tooltipCell(f.tip, 0, "x").text, "", "exact-column rows reserve the metadata cell");
  assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0");
  assert.equal(tooltipRows(f.tip)[1].cells[0].style, "color:#0000ff", "source marker remains on the colored name");
  assert.equal(tooltipCell(f.tip, 1, "x").style, "", "metadata uses its muted CSS color");
  assert.match(f.tip.innerHTML, /grid-template-columns:minmax\(0,max-content\) max-content max-content/);
  delete f.window.hot;
  assert.equal(f.hotpt.style.display, "block");
  f.window.__kymo_hoversrc = "peer";
  f.run();
  assert.equal(f.hotpt.style.display, "none", "only the source has a hover dot");
  assert.deepEqual(tooltipRows(f.tip).map(row => row.cells.map(cell => cell.role)), [["val", "x"], ["val", "x"]]);
  assert.equal(tooltipCell(f.tip, 0, "x").text, "");
  assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0");
  assert.equal(tooltipRows(f.tip)[1].cells[0].style, "color:#0000ff", "synced marker remains on the colored value");
  assert.match(f.tip.innerHTML, /grid-template-columns:max-content max-content/);
  assert.ok(!f.tip.innerHTML.includes("kymo-tip-step"));
  assert.equal(f.window.hot, undefined, "synced charts do not choose highlight");
});

test("default-off and exact-only readouts omit the metadata column", () => {
  for (const source of [true, false]) for (const withRaw of [false, true]) {
    const f = fixture(withRaw ? { hasRaw: true } : {});
    if (withRaw) {
      f.chart.data = [[0, 10, 20], [90, 90, 90], [4, null, 7], [100, 100, 100], [5, null, 8]];
    }
    if (!source) f.window.__kymo_hoversrc = "peer";
    for (const enabled of [false, true]) {
      if (enabled) {
        f.enable();
        f.chart.cursor.idx = 0;
      }
      f.run();
      const rows = tooltipRows(f.tip);
      assert.equal(rows.length, enabled ? 2 : 1);
      for (const row of rows) assert.deepEqual(row.cells.map(cell => cell.role), source ? (withRaw ? ["name", "val", "raw"] : ["name", "val"]) : ["val"]);
      const columns = f.tip.innerHTML.match(/grid-template-columns:([^"]+)/)?.[1];
      assert.equal(columns, source ? (withRaw ? "minmax(0,max-content) max-content max-content" : "minmax(0,max-content) max-content") : "max-content");
      assert.ok(!f.tip.innerHTML.includes("kymo-tip-borrowed"), "a readout without a borrowed point is not classed for contextual help");
    }
  }
});

test("source and synced borrowed buckets show their real, unshifted x range", () => {
  for (const shift of [0, 1, 0.001]) {
    const f = fixture({ hasXr: true, readoutXShift: shift });
    f.enable();
    f.chart.data = [
      [5 + shift, 10 + shift, 20 + shift], [100, 100, 100], [5, null, 8],
      [2, 9, 18], [8, 11, 22],
    ];
    f.run();
    assert.match(f.tip.innerHTML, /kymo-tip-step">9–11<\/div>/);
    assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000");
    assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 2–8");
    assert.ok(f.tip.innerHTML.includes('class="kymo-tip-grid kymo-tip-borrowed"'), "a readout with a borrowed point is classed for contextual help");
    assert.equal(f.hotpt.style.left, `${10 + shift}px`, "marker stays at the hovered bucket center");
    f.window.__kymo_hoversrc = "peer";
    f.run();
    assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000");
    assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 2–8");
    assert.ok(!f.tip.innerHTML.includes("kymo-tip-step"));
  }
});

test("single-point headers and borrowed labels undo rendering shifts", () => {
  for (const shift of [1, 0.001]) {
    const f = fixture({ hasXr: true, readoutXShift: shift });
    f.enable();
    f.chart.data = [
      [shift, 10 + shift, 20 + shift], [100, 100, 100], [5, null, 8],
      [0, null, 20], [0, null, 20],
    ];
    f.run();
    assert.match(f.tip.innerHTML, /kymo-tip-step">10<\/div>/);
    assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000");
    assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0");
  }
});

test("setData invalidates both the point index and tooltip markup", () => {
  const f = fixture();
  f.enable();
  f.run();
  f.chart.data = [[0, 10, 20], [100, 100, 100], [null, null, 8]];
  f.run();
  assert.equal(tooltipCell(f.tip, 1, "val").text, "8.000");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 20");
  assert.equal(f.hotpt.style.left, "10px");
  assert.equal(f.window.hot.run, "dense-run");
});

test("fresh data clears empty results and remeasures tooltip content", () => {
  const f = fixture();
  f.window.innerWidth = 500;
  f.chart.cursor.left = 270;
  f.chart.valToPos = (value, axis) => axis === "x" ? value * 27 : value;
  f.tip.offsetWidth = 200;
  f.run();
  assert.equal(f.tip.style.left, "284px");
  const populatedBuilds = f.builds;

  f.chart.data = [[0, 10, 20], [100, null, 100], [5, null, 8]];
  f.run();
  assert.equal(f.tip.style.display, "none");
  assert.equal(f.window.hot.run, null);
  f.run();
  assert.equal(f.builds, populatedBuilds, "empty hover does not rebuild markup");

  f.chart.data = [[0, 10, 20], [100, 7, 100], [5, 9, 8]];
  f.tip.offsetWidth = 240;
  f.run();
  assert.equal(f.tip.style.display, "block");
  assert.equal(tooltipCell(f.tip, 0, "val").text, "7.000");
  assert.equal(tooltipCell(f.tip, 1, "val").text, "9.000");
  assert.equal(f.builds, populatedBuilds + 1);
  assert.equal(f.tip.style.left, "16px", "new content width changes the placement");
  f.run();
  assert.equal(f.builds, populatedBuilds + 1, "steady hover reuses the new markup");
});

test("one data snapshot still rebuilds for source role and viewport changes", () => {
  const f = fixture();
  f.enable();
  f.run();
  const data = f.chart.data;
  f.window.__kymo_hoversrc = "peer";
  f.run();
  assert.equal(f.builds, 2);
  assert.ok(!f.tip.innerHTML.includes("kymo-tip-name"));
  f.window.__kymo_hoversrc = f.context.el.id;
  f.run();
  assert.equal(f.builds, 3);
  assert.ok(f.tip.innerHTML.includes("kymo-tip-name"));
  f.window.innerWidth -= 100;
  f.run();
  assert.equal(f.builds, 4, "viewport width can change the name cap");
  f.run();
  assert.equal(f.builds, 4);
  assert.equal(f.chart.data, data, "only presentation inputs changed");
});

test("borrowed raw and envelope values come from the selected sample", () => {
  const f = fixture({ hasRaw: true, hasRange: true });
  f.enable();
  f.chart.data = [
    [0, 10, 20],
    [90, 90, 90], [80, 80, 80], [110, 110, 110],
    [4, null, 7], [3, null, 6], [6, null, 9],
    [100, 100, 100], [5, null, 8],
  ];
  f.run();
  assert.deepEqual(tooltipRows(f.tip).map(row => row.cells.map(cell => cell.role)), [["name", "val", "raw", "x"], ["name", "val", "raw", "x"]]);
  assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000");
  assert.equal(tooltipCell(f.tip, 1, "raw").text, "3.000–6.000");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0");
  // Contextual help labels the gray column by its first populated cell (kymo.css).
  assert.deepEqual(tooltipRows(f.tip).map(row => row.cells.find(cell => cell.role === "raw").text), ["80.00–110.0", "3.000–6.000"]);
  assert.equal(f.tip.innerHTML.split('class="kymo-tip-raw kymo-tip-range"').length, 2, "one cell is classed, the first that holds a range");
  assert.ok(f.tip.innerHTML.indexOf("kymo-tip-range") < f.tip.innerHTML.indexOf("3.000"), "the first row's");
  f.chart.data = f.chart.data.map(column => column.slice());
  f.chart.data[5][0] = f.chart.data[6][0] = 4;
  f.run();
  assert.equal(tooltipCell(f.tip, 1, "raw").text, "4.000");
});

test("borrowed smoothing evidence uses collapsed envelopes and raw-only columns", () => {
  const f = fixture({ hasRange: true, isSmoothed: true });
  f.enable();
  f.chart.data = [
    [0, 10, 20],
    [90, 90, 90], [90, 90, 90], [4, null, 7], [4, null, 7],
    [100, 100, 100], [5, null, 8],
  ];
  f.run();
  assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000");
  assert.equal(tooltipCell(f.tip, 1, "raw").text, "4.000");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0");
  assert.equal(f.tip.innerHTML.split('class="kymo-tip-raw kymo-tip-rawval"').length, 2, "the gray column's first cell holds a raw value");

  const raw = fixture({ hasRaw: true });
  raw.enable();
  raw.chart.data = [
    [0, 10, 20], [90, 90, 90], [4, null, 7], [100, 100, 100], [5, null, 8],
  ];
  raw.run();
  assert.equal(tooltipCell(raw.tip, 1, "val").text, "5.000");
  assert.equal(tooltipCell(raw.tip, 1, "raw").text, "4.000");
  assert.equal(tooltipCell(raw.tip, 1, "x").text, "@ 0");
});

test("samples without a smoothed value read as their raw range, and don't take the highlight", () => {
  // The bucket x ranges sit where markers would: the 3 there is an x, not a -∞ marker.
  const f = fixture({ hasRange: true, isSmoothed: true, hasXr: true });
  f.chart.data = [[1.5, 5.5], [2, 3], [4, 5], [5, 7], [6, 8], [3, 4], [null, 7], [0, 4], [3, 7]];
  for (const [nearest, top] of [["false", 0], ["true", 195]]) {
    f.chart.cursor = { idx: 0, left: 10, top };
    f.enable(nearest);
    f.run();
    assert.equal(tooltipCell(f.tip, 1, "val").text, "—");
    assert.equal(tooltipCell(f.tip, 1, "raw").text, "5.000–6.000", "its own bucket's, not the next one's");
    assert.equal(f.window.hot.run, "dense-run");
  }
});

test("a filtered bucket with only raw samples keeps its readout when the highlight clears", () => {
  // A deselected run supplied step 4. The cached axis keeps 4–7 centered at 5.5, before the remaining sample at 7.
  const f = fixture({ hasRange: true, isSmoothed: true, hasXr: true });
  f.chart.data = [[1.5, 5.5], [1, null], [3, null], [null, 0], [null, 0], [2, null], [null, null], [0, 4], [3, 7]];
  f.chart.cursor.idx = 0;
  f.run();
  assert.equal(f.window.hot.run, "dense-run");
  assert.equal(f.hotpt.style.display, "block");
  f.chart.cursor.idx = 1;
  f.run();
  const rows = () => tooltipRows(f.tip).map(row => row.cells.map(cell => cell.text));
  assert.equal(f.window.hot.run, null);
  assert.equal(f.hotpt.style.display, "none");
  assert.equal(f.tip.style.display, "block");
  assert.deepEqual(rows(), [["sparse", "—", "0.000"]]);
  f.window.__kymo_hoversrc = "peer";
  f.run();
  assert.equal(f.tip.style.display, "block");
  assert.deepEqual(rows(), [["—"]]);
});

test("a hovered gap borrows the nearest bucket with a value or a logged NaN, or a run's samples when it has neither", () => {
  // The sparse run's first two samples follow their bucket centers. The zero gets a log-y circle.
  const x = [0, 10, 20, 30, 40, 50], dense = [1, 1, 1, 1, 1, 1], gap = x.map(() => null);
  const f = fixture({ hasRange: true, isSmoothed: true, nanCols: 2 });
  f.chart.scales.y = { min: 1, max: 100, distr: 3 };
  const raw = [null, 0, null, 6, null, 7];
  const borrowed = (idx, line, marker) => {
    f.chart.data = [x, dense, dense, raw, raw, dense, line, gap, marker];
    f.chart.cursor.idx = idx;
    f.run();
    return ["val", "raw", "x"].map(role => tooltipCell(f.tip, 1, role).text);
  };
  f.enable();
  const valued = [null, null, null, null, null, 6.5], circle = [null, 5, null, null, null, null];
  for (const idx of [0, 2, 4]) assert.deepEqual(borrowed(idx, valued, circle), ["6.500", "7.000", "@ 50"], `from column ${idx}`);
  assert.deepEqual(borrowed(0, valued, [null, 5, null, 1, null, null]), ["NaN", "6.000", "@ 30"]);
  assert.deepEqual(borrowed(4, gap, circle), ["—", "6.000", "@ 30"]);
});

test("vertical moves update the highlight without looking up readout points again", () => {
  let lookups = 0, indexes = 0;
  const f = fixture({ createHoverPointLookup(...layout) {
    indexes++;
    const pointIndex = createHoverPointLookup(...layout);
    return (...args) => { lookups++; return pointIndex(...args); };
  } });
  f.enable();
  f.run();
  assert.equal(lookups, 2);
  f.chart.cursor.top = 150;
  f.run();
  assert.equal(lookups, 2);
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0", "the borrowed row stays");
  assert.equal(f.window.hot.run, "dense-run");

  f.chart.cursor.idx = 0;
  f.run();
  assert.equal(f.window.hot.run, "dense-run");
  f.chart.cursor.top = 5;
  f.run();
  assert.equal(lookups, 4);
  assert.equal(indexes, 1, "a new column keeps the data's point index");
  assert.equal(f.window.hot.run, "sparse-run");
  assert.equal(f.hotpt.style.top, "5px");
});

test("a finite sample shows beside the NaN that took its unsmoothed bucket", () => {
  const f = fixture({ hasRange: true, nanCols: 2 });
  const gap = [null, null, null], one = [null, 5, null];
  f.chart.data = [[0, 10, 20], [1, 2, 3], [1, 2, 3], one, one, [1, 2, 3], gap, gap, [null, 1, null]];
  f.run();
  assert.deepEqual([tooltipCell(f.tip, 1, "val").text, tooltipCell(f.tip, 1, "raw").text], ["NaN", "5.000"]);
  assert.equal(tooltipCell(f.tip, 0, "raw").text, "", "a bucket of one value needs no second copy of it");
});

test("a log-y circle on a raw zero without a smoothed value isn't a logged NaN", () => {
  const f = fixture({ hasRange: true, isSmoothed: true, nanCols: 2 });
  const zero = [null, 0], gap = [null, null];
  f.chart.scales.y = { min: 1, max: 100, distr: 3 };
  f.chart.data = [[31.5, 87], [1, 2], [3, 4], zero, zero, [2, 3], gap, gap, [null, 5]];
  f.chart.cursor.top = 195;
  f.run();
  assert.equal(tooltipCell(f.tip, 1, "val").text, "—");
  assert.equal(tooltipCell(f.tip, 1, "raw").text, "0.000");
  assert.equal(f.window.hot.run, "sparse-run", "the circle highlights its run");
  assert.equal(f.hotpt.style.display, "none", "the circle is its only mark");
});

test("borrowed NaN and Infinity stay readable and exact-column markers stay selectable", () => {
  for (const [kind, label] of [[1, "NaN"], [2, "+∞"], [3, "-∞"]]) {
    const f = fixture({ nanCols: 2 });
    f.enable();
    f.chart.data = [
      [0, 10, 20], [100, 100, 100], [null, null, null],
      [null, null, null], [kind, null, 1],
    ];
    f.chart.cursor.top = kind === 2 ? 5 : 195;
    f.run();
    assert.equal(tooltipCell(f.tip, 1, "val").text, label);
    assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0");
    assert.equal(f.window.hot.run, "dense-run", "a borrowed non-finite marker cannot steal highlight");
    assert.equal(f.hotpt.style.display, "block");
    f.window.__kymo_hoversrc = "peer";
    f.run();
    assert.equal(tooltipCell(f.tip, 1, "val").text, label);
    assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0");
    assert.equal(tooltipCell(f.tip, 0, "x").text, "");
    f.window.__kymo_hoversrc = f.context.el.id;
    f.chart.cursor.idx = 0;
    f.chart.cursor.left = 0;
    f.run();
    assert.equal(f.window.hot.run, "sparse-run", "an exact-column non-finite marker remains selectable");
    assert.equal(f.hotpt.style.display, "none", "non-finite sample uses its hollow marker");
  }
});

test("marker-only rows sort after every valued row, and a row out of series order keeps its own marker kind and count", () => {
  const f = fixture({ nanCols: 2, xnanC: [3, 0] });
  f.chart.data = [[0, 10, 20], [1, null, null], [9, -5, -5], [4, 2, null], [null, null, null]];
  f.run();
  assert.deepEqual(tooltipRows(f.tip).map(row => row.series), [1, 0]);
  assert.equal(tooltipCell(f.tip, 0, "val").text, "+∞");
  f.chart.cursor.idx = 0;
  f.run();
  assert.equal(tooltipCell(f.tip, 0, "val").text, "1.000 ×3");
});

test("a marker beside a finite value (a duplicate-x non-finite sample, a log-y border circle) reads as the value", () => {
  const f = fixture({ nanCols: 2 });
  f.chart.data = [[0, 10, 20], [5, 2, 8], [-7, 0, 3], [null, 1, null], [null, 5, null]];
  for (const src of [f.context.el.id, "peer"]) {
    f.window.__kymo_hoversrc = src;
    f.run();
    assert.deepEqual([tooltipCell(f.tip, 0, "val").text, tooltipCell(f.tip, 1, "val").text], ["2.000", "0.000"]);
  }
});

test("on log y a value below the scale is measured at its slot's marker, and a tie keeps the earlier run", () => {
  // A stub of uPlot's 1..100 log scale over a 200 px plot: a value <= 0 maps a decade below the plot; the bottom marker sits at 195, the top one at 5.
  const f = fixture({ nanCols: 2 });
  f.chart.scales.y = { min: 1, max: 100, distr: 3 };
  f.chart.valToPos = value => (value > 0 ? 200 * (1 - Math.log10(value) / 2) : 300);
  const hot = (dense, sparse, denseMark, sparseMark, top, g = f) => {
    g.chart.data = [[0, 10, 20], ...[dense, sparse, denseMark, sparseMark].map(v => [v, v, v])];
    g.chart.cursor.top = top;
    g.run();
    return g.window.hot.run;
  };
  for (const k of [5, 1, 3, 4]) assert.equal(hot(1.12, 0, null, k, 195), "sparse-run", `the cursor on a clipped run's circle (kind ${k}) highlights that run`);
  assert.equal(f.hotpt.style.display, "none", "the circle is its mark");
  assert.equal(hot(0.5, 1.12, 5, null, 195), "dense-run", "a bucket mean above 0 but below the scale is measured at its clipped minimum's circle");
  assert.equal(hot(-7, 89, 2, null, 5), "dense-run", "a clipped value beside a logged +inf is measured at the top circle");
  assert.equal(hot(-7, 50, 2, null, 199), "sparse-run", "and has no bottom target");
  assert.equal(hot(-0.4, 1.12, null, null, 195), "sparse-run", "a clipped value without a circle (a smoothing undershoot) is measured where uPlot puts it");
  // Without marker columns the x-range columns follow the values, so nothing there is a marker.
  const bare = fixture({ hasXr: true });
  Object.assign(bare.chart, { scales: f.chart.scales, valToPos: f.chart.valToPos });
  assert.equal(hot(-0.4, 1.12, 9, 11, 195, bare), "sparse-run", "and so on a chart without marker columns");
  // At device pixel ratio 2 the plot is 400 device px tall and the bottom marker still sits at 195 CSS px.
  const hi = fixture({ nanCols: 2, devicePixelRatio: 2 });
  Object.assign(hi.chart, { scales: f.chart.scales, valToPos: f.chart.valToPos, bbox: { left: 0, top: 0, width: 1000, height: 400 } });
  assert.equal(hot(1.12, 0, null, 5, 195, hi), "sparse-run", "at device pixel ratio 2 too");
  assert.equal(hot(3, 1.12, 5, null, 195), "sparse-run", "a value in range is measured where uPlot puts it, even beside a circle");
  assert.equal(hot(1, 1.02, 5, null, 200), "dense-run", "a value at the scale's minimum is in range");
  assert.equal(f.hotpt.style.display, "block", "and has its dot");
  for (const [dense, sparse, denseMark, sparseMark] of [[-7, null, 5, 1], [null, -7, 1, 5], [-7, 0, 5, 5], [1.12, 1.12, null, null]]) {
    assert.equal(hot(dense, sparse, denseMark, sparseMark, 195), "dense-run", `a tie keeps the earlier run: ${dense}/${sparse} with markers ${denseMark}/${sparseMark}`);
  }
  f.chart.scales.y = { min: 0, max: 200, distr: 1 };
  f.chart.valToPos = value => 200 - value;
  assert.equal(hot(-7, 2, 1, null, 195), "sparse-run", "linear y measures every value where uPlot puts it");
  assert.equal(hot(3, 3, null, null, 197), "dense-run", "and a linear tie keeps the earlier run too");
});

test("kind-4 counts and log-time rendering shifts use the selected index", () => {
  const f = fixture({ nanCols: 2, xnanC: [0, 2], readoutXShift: 0.001 });
  f.enable();
  f.chart.data = [
    [0.001, 10.001, 20.001], [100, 100, 100], [5, null, 8],
    [null, null, null], [4, null, null],
  ];
  f.run();
  assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000 ×2");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0");
  f.chart.data = [
    [0.001, 10.001, 20.001], [100, 100, 100], [5, null, 8],
    [null, null, null], [4, 1, null],
  ];
  f.run();
  assert.equal(tooltipCell(f.tip, 1, "val").text, "NaN", "the count belongs to the run's kind-4 point alone");
});

test("a kind-4 marker reads as no plottable x only without an anchor sample", () => {
  // A run with no plottable x has only its column-0 marker; nearest-point readouts borrow it.
  const f = fixture({ nanCols: 2, xnanC: [0, 3] });
  f.enable();
  f.chart.data = [
    [0, 10, 20], [100, 100, 100], [null, null, null],
    [null, null, null], [4, null, null],
  ];
  f.run();
  assert.equal(tooltipCell(f.tip, 1, "val").text, "no plottable x ×3");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0");
  // The anchor's samples can precede the run's first smoothed value.
  const early = fixture({ hasRange: true, isSmoothed: true, nanCols: 2, xnanC: [0, 3] });
  early.chart.data = [[1006, 1022], [1, 1], [1, 1], [5, null], [6, null], [1, 1], [null, null], [null, null], [4, null]];
  early.chart.cursor.idx = 0;
  early.run();
  assert.equal(tooltipCell(early.tip, 1, "val").text, "— ×3");
  assert.equal(tooltipCell(early.tip, 1, "raw").text, "5.000–6.000");
});

test("log charts borrow by data-x while highlighting the hovered column", () => {
  const f = fixture();
  f.enable();
  f.chart.data = [[1, 100, 1000], [100, 100, 100], [5, null, 8]];
  f.chart.cursor.left = 200;
  f.chart.valToPos = (value, axis) => axis === "x" ? Math.log10(value) * 100 : value;
  f.run();
  assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 1");
  assert.equal(f.window.hot.run, "dense-run");
  assert.equal(f.hotpt.style.left, "200px");
});

test("an empty hovered column keeps borrowed readouts without a highlight or marker", () => {
  const f = fixture();
  f.enable();
  f.chart.data = [[-100, 10, 20], [null, null, null], [5, null, null]];
  f.run();
  assert.equal(tooltipCell(f.tip, 1, "val").text, "5.000");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ -100");
  assert.equal(f.window.hot.run, null, "readouts alone do not create a hover target in an empty column");
  assert.equal(f.hotpt.style.display, "none");
});

test("exact-column values outside the plot stay readable without painting into axes", () => {
  const f = fixture();
  f.run();
  assert.equal(f.hotpt.style.display, "block");
  f.chart.data = [[0, 10, 20], [100, 500, 100], [5, null, 8]];
  f.run();
  assert.equal(f.window.hot.run, "dense-run");
  assert.equal(tooltipCell(f.tip, 0, "val").text, "500.0");
  assert.equal(f.hotpt.style.display, "none");
});

test("the hot dot shows on a sample exactly at the plot's edge even when bbox rounds below it", () => {
  const f = fixture();
  f.chart.scales = { x: { min: 0, max: 20 }, y: { min: 0, max: 200 } };
  f.chart.bbox = { left: 0, top: 0, width: 19.75, height: 200 };
  f.chart.cursor = { idx: 2, left: 20, top: 100 };
  f.run();
  assert.equal(f.window.hot.run, "dense-run");
  assert.equal(f.hotpt.style.display, "block");
});

test("while a run is kept, only its series compete for the dot, at the hovered column only", () => {
  const f = fixture();
  // highlight.js's matches takes the run and its name, the name for same-name grouping.
  f.window.__kymo_keptMatch = (run, name) => run === "sparse-run" && name === "Resumed run";
  f.chart.cursor.idx = 0;
  f.chart.cursor.top = 100;
  f.run();
  assert.equal(f.hotpt.style.display, "block");
  assert.equal(f.hotpt.style.top, "5px", "the kept run's point, though the other run's is nearer");
  f.enable();
  f.chart.cursor.idx = 1;
  f.run();
  assert.equal(f.hotpt.style.display, "none", "a borrowed point never takes the dot");
  assert.equal(tooltipCell(f.tip, 1, "x").text, "@ 0", "the readout still shows it");
  f.window.__kymo_keptMatch = () => false;
  f.chart.cursor.idx = 0;
  f.run();
  assert.equal(f.hotpt.style.display, "none", "no dot on a chart without the kept run");
  f.window.__kymo_keptMatch = null;
  f.run();
  assert.equal(f.hotpt.style.top, "100px", "with nothing kept the nearest run takes it");
});

console.log(`chart hover: ${passed} checks passed`);
