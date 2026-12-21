#!/usr/bin/env node

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createContext, Script } from "node:vm";

const highlightScript = new Script(readFileSync(new URL("../src/components/uplot_chart/highlight.js", import.meta.url), "utf8"), { filename: "highlight.js" });

let passed = 0;
function test(name, run) {
  run();
  console.log(`ok ${++passed} - ${name}`);
}

function row(dataset) {
  const classes = new Set();
  return {
    dataset,
    getAttribute: (name) => name === "data-run-name" ? dataset.name : null,
    classList: {
      add: (name) => classes.add(name),
      remove: (name) => classes.delete(name),
      contains: (name) => classes.has(name),
      toggle(name, on) {
        if (on) classes.add(name);
        else classes.delete(name);
      },
    },
  };
}

function fixture(setting, initialSidebar = []) {
  let pending, sidebar, sidebarBody;
  const attributes = new Map();
  const work = { frames: 0, sidebarQueries: 0, tipQueries: 0 };
  if (setting !== undefined) attributes.set("data-kymo-highlight-same-name", setting);
  function setSidebar(rows) {
    sidebar = rows;
    sidebarBody = rows === null ? null : {
      querySelectorAll(selector) {
        work.sidebarQueries++;
        if (selector === ".sidebar-run-hl") {
          return rows.filter((node) => node.classList.contains("sidebar-run-hl"));
        }
        const match = /^\.sidebar-run\[data-run-(id|name)="([^"]*)"\]$/.exec(selector);
        assert.ok(match, `unexpected selector ${selector}`);
        const value = match[2].replace(/\\([0-9a-f]+) /g, (_, hex) => String.fromCodePoint(Number.parseInt(hex, 16)));
        return rows.filter((node) => node.dataset[match[1]] === value);
      },
      querySelector(selector) {
        return this.querySelectorAll(selector)[0] ?? null;
      },
    };
  }
  setSidebar(initialSidebar);
  const document = {
    documentElement: { getAttribute: (name) => attributes.get(name) ?? null },
    querySelector(selector) {
      work.sidebarQueries++;
      assert.equal(selector, ".sidebar-body");
      return sidebarBody;
    },
  };
  // Hex-escape every code point to exercise selector escaping for arbitrary names.
  const window = { __kymo_charts: {}, CSS: { escape: (value) => Array.from(value, (char) => `\\${char.codePointAt(0).toString(16)} `).join("") } };
  const requestAnimationFrame = (callback) => {
    assert.equal(pending, undefined, "highlight frames must coalesce");
    work.frames++;
    pending = callback;
    // Frame IDs may be zero, so coalescing must not depend on their truthiness.
    return work.frames - 1;
  };
  const context = createContext({ window, document, requestAnimationFrame });
  const browserLoad = () => highlightScript.runInContext(context);
  browserLoad();
  return {
    window,
    get sidebar() { return sidebar; },
    setSidebar,
    attributes,
    work,
    browserLoad,
    flush() {
      const callback = pending;
      pending = undefined;
      callback?.();
    },
    chart(name, runs, names, { rawStride = 0, colors = [], labels = [] } = {}) {
      const rows = runs.map((_, index) => row({ r: `${index}` }));
      const chart = {
        __kymo_hl: { runs, names, rs: rawStride },
        __kymo_hleff: "",
        __kymo_tip: {
          style: { display: "block" },
          querySelectorAll() {
            work.tipQueries++;
            return rows;
          },
        },
        series: Array.from({ length: 1 + runs.length * (rawStride + 1) }, () => ({ alpha: 1, _focus: false })),
        redraws: 0,
        redraw(rebuildPaths) {
          assert.equal(rebuildPaths, false, "highlight must reuse chart paths");
          this.redraws++;
        },
        rows,
      };
      for (let i = 0; i < runs.length; i++) {
        chart.series[1 + runs.length * rawStride + i].stroke = colors[i];
        chart.series[1 + runs.length * rawStride + i].label = labels[i];
      }
      window.__kymo_charts[name] = chart;
      // create.js's calls for a new chart.
      if (window.__kymo_hlrun) window.__kymo_refreshHl(chart);
      window.__kymo_applyHl(chart);
      return chart;
    },
  };
}

function assertHighlight(chart, focused, active = true, hot = active ? focused : []) {
  const { runs, rs } = chart.__kymo_hl;
  const n = runs.length;
  const lineBase = 1 + n * rs;
  for (let i = 0; i < n; i++) {
    const alpha = !active || focused.includes(i) ? 1 : 0.25;
    const focus = active && focused.includes(i);
    for (const column of [...Array.from({ length: rs }, (_, k) => 1 + i * rs + k), lineBase + i]) {
      assert.equal(chart.series[column].alpha, alpha, `series ${column} alpha`);
      assert.equal(chart.series[column]._focus, focus, `series ${column} focus`);
    }
    assert.equal(chart.rows[i].classList.contains("kymo-tip-row-hot"), hot.includes(i), `run ${i} tooltip`);
  }
}

test("browser startup installs highlighting before charts exist and preserves the installed helper", () => {
  const f = fixture("true");
  f.sidebar.push(row({ id: "a", name: "resume" }), row({ id: "b", name: "resume" }));
  f.window.__kymo_setHl("a", "resume");
  const setHighlight = f.window.__kymo_setHl;
  f.browserLoad();
  assert.equal(f.window.__kymo_setHl, setHighlight);
  f.window.__kymo_setHl("b", "resume");
  assert.equal(f.work.frames, 1);
  f.flush();
  assert.ok(f.sidebar.every((node) => node.classList.contains("sidebar-run-hl")));
  const chart = f.chart("first", ["b", "c"], ["resume", "other"]);
  assertHighlight(chart, [0]);
});

test("missing, remounted and replaced sidebar roots preserve live names without touching detached rows", () => {
  const f = fixture("true", null);
  const peer = f.chart("peer", ["b", "c"], ["old", "new"]);
  f.window.__kymo_setHl("a", "old");
  f.flush();
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(peer, [0]);

  // Registering the chart resolves the name from it (create.js's refresh).
  const source = f.chart("source", ["a"], ["new"]);
  f.flush();
  assertHighlight(source, [0]);
  assertHighlight(peer, [1]);
  delete f.window.__kymo_charts.source;

  const detached = [row({ id: "a", name: "new" }), row({ id: "c", name: "new" })];
  f.setSidebar(detached);
  f.window.__kymo_refreshHl();
  f.flush();
  assert.ok(detached.every((node) => node.classList.contains("sidebar-run-hl")));
  f.setSidebar(null);
  detached[0].dataset.name = "stale";
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(peer, [1]);
  f.window.__kymo_setHl(null);
  f.flush();
  assertHighlight(peer, [], false);
  assert.ok(detached.every((node) => node.classList.contains("sidebar-run-hl")));

  const remounted = [row({ id: "a", name: "old" }), row({ id: "b", name: "old" }), row({ id: "c", name: "new" })];
  f.setSidebar(remounted);
  f.window.__kymo_setHl("a", "old");
  f.flush();
  assertHighlight(peer, [0]);
  assert.deepEqual(remounted.map((node) => node.classList.contains("sidebar-run-hl")), [true, true, false]);

  f.setSidebar([row({ id: "a", name: "new" }), row({ id: "b", name: "old" }), row({ id: "c", name: "new" })]);
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(peer, [1]);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, false, true]);
  assert.deepEqual(remounted.map((node) => node.classList.contains("sidebar-run-hl")), [true, true, false]);
  f.window.__kymo_setHl(null);
  f.flush();
  assert.ok(f.sidebar.every((node) => !node.classList.contains("sidebar-run-hl")));
  assert.ok(detached.every((node) => node.classList.contains("sidebar-run-hl")));
});

test("missing and false preferences preserve single-run highlight, including tagged series", () => {
  for (const setting of [undefined, "false"]) {
    const f = fixture(setting);
    const chart = f.chart("one", ["a", "a", "b"], ["resume", "resume", "resume"], { rawStride: 3 });
    const peer = f.chart("peer", ["b"], ["resume"]);
    f.window.__kymo_setHl("a", "resume");
    f.flush();
    assertHighlight(chart, [0, 1]);
    assertHighlight(peer, []);
    f.window.__kymo_setHl(null);
    f.flush();
    assertHighlight(chart, [], false);
    assertHighlight(peer, [], false);
  }
});

test("name groups span peers without the hovered run and include every raw, envelope, line and tooltip column", () => {
  const f = fixture("true");
  const chart = f.chart("one", ["a", "b", "b", "c"], ["resume", "resume", "resume", "other"], { rawStride: 3 });
  const peer = f.chart("peer", ["b", "c"], ["resume", "other"]);
  f.window.__kymo_setHl("a", "resume");
  f.flush();
  assertHighlight(chart, [0, 1, 2]);
  assertHighlight(peer, [0]);
});

test("equal raw names group across different colors and labels, while equal colors never group different names", () => {
  const f = fixture("true");
  const chart = f.chart("one", ["a", "b", "c"], ["resume", "resume", "different"], {
    colors: ["#abcdef", "#123456", "#abcdef"],
    labels: ["resume #1 / train", "resume #2 / validation", "different #3 / train"],
  });
  f.window.__kymo_setHl("a", "resume");
  f.flush();
  assertHighlight(chart, [0, 1]);
});

test("names match exactly, including case and whitespace", () => {
  const f = fixture("true");
  const chart = f.chart("one", ["a", "b", "c", "d"], ["Resume", "resume", "Resume ", "Resume"]);
  f.window.__kymo_setHl("a", "Resume");
  f.flush();
  assertHighlight(chart, [0, 3]);
});

test("empty names are real groups and unknown names retain single-run highlighting", () => {
  const f = fixture("true");
  const chart = f.chart("one", ["a", "b", "c", "d"], ["", "", null, null]);
  f.sidebar.push(row({ id: "a", name: "" }), row({ id: "b", name: "" }), row({ id: "c", name: null }));
  f.window.__kymo_setHl("a", "");
  f.flush();
  assertHighlight(chart, [0, 1]);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, true, false]);
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(chart, [0, 1]);
  f.window.__kymo_setHl("c", null);
  f.flush();
  assertHighlight(chart, [2]);
});

test("quotes, backslashes, newlines and Unicode in raw names remain exact across sidebar and chart matching", () => {
  const f = fixture("true");
  const name = 'resume "quoted"\\path\n🚀';
  const rid = 'source"\\\n';
  const chart = f.chart("one", [rid, "b", "c"], [name, name, name.replace("\n", " ")]);
  f.sidebar.push(row({ id: rid, name }), row({ id: "b", name }), row({ id: "c", name: "other" }));
  f.window.__kymo_setHl(rid, name);
  f.flush();
  assertHighlight(chart, [0, 1]);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, true, false]);
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(chart, [0, 1]);
});

test("sidebar hover carries a hidden run's name and stamps all visible matching rows", () => {
  const f = fixture("true");
  f.sidebar.push(row({ id: "a", name: "resume" }), row({ id: "b", name: "resume" }), row({ id: "c", name: "other" }));
  const peer = f.chart("peer", ["b", "c"], ["resume", "other"]);
  f.window.__kymo_setHl("hidden-source", "resume");
  f.flush();
  assertHighlight(peer, [0]);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, true, false]);
  f.sidebar.splice(0, 2, row({ id: "newly-visible", name: "resume" }));
  f.window.__kymo_refreshHl();
  f.flush();
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, false]);
});

test("same-group member switches retain the latest raw ID without chart or sidebar work", () => {
  const f = fixture("true");
  const chart = f.chart("one", ["a", "b"], ["resume", "resume"]);
  const absent = f.chart("absent", ["c"], ["other"]);
  f.sidebar.push(row({ id: "a", name: "resume" }), row({ id: "b", name: "resume" }));
  f.window.__kymo_setHl("a", "resume");
  f.flush();
  const work = { ...f.work };
  f.window.__kymo_setHl("b", "resume");
  f.flush();
  assert.equal(f.window.__kymo_hlrun, "b");
  assert.deepEqual(f.work, work);
  assert.equal(chart.redraws, 1);
  assert.equal(absent.redraws, 1);
  f.attributes.set("data-kymo-highlight-same-name", "false");
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(chart, [1]);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [false, true]);
});

test("switching absent groups reuses existing canvas pixels", () => {
  const f = fixture("true");
  const chart = f.chart("one", ["a", "b"], ["resume", "resume"]);
  const absent = f.chart("absent", ["c"], ["other"]);
  f.window.__kymo_setHl("a", "resume");
  f.flush();
  f.window.__kymo_setHl("d", "unplotted");
  f.flush();
  assert.equal(absent.redraws, 1);
  assertHighlight(chart, []);
});

test("unchanged refresh restamps replaced sidebar rows without chart work", () => {
  for (const setting of [undefined, "false", "true"]) {
    const f = fixture(setting);
    const chart = f.chart("one", ["a", "b"], ["resume", "resume"]);
    f.sidebar.push(row({ id: "a", name: "resume" }));
    f.window.__kymo_setHl("a", "resume");
    f.flush();
    f.sidebar.splice(0, 1, row({ id: "a", name: "resume" }));
    const work = { ...f.work };
    f.window.__kymo_refreshHl();
    f.flush();
    assert.equal(f.sidebar[0].classList.contains("sidebar-run-hl"), true);
    assert.ok(f.work.sidebarQueries > work.sidebarQueries);
    assert.equal(f.work.frames, work.frames);
    assert.equal(f.work.tipQueries, work.tipQueries);
    assert.equal(chart.redraws, 1);
    assertHighlight(chart, setting === "true" ? [0, 1] : [0]);
  }
});

test("renaming the same raw selection with grouping off retains the name without chart work", () => {
  const f = fixture("false");
  const chart = f.chart("peer", ["b", "c"], ["new", "old"]);
  f.window.__kymo_setHl("hidden", "old");
  f.flush();
  const work = { ...f.work };
  f.window.__kymo_setHl("hidden", "new");
  f.flush();
  assert.deepEqual(f.work, work);
  f.attributes.set("data-kymo-highlight-same-name", "true");
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(chart, [0]);
});

test("resolving a previously unknown name refreshes the active group", () => {
  const f = fixture("true");
  const chart = f.chart("one", ["a", "b"], [null, "resume"]);
  f.window.__kymo_setHl("a");
  f.flush();
  assertHighlight(chart, [0]);
  chart.__kymo_hl.names[0] = "resume";
  // No fresh chart and no row: the name comes from the mounted charts.
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(chart, [0, 1]);
});

test("changing the global setting reapplies the hovered run immediately without rebuilding charts", () => {
  const f = fixture();
  const chart = f.chart("one", ["a", "b"], ["resume", "resume"]);
  f.window.__kymo_setHl("a", "resume");
  f.flush();
  assertHighlight(chart, [0]);
  f.attributes.set("data-kymo-highlight-same-name", "true");
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(chart, [0, 1]);
  f.attributes.set("data-kymo-highlight-same-name", "false");
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(chart, [0]);
});

test("a rebuilt chart adopts the current name group", () => {
  const f = fixture("true");
  f.window.__kymo_setHl("a", "resume");
  f.flush();
  const chart = f.chart("replacement", ["b", "c"], ["resume", "other"], { rawStride: 2 });
  assertHighlight(chart, [0]);
});

test("a live sidebar name change refreshes group membership, including Trash rows", () => {
  const f = fixture("true");
  const source = row({ id: "a", name: "resume" });
  const trash = row({ id: "b", name: "other" });
  f.sidebar.push(source, trash);
  const chart = f.chart("one", ["b", "c"], ["other", "resume"]);
  f.window.__kymo_setHl("a", "resume");
  f.flush();
  assertHighlight(chart, [1]);
  source.dataset.name = "other";
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(chart, [0]);
  assert.equal(source.classList.contains("sidebar-run-hl"), true);
  assert.equal(trash.classList.contains("sidebar-run-hl"), true);
});

test("chart highlights mirror into every matching sidebar row, including Trash with grouping off and on", () => {
  for (const setting of [undefined, "false", "true"]) {
    const f = fixture(setting);
    const chart = f.chart("one", ["a", "b", "c"], ["resume", "resume", "other"]);
    f.sidebar.push(row({ id: "a", name: "resume" }), row({ id: "a", name: "resume" }), row({ id: "b", name: "resume" }), row({ id: "c", name: "other" }));
    f.window.__kymo_setHl("a", "resume");
    f.flush();
    assertHighlight(chart, setting === "true" ? [0, 1] : [0]);
    assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, true, setting === "true", false]);
    f.window.__kymo_setHl(null);
    f.flush();
    assert.ok(f.sidebar.every((node) => !node.classList.contains("sidebar-run-hl")));
  }
});

test("a freshly registered source chart refreshes the name even when the sidebar source is filtered out", () => {
  const f = fixture("true");
  const source = f.chart("source", ["a"], ["resume"]);
  const peer = f.chart("peer", ["b", "c"], ["other", "resume"]);
  f.window.__kymo_setHl("a", "resume");
  f.flush();
  assertHighlight(peer, [1]);
  source.__kymo_hl.names = ["other"];
  f.window.__kymo_refreshHl(source);
  f.flush();
  assertHighlight(source, [0]);
  assertHighlight(peer, [0]);
});

test("coalesced A to B to A flips retag a tooltip rebuilt during the intermediate highlight", () => {
  const f = fixture("false");
  const chart = f.chart("one", ["a", "b"], ["resume", "other"]);
  f.window.__kymo_setHl("a", "resume");
  f.window.__kymo_setHl("b", "other");
  f.window.__kymo_setHl("a", "resume");
  assert.equal(f.work.frames, 1);
  f.flush();
  f.window.__kymo_setHl("b", "other");
  f.window.__kymo_retagRows(chart.__kymo_tip, chart.__kymo_hl.runs, chart.__kymo_hl.names);
  assert.equal(chart.rows[1].classList.contains("kymo-tip-row-hot"), true);
  f.window.__kymo_setHl("a", "resume");
  f.flush();
  assert.equal(chart.redraws, 1);
  assertHighlight(chart, [0]);
});

test("chart hover dims and lifts only in the hovered chart, repainting only charts it enters or leaves, while tooltip and sidebar rows follow the run everywhere", () => {
  const f = fixture("false");
  f.sidebar.push(row({ id: "a", name: "x" }), row({ id: "b", name: "y" }));
  const charts = ["one", "two", "three"].map((name) => f.chart(name, ["a", "b"], ["x", "y"]));
  const [one, two] = charts;
  const redraws = () => charts.map((chart) => chart.redraws);
  f.window.__kymo_setHl("a", "x", "one");
  f.flush();
  f.window.__kymo_setHl("b", "y", "one");
  f.flush();
  assert.deepEqual(redraws(), [2, 0, 0]);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [false, true]);
  f.window.__kymo_setHl("b", "y", "two");
  f.flush();
  assert.deepEqual(redraws(), [3, 1, 0]);
  assertHighlight(one, [], false, [1]);
  assertHighlight(two, [1]);
  f.window.__kymo_setHl(null);
  f.flush();
  assert.deepEqual(redraws(), [3, 2, 0]);
  assertHighlight(two, [], false);
});

test("sidebar hover lifts lines in every chart, including after a scoped chart hover", () => {
  const f = fixture("true");
  const one = f.chart("one", ["a", "b"], ["x", "y"]);
  const two = f.chart("two", ["c", "b"], ["x", "y"]);
  f.window.__kymo_setHl("a", "x", "one");
  f.flush();
  assertHighlight(two, [], false, [0]);
  f.window.__kymo_setHl("a", "x");
  f.flush();
  assertHighlight(one, [0]);
  assertHighlight(two, [0]);
});

test("sidebar re-renders and setting flips during a chart hover keep dimming and lifting in the hovered chart", () => {
  const f = fixture("false");
  const one = f.chart("one", ["a", "b", "c"], ["x", "x", "y"]);
  const peer = f.chart("peer", ["a", "c"], ["x", "y"]);
  f.window.__kymo_setHl("a", "x", "one");
  f.flush();
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(one, [0]);
  assertHighlight(peer, [], false, [0]);
  f.attributes.set("data-kymo-highlight-same-name", "true");
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(one, [0, 1]);
  assertHighlight(peer, [], false, [0]);
  assert.equal(peer.redraws, 0);
});

test("a kept run ignores sidebar and chart hover, their clears included, and lifts it on every chart", () => {
  const f = fixture("false");
  f.sidebar.push(row({ id: "a", name: "x" }), row({ id: "b", name: "y" }));
  const one = f.chart("one", ["a", "b"], ["x", "y"]);
  const two = f.chart("two", ["b", "a"], ["y", "x"]);
  f.window.__kymo_setHl("b", "y", "one");
  f.flush();
  assert.equal(f.window.__kymo_keptMatch, null, "hover.js sees nothing kept");
  f.window.__kymo_keepHl("a", "x");
  f.flush();
  assertHighlight(one, [0]);
  assertHighlight(two, [1]);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, false]);
  assert.equal(f.window.__kymo_keptMatch("a", "x"), true);
  assert.equal(f.window.__kymo_keptMatch("b", "y"), false);
  const frames = f.work.frames, redraws = [one.redraws, two.redraws];
  for (const args of [["b", "y"], ["b", "y", "two"], [null], [null, null, "one"]]) f.window.__kymo_setHl(...args);
  assert.equal(f.work.frames, frames, "hover schedules no repaint while a run is kept");
  assertHighlight(one, [0]);
  assertHighlight(two, [1]);
  assert.deepEqual([one.redraws, two.redraws], redraws);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, false]);
  // A readout hover.js rebuilds, retagged, marks the kept run.
  for (const node of two.rows) node.classList.remove("kymo-tip-row-hot");
  f.window.__kymo_retagRows(two.__kymo_tip, two.__kymo_hl.runs, two.__kymo_hl.names);
  assert.deepEqual(two.rows.map((node) => node.classList.contains("kymo-tip-row-hot")), [false, true], "readouts mark the kept run");
});

test("a chart without the kept run is undimmed, even when keeping the hovered run changes no selection", () => {
  const f = fixture("false");
  const has = f.chart("has", ["a", "b"], ["x", "y"]);
  const lacks = f.chart("lacks", ["b", "c"], ["y", "z"]);
  f.window.__kymo_setHl("a", "x");
  f.flush();
  assertHighlight(lacks, []);
  const redraws = has.redraws;
  f.window.__kymo_keepHl("a", "x");
  f.flush();
  assertHighlight(has, [0]);
  assertHighlight(lacks, [], false);
  assert.equal(has.redraws, redraws, "a chart whose look is unchanged keeps its pixels");
  const fresh = f.chart("fresh", ["c"], ["z"]);
  assertHighlight(fresh, [], false);
  assert.equal(fresh.redraws, 0);
  f.window.__kymo_keepHl(null);
  f.window.__kymo_setHl("a", "x");
  f.flush();
  assertHighlight(lacks, []);
});

test("a release with no chart under the pointer leaves nothing highlighted, a kept run or a hover alike, until the next hover", () => {
  for (const keep of [false, true]) {
    const f = fixture("false");
    f.sidebar.push(row({ id: "a", name: "x" }), row({ id: "b", name: "y" }));
    const chart = f.chart("one", ["a", "b"], ["x", "y"]);
    f.window.__kymo_setHl("b", "y");
    if (keep) f.window.__kymo_keepHl("a", "x");
    f.flush();
    f.window.__kymo_keepHl(null);
    f.flush();
    assertHighlight(chart, [], false);
    assert.ok(f.sidebar.every((node) => !node.classList.contains("sidebar-run-hl")));
    assert.equal(f.window.__kymo_keptMatch, null);
    assert.equal(f.window.__kymo_hlrun, null);
    f.window.__kymo_setHl("b", "y");
    f.flush();
    assertHighlight(chart, [1]);
  }
});

test("a kept run moves on another keep, groups by its name, and takes renames from keepHl alone", () => {
  const f = fixture("true");
  f.sidebar.push(row({ id: "a", name: "resume" }), row({ id: "b", name: "resume" }), row({ id: "c", name: "other" }));
  const chart = f.chart("one", ["a", "b", "c"], ["resume", "resume", "other"]);
  f.window.__kymo_keepHl("a", "resume");
  f.flush();
  assertHighlight(chart, [0, 1]);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, true, false]);
  f.window.__kymo_keepHl("c", "other");
  f.flush();
  assertHighlight(chart, [2]);
  // Charts and rows can still carry the old name; refreshes keep the one keepHl gave.
  f.window.__kymo_keepHl("c", "renamed");
  f.flush();
  // A sidebar re-render's refresh, the row still carrying the old name.
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(chart, [], false);
  const renamed = f.chart("renamed", ["c"], ["renamed"]);
  assertHighlight(renamed, [0]);
  f.attributes.set("data-kymo-highlight-same-name", "false");
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(chart, [2]);
});

test("while a run is kept, a new chart takes it with no sidebar work, and the same-name setting widens and narrows it on a chart with only a namesake", () => {
  const f = fixture("false");
  f.sidebar.push(row({ id: "a", name: "x" }), row({ id: "b", name: "x" }));
  f.chart("has", ["a", "c"], ["x", "z"]);
  f.window.__kymo_keepHl("a", "x");
  f.flush();
  const queries = f.work.sidebarQueries;
  const peer = f.chart("peer", ["b", "c"], ["x", "z"]);
  assert.equal(f.work.sidebarQueries, queries, "a new chart leaves the run list alone");
  assertHighlight(peer, [], false);
  f.attributes.set("data-kymo-highlight-same-name", "true");
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(peer, [0]);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, true]);
  f.attributes.set("data-kymo-highlight-same-name", "false");
  f.window.__kymo_refreshHl();
  f.flush();
  assertHighlight(peer, [], false);
  assert.deepEqual(f.sidebar.map((node) => node.classList.contains("sidebar-run-hl")), [true, false]);
});

test("keeping, moving or releasing re-reads the chart a pointer rests on, without publishing to its peers", () => {
  const f = fixture("false");
  const chart = f.chart("one", ["a", "b"], ["x", "y"]);
  const calls = [];
  Object.assign(chart, { cursor: { left: 12, top: 34 }, setCursor: (...args) => calls.push(args) });
  f.window.__kymo_keepHl("a", "x");
  assert.deepEqual(calls, [], "no chart is under the pointer");
  f.window.__kymo_hoversrc = "one";
  f.window.__kymo_keepHl("b", "y");
  f.window.__kymo_keepHl(null);
  assert.deepEqual(calls, [[chart.cursor, true, false], [chart.cursor, true, false]]);
});

console.log(`chart highlight: ${passed} checks passed`);
