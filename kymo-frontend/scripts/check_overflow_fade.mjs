#!/usr/bin/env node

// Checks util/overflow_fade.js against a stub DOM: which boxes it watches, since each costs the browser a check every frame, and which it marks.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const source = readFileSync(new URL("../src/util/overflow_fade.js", import.meta.url), "utf8");

let passed = 0;
function test(name, run) {
  run();
  console.log(`ok ${++passed} - ${name}`);
}

class El {
  nodeType = 1;
  children = [];
  attrs = new Set();
  constructor(classes, parent = null, { rects, text } = {}) {
    this.classes = classes.split(" ");
    this.parentElement = parent;
    this.rects = rects;
    this.text = text;
    parent?.children.push(this);
  }
  matches(selector) {
    return selector.split(", ").some((part) => {
      if (part === ".fade-overflow > *") return this.parentElement?.matches(".fade-overflow") ?? false;
      assert.match(part, /^\.[\w-]+$/, "a selector the stub can't match");
      return this.classes.includes(part.slice(1));
    });
  }
  querySelectorAll(selector) {
    return this.children.flatMap((child) => [...(child.matches(selector) ? [child] : []), ...child.querySelectorAll(selector)]);
  }
  closest(selector) {
    return this.matches(selector) ? this : this.parentElement?.closest(selector) ?? null;
  }
  toggleAttribute(name, on) {
    if (on) this.attrs.add(name); else this.attrs.delete(name);
  }
  getBoundingClientRect() { return this.rects; }
}

function fixture() {
  const root = new El("root");
  const watched = new Set();
  const calls = { observe: 0, unobserve: 0 };
  let measure, mutate, report;
  class ResizeObserver {
    constructor(callback) { measure = (box) => callback([{ target: box }]); }
    observe(el) { calls.observe++; watched.add(el); }
    unobserve(el) { calls.unobserve++; watched.delete(el); }
  }
  class MutationObserver {
    constructor(callback) { mutate = callback; }
    observe() {}
  }
  const document = {
    documentElement: root,
    createRange: () => ({
      selectNodeContents(box) { this.box = box; },
      getClientRects() { return this.box.text; },
    }),
    addEventListener(type, listener, capture) {
      assert.equal(type, "contentvisibilityautostatechange");
      assert.equal(capture, true, "the state event doesn't bubble, so only a capturing listener gets it");
      report = (target, skipped) => listener({ target, skipped });
    },
  };
  new Function("window", "document", "ResizeObserver", "MutationObserver", "Node", source)(
    {}, document, ResizeObserver, MutationObserver, { ELEMENT_NODE: 1 },
  );
  return {
    root, watched, calls, measure, report,
    insert: (target, node) => mutate([{ target, addedNodes: [node], removedNodes: [] }]),
    remove(target, node) {
      target.children = target.children.filter((child) => child !== node);
      node.parentElement = null;
      mutate([{ target, addedNodes: [], removedNodes: [node] }]);
    },
  };
}

// A page a run block was just added to: one row, its name's box and the box's child.
function blockPage() {
  const t = fixture();
  const block = new El("sidebar-run-block", t.root);
  const row = new El("sidebar-run", block);
  const box = new El("fade-overflow", row);
  const child = new El("run-name", box);
  t.insert(t.root, block);
  return { ...t, block, row, box, child };
}

test("a box outside every content-visibility host is watched from insertion, whatever another host reports", () => {
  const t = blockPage();
  const toast = new El("fade-overflow", t.root);
  t.insert(t.root, toast);
  assert(t.watched.has(toast));
  t.report(t.block, true);
  assert(t.watched.has(toast));
});

test("a block's boxes and their children are watched from insertion, except while it is skipped", () => {
  const { block, box, child, watched, report } = blockPage();
  assert.deepEqual(watched, new Set([box, child]));
  report(block, true);
  assert.equal(watched.size, 0);
  report(block, false);
  assert.deepEqual(watched, new Set([box, child]));
});

test("a repeated report (a block the pointer or focus leaves) observes and unobserves nothing", () => {
  const { block, calls, report } = blockPage();
  for (const skipped of [true, false]) {
    report(block, skipped);
    const before = { ...calls };
    report(block, skipped);
    assert.deepEqual(calls, before);
  }
});

test("a box added to a skipped block's row (bulk mode replaces rows' contents) is watched only once the block renders", () => {
  const { block, row, box, watched, insert, report } = blockPage();
  report(block, true);
  const late = new El("fade-overflow", row);
  insert(row, late);
  assert.equal(watched.size, 0);
  report(block, false);
  assert(watched.has(box) && watched.has(late));
});

test("a box added to a rendered block's row is watched at once", () => {
  const { block, row, watched, insert, report } = blockPage();
  report(block, false);
  const late = new El("fade-overflow", row), name = new El("run-name", late);
  insert(row, late);
  assert(watched.has(late) && watched.has(name));
});

test("a removed block's boxes are unwatched", () => {
  const { root, block, watched, remove } = blockPage();
  remove(root, block);
  assert.equal(watched.size, 0);
});

test("a box's removed child is unwatched, though, detached, it no longer matches", () => {
  const { box, child, watched, remove } = blockPage();
  remove(box, child);
  assert.deepEqual(watched, new Set([box]));
});

test("text nodes added or removed are skipped", () => {
  const t = fixture();
  t.insert(t.root, { nodeType: 3 });
  t.remove(t.root, { nodeType: 3 });
  assert.equal(t.watched.size, 0);
});

test("a box is marked while its text reaches past its right edge (the bottom one for .fade-lines)", () => {
  const { measure } = fixture();
  const rects = { right: 100, bottom: 20 };
  const box = new El("fade-overflow", null, { rects, text: [{ right: 130, bottom: 10 }] });
  measure(box);
  assert(box.attrs.has("data-overflow"));
  // Rects round, so text up to half a pixel past the edge fits.
  box.text = [{ right: 100.5, bottom: 21 }];
  measure(box);
  assert(!box.attrs.has("data-overflow"));
  box.text = [{ right: 100.7, bottom: 21 }];
  measure(box);
  assert(box.attrs.has("data-overflow"));
  const lines = new El("fade-overflow fade-lines", null, { rects, text: [{ right: 130, bottom: 10 }] });
  measure(lines);
  assert(!lines.attrs.has("data-overflow"));
  lines.text = [{ right: 50, bottom: 21 }];
  measure(lines);
  assert(lines.attrs.has("data-overflow"));
});

console.log(`overflow fade: ${passed} checks passed`);
