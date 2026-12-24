// Keeps data-overflow on each .fade-overflow element while its content reaches past its right edge, or past its bottom edge for the wrapping .fade-lines modifier (kymo.css fades the text only then). Boxes and their direct children are tracked while they are in the page and rendered (below), so a child whose text changes in place re-marks its box.
(() => {
  if (window.__kymo_overflowFade) return;
  window.__kymo_overflowFade = true;
  const TRACKED = '.fade-overflow, .fade-overflow > *';
  // One Range for the script's lifetime: each Range left for garbage collection stays live and slows every DOM mutation until then.
  const range = document.createRange();

  const resize = new ResizeObserver(entries => {
    const boxes = new Set(entries.map(({target}) => target.closest('.fade-overflow')).filter(Boolean));
    // A box overflows when text at any depth or a direct child's box (so a child popped out of the flow for a hover reveal still counts) ends more than half a pixel past the box's right edge. Both edges come from rendered rects, so zoom and transforms cancel; comparing scrollWidth, clientWidth or an inline child's offsetWidth instead marks text that fits, because WebKit rounds those apart. Boxes are left-to-right, unscrolled and have no right (lines: bottom) border. Read every rect before the first write: each write makes the next read recalculate style, about 15 times slower over the Trash page's 200 boxes when their marks flip.
    const marks = [...boxes].map(box => {
      const side = box.matches('.fade-lines') ? 'bottom' : 'right';
      const edge = box.getBoundingClientRect()[side];
      range.selectNodeContents(box);
      return [box, [...range.getClientRects()].some(r => r[side] - edge > 0.5)];
    });
    for (const [box, overflows] of marks) box.toggleAttribute('data-overflow', overflows);
  });

  // The browser checks every observed box each frame, even in content it skips (content-visibility: auto, off screen), where a long run list has thousands. So a box is observed only while its content renders, and measured afresh when it renders again. A run block the pointer or focus leaves turns auto again and repeats its state, which is ignored.
  const skippedState = new WeakMap();
  document.addEventListener('contentvisibilityautostatechange', ({target, skipped}) => {
    if (skippedState.get(target) === skipped) return;
    skippedState.set(target, skipped);
    for (const el of target.querySelectorAll(TRACKED)) {
      if (skipped) resize.unobserve(el);
      else resize.observe(el);
    }
  }, true);
  // Whether `node` is in content the browser skips, by the last state its nearest such ancestor reported.
  function inSkipped(node) {
    for (let el = node; el; el = el.parentElement) {
      const skipped = skippedState.get(el);
      if (skipped !== undefined) return skipped;
    }
    return false;
  }

  new MutationObserver(records => {
    for (const {target, addedNodes, removedNodes} of records) {
      for (const node of removedNodes) {
        if (node.nodeType !== Node.ELEMENT_NODE) continue;
        // Unobserve without matching: a child removed from its box no longer matches TRACKED, and unobserving an element that was never observed is a no-op.
        resize.unobserve(node);
        for (const el of node.querySelectorAll(TRACKED)) resize.unobserve(el);
      }
      // Boxes added to skipped content (entering or leaving bulk mode replaces every row's, and a cleared filter puts rows back) are observed once it renders and reports so.
      if (!addedNodes.length || inSkipped(target)) continue;
      for (const node of addedNodes) {
        if (node.nodeType !== Node.ELEMENT_NODE) continue;
        if (node.matches(TRACKED)) resize.observe(node);
        for (const el of node.querySelectorAll(TRACKED)) resize.observe(el);
      }
    }
  }).observe(document.documentElement, {childList: true, subtree: true});
})();
