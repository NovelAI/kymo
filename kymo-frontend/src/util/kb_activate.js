(() => {
  // A held Enter or Space presses only what it went down on. Where focus has moved since, its repeats do nothing: neither the browser's action (from Trash's Load more to a Restore, from a panel's Close to the button that opened it) nor a handler's (from Add a section to the name field, which Enter closes).
  const pressed = {};
  document.addEventListener('keydown', e => {
    if (e.key !== 'Enter' && e.key !== ' ') return;
    if (!e.repeat) pressed[e.key] = e.target;
    else if (e.target !== pressed[e.key]) {
      e.preventDefault();
      e.stopPropagation();
    }
  }, true);
  // Forgotten on release: a link pressed with Enter would otherwise keep the page it left in memory.
  document.addEventListener('keyup', e => { delete pressed[e.key]; }, true);

  // Keyboard/assistive-tech activation arrives as a click with detail 0 (a pointer click has detail >= 1, except a label's click that WebKit forwards to its input, which matches neither selector); replay it as the primary mousedown that controls activate on (util::primary, AI-1418). ARIA checkboxes also receive a matching mouseup so virtual activation cannot leave drag-paint armed.
  document.addEventListener('click', e => {
    if (e.detail !== 0) return;
    const target = e.target.closest?.('[role="checkbox"],button');
    if (!target) return;
    target.dispatchEvent(new MouseEvent('mousedown', { bubbles: true, button: 0 }));
    if (target.matches('[role="checkbox"]')) target.dispatchEvent(new MouseEvent('mouseup', { bubbles: true, button: 0 }));
  });
})();
