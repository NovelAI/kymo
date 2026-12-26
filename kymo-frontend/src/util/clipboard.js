const attempt = {};
window.__kymo_textCopyAttempt = attempt;

const fallback = () => {
  const active = document.activeElement;
  const selection = window.getSelection();
  // Not its ranges, which lose the direction of a backwards drag.
  const {anchorNode, anchorOffset, focusNode, focusOffset} = selection;
  const area = document.createElement('textarea');
  // WebKit requires a nonempty selection even when the copy event supplies an empty string.
  area.value = text || ' ';
  area.readOnly = true;
  area.style.cssText = 'position:fixed;top:0;left:0;opacity:0';
  let copied = false;
  // Supply the original string even when the textarea normalizes line endings.
  area.addEventListener('copy', event => {
    event.clipboardData.setData('text/plain', text);
    event.preventDefault();
    copied = true;
  });
  // Everything outside an open modal dialog (the full-size image preview) is inert, so the textarea must go inside it to take focus.
  (document.querySelector('dialog:modal') ?? document.body).appendChild(area);
  try {
    area.focus({preventScroll: true});
    area.select();
    area.setSelectionRange(0, area.value.length);
    return document.execCommand('copy') && copied;
  } finally {
    area.remove();
    active?.focus({preventScroll: true});
    selection.removeAllRanges();
    if (anchorNode) selection.setBaseAndExtent(anchorNode, anchorOffset, focusNode, focusOffset);
  }
};
try {
  // Plain HTTP has no navigator.clipboard: this throws at once, so the fallback still runs within the user gesture.
  await navigator.clipboard.writeText(text);
  return true;
} catch (_) {
  // A late rejection must not retry over a newer call.
  if (window.__kymo_textCopyAttempt === attempt) {
    try { return fallback(); } catch (_) {}
  }
  return false;
}
