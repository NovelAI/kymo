"""Check sidebar focus, native activation, and drag-paint isolation.

Bulk mode paints the deletion selection and normal mode paints chart visibility.
A drag that survived a mode switch used to queue unpicked runs for deletion.
These checks catch a drag painting across modes. They can't tell whether the
switch ended it immediately or the change in list height ended it on row entry.

Each direction is checked in three parts, because the assertion that matters is an absence and an
absence is equally true when the test does nothing at all:

  1. the press armed a gesture (it painted the row it started on);
  2. the gesture propagates to a second row on hover, with no mode change -- the positive control,
     without which a broken hover, a moved hit target or a dropped button state would leave both
     fences green forever;
  3. after the mode change, hovering paints nothing into the other mode's set.

Each direction is asserted separately, because a round trip would be cleared by either of the two
cleanups and so proves neither of them individually.

Covers the cancel-button exit from bulk mode. The Escape exit and the post-delete exit end the paint
through different call sites and are not exercised here.

Run this check locally against any dashboard project with at least two runs:

    python gesture_fences.py http://127.0.0.1:8080/some-project --browser webkit

WebKit matters: only its native checkbox aux-click activation makes the right/middle-click assertions catch a missing aux-click guard.
The platform overrides check both app policies; they do not simulate another OS's native menus. The fence suppresses native menus, so it doesn't check those.

The sidebar only renders when no run is selected (see dashboard_layout.rs), so the URL must be a
project page, not a run page.
"""

import argparse

from playwright.sync_api import expect, sync_playwright

from fences_common import press_menu_item

IN_BULK = "!!document.querySelector('.sidebar-trash-mode')"


def click_without_native_menu(page, target, **options) -> None:
    # Record app cancellation, then keep the native menu from consuming later test input.
    probe = page.evaluate_handle("""() => {
        const cancelled = [];
        const listener = event => {
            cancelled.push(event.defaultPrevented);
            event.preventDefault();
        };
        window.addEventListener('contextmenu', listener);
        return {cancelled, listener};
    }""")
    try:
        target.click(**options)
    finally:
        cancelled = probe.evaluate("""probe => {
            window.removeEventListener('contextmenu', probe.listener);
            return probe.cancelled;
        }""")
        probe.dispose()
    assert not any(cancelled), "the app suppressed the native context menu"


def run_fences(page) -> None:
    """Check drag focus and both mode transitions in a sidebar with at least two runs."""
    page.wait_for_selector(".sidebar-run", timeout=30_000)
    rows = page.locator(".sidebar-run")
    if rows.count() < 2:
        raise AssertionError("gesture fences need a project with at least two runs")

    # The two rows are pinned by run id: nth() re-resolves before every action and would follow a live reorder to another run.
    # Run ids are caller-supplied, so each goes through CSS.escape inside a quoted attribute value.
    def pin(index: int):
        run_id = rows.nth(index).get_attribute("data-run-id")
        assert run_id is not None, "sidebar rows should carry data-run-id"
        escaped = page.evaluate("id => CSS.escape(id)", run_id)
        return page.locator(f'.sidebar-run[data-run-id="{escaped}"]')

    armed_row, painted_row = pin(0), pin(1)

    def visible_order() -> list:
        return page.eval_on_selector_all(
            ".sidebar-run", "els => els.map(e => e.getAttribute('data-run-id'))"
        )

    order = visible_order()

    def visible(row) -> bool:
        # Normal mode has native checkboxes; bulk mode uses spans.
        return row.locator(".run-marker-input:checked").count() == 1

    def expect_visible(row, selected: bool) -> None:
        control = row.locator(".run-marker-input")
        expect(control).to_be_checked(checked=selected)
        assert control.get_attribute("title").startswith(
            "Hide " if selected else "Show "
        )

    marker = armed_row.locator(".run-marker-input")
    field = page.locator(".sidebar-filter")
    label = armed_row.locator(".run-marker-toggle")
    for padding in (False, True):
        field.focus()
        before = visible(armed_row)
        if padding:
            label.click(position={"x": 3, "y": 3})
        else:
            marker.click()
        expect(field).to_be_focused()
        expect_visible(armed_row, not before)

    assert page.evaluate("!Object.hasOwn(navigator, 'platform')"), (
        "platform policy checks require an unmodified navigator.platform"
    )
    for mac in (True, False):
        try:
            page.evaluate(
                """mac => Object.defineProperty(navigator, 'platform', {
                    configurable: true, value: mac ? 'MacIntel' : 'Linux x86_64'
                })""",
                mac,
            )
            before = visible(armed_row)
            click_without_native_menu(page, marker, modifiers=["Control"])
            expect_visible(armed_row, before if mac else not before)
        finally:
            page.evaluate("delete navigator.platform")
    for button in ("right", "middle"):
        before = visible(armed_row)
        click_without_native_menu(page, marker, button=button)
        expect_visible(armed_row, before)

    # A padding drag keeps the filter focused and paints both rows once.
    field.focus()
    selected = not visible(armed_row)
    label.hover(position={"x": 3, "y": 3})
    page.mouse.down()
    try:
        painted_row.locator(".run-marker-toggle").hover(position={"x": 3, "y": 3})
    finally:
        page.mouse.up()
    expect(field).to_be_focused()
    expect_visible(armed_row, selected)
    expect_visible(painted_row, selected)

    # A release must end painting before the next press, including a Ctrl-held release.
    for ctrl_release in (False, True):
        before = visible(armed_row)
        if visible(painted_row) != before:
            painted_row.locator(".run-marker-input").click()
        expect_visible(painted_row, before)
        marker.hover()
        page.mouse.down()
        try:
            if ctrl_release:
                page.keyboard.down("Control")
        finally:
            page.mouse.up()
            if ctrl_release:
                page.keyboard.up("Control")
        expect_visible(armed_row, not before)
        # Keep the button held over the rows: a buttonless hover clears stale paint itself.
        page.locator(".sidebar-filter-row").hover()
        page.mouse.down()
        try:
            armed_row.hover()
            painted_row.hover()
        finally:
            page.mouse.up()
        expect_visible(painted_row, before)

    assert visible_order() == order, (
        "the run list changed before the keyboard focus check"
    )
    field.focus()
    tab = "Alt+Tab" if page.context.browser.browser_type.name == "webkit" else "Tab"
    # Firefox includes the scrollable sidebar itself in the tab order.
    for _ in range(2):
        page.keyboard.press(tab)
        if marker.evaluate("el => el === document.activeElement"):
            break
    expect(marker).to_be_focused()
    expect(marker).to_have_css("outline-style", "solid")

    # Clicking B preserves keyboard focus on A; Space still toggles A.
    other_before = visible(painted_row)
    painted_row.locator(".run-marker-input").click()
    expect(marker).to_be_focused()
    expect_visible(armed_row, selected)
    expect_visible(painted_row, not other_before)
    page.keyboard.press("Space")
    expect_visible(armed_row, not selected)
    expect_visible(painted_row, not other_before)
    # Native detail-zero activation must still toggle exactly once.
    marker.evaluate("el => el.click()")
    expect_visible(armed_row, selected)

    def queued_for_deletion() -> int:
        return page.locator(".sidebar-run-trash-selected").count()

    def hover(row) -> None:
        # The pointer has to leave the row without leaving the sidebar: the sidebar's own onmouseleave ends a gesture, so hovering away past its edge would let these fences pass even while broken. Naming both targets as locators keeps that structural rather than positional -- the filter row lives inside the sidebar and is never a run row -- and re-resolves them after each render, since the two modes lay the sidebar out differently. Playwright keeps the primary button held across a hover, and its actionability checks fail if either target stops being visible, stable, or able to receive pointer events.
        page.locator(".sidebar-filter-row").hover()
        row.hover()
        page.wait_for_timeout(300)

    # Hide both rows first: a leaked bulk gesture paints "select", which would be invisible against
    # rows that are already visible.
    for row in (armed_row, painted_row):
        if visible(row):
            row.locator(".run-marker-toggle").click()
            page.wait_for_timeout(300)
        assert not visible(row), "the marker press did not hide the run"
    # A live list change could end the drag and mask a leak across modes. Check the pinned order here and after each transition.
    assert visible_order() == order, "the run list changed before the mode checks"

    # Context-menu gestures must not arm deletion painting either.
    page.locator("#sidebar-trash-trigger").press("Enter")
    page.wait_for_function(IN_BULK, timeout=10_000)
    try:
        for mac in (True, False):
            page.evaluate(
                """mac => Object.defineProperty(navigator, 'platform', {
                    configurable: true, value: mac ? 'MacIntel' : 'Linux x86_64'
                })""",
                mac,
            )
            click_without_native_menu(page, armed_row, modifiers=["Control"])
            expect(page.locator(".sidebar-run-trash-selected")).to_have_count(
                0 if mac else 1
            )
    finally:
        page.evaluate("delete navigator.platform")
        page.locator(".sidebar-trash-cancel").press("Enter")
        page.wait_for_function(f"!({IN_BULK})", timeout=10_000)

    # Leaving bulk mode must end a bulk gesture on its own, or the next hover in normal mode repaints
    # chart visibility.
    page.locator("#sidebar-trash-trigger").press("Enter")
    page.wait_for_function(IN_BULK, timeout=10_000)
    armed_row.hover()
    page.mouse.down()
    assert queued_for_deletion() == 1, "the bulk press armed nothing"
    hover(painted_row)
    assert queued_for_deletion() == 2, (
        "the armed bulk gesture did not propagate on hover, so the fence below would prove nothing"
    )
    page.locator(".sidebar-trash-cancel").press("Enter")
    page.wait_for_function(f"!({IN_BULK})", timeout=10_000)
    hover(painted_row)
    page.mouse.up()
    # The pinned row, not a total: on a live dashboard another row going hidden could offset a leaked
    # one and let a total-delta comparison pass while the invariant is broken.
    assert visible_order() == order, (
        "the run list changed mid-test; this fence proved nothing"
    )
    assert not visible(painted_row), (
        "a bulk gesture survived leaving bulk mode and painted chart visibility"
    )

    # Entering bulk mode must end a visibility gesture on its own, or the next hover queues runs for
    # deletion the user never picked.
    armed_row.locator(".run-marker-toggle").hover()
    page.mouse.down()
    assert visible(armed_row), "the visibility press armed nothing"
    hover(painted_row)
    assert visible(painted_row), (
        "the armed visibility gesture did not propagate on hover, so the fence below would prove nothing"
    )
    page.locator("#sidebar-trash-trigger").press("Enter")
    page.wait_for_function(IN_BULK, timeout=10_000)
    hover(painted_row)
    page.mouse.up()
    assert visible_order() == order, (
        "the run list changed mid-test; this fence proved nothing"
    )
    painted = queued_for_deletion()
    assert painted == 0, (
        f"a visibility gesture survived entering bulk mode and queued {painted} run(s) for deletion"
    )
    page.locator(".sidebar-trash-cancel").press("Enter")
    page.wait_for_function(f"!({IN_BULK})", timeout=10_000)
    # Cancelling hands focus to the Trash button a frame or more later, which would take it from a menu opened before.
    expect(page.locator("#sidebar-trash-trigger")).to_be_focused()

    shared_run_menu(page, armed_row, painted_row)

    # An unchanged draft makes this safe even if a regression accidentally blurs the editor.
    press_menu_item(armed_row, "Rename")
    editor = armed_row.locator(".run-name-inline-input")
    expect(editor).to_be_focused()
    try:
        original = editor.input_value()
        assert original == original.strip(), (
            "rename focus check requires an already-trimmed name"
        )
        before = visible(armed_row)
        marker.click()
        expect_visible(armed_row, not before)
        expect(editor).to_be_focused()
        expect(editor).to_have_value(original)
    finally:
        page.keyboard.press("Escape")
    expect(editor).to_have_count(0)


def shared_run_menu(page, first, second) -> None:
    """One ⋯ menu serves every row: it opens beside the pressed ⋯ and names that row's run, a press on another row's ⋯ moves it there and its items then act on that run, and a press on its own ⋯ or Escape closes it, handing focus back to the ⋯."""
    menu = page.locator(".run-overflow-menu:popover-open")
    first_dots, second_dots = (
        row.locator(".run-overflow-trigger") for row in (first, second)
    )

    def item(name: str):
        return menu.get_by_role("button", name=name, exact=True)

    def expect_menu_for(row) -> None:
        trigger = row.locator(".run-overflow-trigger")
        name = trigger.get_attribute("aria-label").removeprefix("More actions for ")
        expect(menu).to_have_attribute("aria-label", f"Actions for {name}")
        # Any other ⋯ carrying it would read as expanded too.
        expect(page.locator('[popovertarget="run-overflow-menu"]')).to_have_attribute(
            "id", trigger.get_attribute("id")
        )
        at, box = trigger.bounding_box(), menu.bounding_box()
        assert abs(box["y"] - at["y"]) < 1 and box["x"] > at["x"] + at["width"], (
            f"the menu at {box} is not beside the ⋯ at {at}"
        )

    def expect_highlighted(row) -> None:
        page.wait_for_function(
            "run => (window.__kymo_hlrun ?? null) === run",
            arg=None if row is None else row.get_attribute("data-run-id"),
            timeout=5_000,
        )

    def close_with_escape() -> None:
        page.keyboard.press("Escape")
        expect(menu).to_have_count(0)

    # Opened by a script's click, which no press or focus precedes, before any run has been rendered into the menu, it still focuses its first item.
    page.locator(".sidebar-filter").focus()
    first_dots.evaluate("el => el.click()")
    expect_menu_for(first)
    expect(item("Copy run name")).to_be_focused()
    close_with_escape()

    first_dots.click()
    expect_menu_for(first)
    second_dots.click()
    expect_menu_for(second)
    second_dots.click()
    expect(menu).to_have_count(0)

    first_dots.focus()
    page.keyboard.press("Enter")
    expect_menu_for(first)
    expect(item("Copy run name")).to_be_focused()
    close_with_escape()
    expect(first_dots).to_be_focused()

    # Focus can leave the open menu for another row's ⋯ (it closes only on a press elsewhere or Escape): Enter there moves the menu to that row, and its highlight too if the pointer rests on the menu, here on an item halfway down, which stays under it.
    page.keyboard.press("Enter")
    expect_menu_for(first)
    item("Change color…").hover()
    expect_highlighted(first)
    second_dots.focus()
    expect_menu_for(first)
    page.keyboard.press("Enter")
    expect_menu_for(second)
    expect_highlighted(second)
    expect(item("Copy run name")).to_be_focused()
    close_with_escape()
    expect(second_dots).to_be_focused()

    # Bulk mode draws its rows without the ⋯, so entering it closes an open menu; back out of it, the same run's new ⋯ still opens the menu.
    page.keyboard.press("Enter")
    expect_menu_for(second)
    page.locator("#sidebar-trash-trigger").press("Enter")
    expect(menu).to_have_count(0)
    expect(second_dots).to_have_count(0)
    expect(page.locator(".sidebar-trash-cancel")).to_be_focused()
    page.locator(".sidebar-trash-cancel").press("Enter")
    second_dots.click()
    expect_menu_for(second)
    close_with_escape()

    # The pointer moving from a row onto its menu keeps the run highlighted, and leaving the menu clears it.
    first.hover()
    first_dots.click()
    expect_menu_for(first)
    expect_highlighted(first)
    item("Rename").hover()
    expect_highlighted(first)
    # Moved to the second row, the menu highlights the second run.
    second_dots.click()
    expect_menu_for(second)
    item("Rename").hover()
    expect_highlighted(second)
    page.locator(".sidebar-filter").hover()
    expect_highlighted(None)
    close_with_escape()

    # Moved to the second row, its Rename renames the second run.
    first_dots.click()
    second_dots.click()
    item("Rename").click()
    expect(second.locator(".run-name-inline-input")).to_be_focused()
    expect(first.locator(".run-name-inline-input")).to_have_count(0)
    page.keyboard.press("Escape")
    expect(second.locator(".run-name-inline-input")).to_have_count(0)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url", help="dashboard project URL with at least two runs")
    parser.add_argument(
        "--browser", choices=("chromium", "firefox", "webkit"), default="chromium"
    )
    args = parser.parse_args()

    with sync_playwright() as playwright:
        browser = getattr(playwright, args.browser).launch(headless=True)
        page = browser.new_page()
        try:
            page.goto(args.url, wait_until="domcontentloaded")
            run_fences(page)
        finally:
            browser.close()
    print("gesture fences passed")


if __name__ == "__main__":
    main()
