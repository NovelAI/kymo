"""Check run-list drag painting against text_scroll_fences.py's RPC fixture.

- Pointer movement and wheel scrolling (skipped in WebKit) paint crossed rows.
- A run arriving above a held press ends the drag, in bulk mode and on the markers. In bulk mode a growing notice bar and a shrinking footer do too.
- At the end of a scrolled bulk list, the footer's warning and its button's label wait for the release before they shrink the footer, so the rows stay put during the drag.
- A drag goes on after straying over the resize handle or the filter, and a release over the disabled Trash button ends it.
- A held Space toggles its row once and doesn't scroll the list.

Run against a local dx serve:

    python paint_shift_fences.py http://127.0.0.1:8095 --browser webkit
"""

import argparse
import json

from playwright.sync_api import expect, sync_playwright

from fences_common import render_turn
from text_scroll_fences import PROJECT, RUNS, VIEWPORT, Fixture, wait_until

A, B, LIVE = RUNS
FILL = [f"fill-run-{i:02d}" for i in range(40)]
UNDER = "([x, y]) => document.elementFromPoint(x, y)?.closest('.sidebar-run')?.dataset.runId ?? null"


def checks(page, url: str) -> None:
    fixture = Fixture()
    fixture.runs[:] = [B, LIVE]
    fixture.serve(page)
    # Start with every marker off to avoid chart requests for the initial runs.
    page.add_init_script(
        f"localStorage.setItem({json.dumps(f'kymo_hidden_runs_{PROJECT}')}, {json.dumps(json.dumps(fixture.runs))})"
    )
    page.goto(f"{url.rstrip('/')}/{PROJECT}/", wait_until="domcontentloaded")
    page.wait_for_selector(".sidebar-run", timeout=30_000)

    def row(run_id: str):
        return page.locator(f'.sidebar-run[data-run-id="{run_id}"]')

    def ids(selector: str) -> list:
        return page.eval_on_selector_all(
            selector, "rows => rows.map(row => row.dataset.runId)"
        )

    def relist(runs: list[str]) -> None:
        fixture.push_runs(runs)
        wait_until(
            page,
            lambda: ids(".sidebar-run") == runs,
            f"the run list never became {runs}",
        )
        render_turn(page)

    def picked() -> set:
        return set(ids(".sidebar-run-trash-selected"))

    def shown() -> set:
        return set(ids(".sidebar-run:has(.run-marker-input:checked)"))

    def under(x: float, y: float):
        return page.evaluate(UNDER, [x, y])

    def pick(*run_ids) -> None:
        for run_id in run_ids:
            row(run_id).click()

    def center(target) -> tuple:
        box = target.bounding_box()
        return box["x"] + box["width"] / 2, box["y"] + box["height"] / 2

    def press_at(x: float, y: float) -> None:
        page.mouse.move(x, y)
        page.mouse.down()
        render_turn(page)

    def press(target) -> tuple:
        x, y = center(target)
        press_at(x, y)
        return x, y

    def release_at(x: float, y: float, steps: int = 1) -> None:
        page.mouse.move(x, y, steps=steps)
        render_turn(page)
        page.mouse.up()
        render_turn(page)

    def bulk(on: bool) -> None:
        page.locator(
            "#sidebar-trash-trigger" if on else ".sidebar-trash-cancel"
        ).click()
        expect(page.locator(".sidebar-trash-mode")).to_have_count(1 if on else 0)

    def scroll_to(top: int) -> None:
        """Scroll the run list to `top`, or to its end if that comes first."""
        page.eval_on_selector(
            ".sidebar-body", "(body, top) => { body.scrollTop = top }", top
        )
        render_turn(page)

    # A arrives under the pointer. Neither a one-pixel move nor a sweep to LIVE should add picks.
    bulk(True)
    x, y = press(row(B))
    assert picked() == {B}, f"the press picked {picked()}"
    relist([A, B, LIVE])
    assert under(x, y) == A, "the arriving run didn't move under the pointer"
    page.mouse.move(x + 1, y)
    render_turn(page)
    release_at(*center(row(LIVE)), steps=4)
    assert picked() == {B}, (
        f"the drag went on after A moved under the pointer: {picked()}"
    )
    # Control: a real move from B into A picks it.
    bulk(False)
    bulk(True)
    press(row(B))
    release_at(*center(row(A)), steps=4)
    assert picked() == {A, B}, f"a drag from B into A picked {picked()}"
    bulk(False)

    # A taller notice bar moves A under the pointer without changing the run list.
    bulk(True)
    x, y = press(row(B))
    page.eval_on_selector(
        ".notice-bar",
        "(bar, height) => { bar.style.paddingTop = `${height}px` }",
        row(B).bounding_box()["height"],
    )
    assert under(x, y) == A, "the notice bar didn't move A under the pointer"
    release_at(x + 1, y)
    assert picked() == {B}, f"the notice bar's shift picked {picked()}"
    page.eval_on_selector(".notice-bar", "bar => { bar.style.paddingTop = '' }")
    bulk(False)

    # On the markers, hiding B must leave the newly arrived A visible.
    relist([B, LIVE])
    for run_id in (B, LIVE):
        row(run_id).locator(".run-marker-toggle").click()
    assert shown() == {B, LIVE}, f"the clicks showed {shown()}"
    x, y = press(row(B).locator(".run-marker-toggle"))
    assert shown() == {LIVE}, f"the press left {shown()} shown"
    relist([A, B, LIVE])
    assert under(x, y) == A, "the arriving run didn't move under the pointer"
    assert shown() == {A, LIVE}, (
        f"after the arrival {shown()} are shown: the new run arrives shown and must stay so"
    )
    release_at(x + 1, y)
    assert shown() == {A, LIVE}, (
        f"a run that moved under the pointer was hidden: {shown()}"
    )
    # Control: a real move from LIVE's marker up into A hides every run on the way.
    press(row(LIVE).locator(".run-marker-toggle"))
    release_at(*center(row(A)), steps=6)
    assert shown() == set(), f"a drag from LIVE into A left {shown()} shown"

    # A wheel scroll paints every row it brings under the pointer. Not in Playwright's WebKit, which sometimes reports no held button on entering the new row, ending the drag; Safari reports it.
    if page.context.browser.browser_type.name != "webkit":
        relist([LIVE] + FILL)
        bulk(True)
        x, y = press(row(LIVE))
        page.mouse.wheel(0, 10_000)
        at_end = "body => body.scrollTop >= body.scrollHeight - body.clientHeight - 1"
        wait_until(
            page,
            lambda: page.eval_on_selector(".sidebar-body", at_end),
            "the wheel didn't scroll the list to its end",
        )
        render_turn(page)
        reached = under(x, y)
        release_at(x + 1, y)
        assert picked() == {LIVE, *FILL[: FILL.index(reached) + 1]}, (
            f"a drag scrolled by the wheel to {reached} picked {picked()}"
        )
        bulk(False)
    # Leave the partly visible first row and return. The second drag undoes the first.
    relist(FILL)
    bulk(True)
    scroll_to(14)
    body = page.locator(".sidebar-body").bounding_box()
    x, y = body["x"] + body["width"] / 2, body["y"] + 5
    handle_x, _ = center(page.locator(".sidebar-resize"))
    for cover, off, expected in (
        ("resize handle", (handle_x, y), set(FILL[:3])),
        ("filter", center(page.locator(".sidebar-filter")), set()),
    ):
        assert under(x, y) == FILL[0] and under(*off) is None
        press_at(x, y)
        for spot in (off, (x, y)):
            page.mouse.move(*spot, steps=3)
            render_turn(page)
        release_at(*center(row(FILL[2])), steps=4)
        assert picked() == expected, f"after straying to the {cover}: {picked()}"
    bulk(False)

    # The first keydown toggles the focused row; the repeats do nothing, a scroll included.
    bulk(True)
    scroll_to(0)
    row(FILL[6]).focus()
    page.keyboard.down("Space")
    # Had focus moved, kb_activate.js would stop the repeats before they reach the row.
    expect(page.locator(".sidebar-run-trash-selected")).to_be_focused()
    for _ in range(3):
        page.keyboard.down("Space")
    page.keyboard.up("Space")
    page.wait_for_timeout(500)
    assert picked() == {FILL[6]}, f"holding Space picked {picked()}"
    top = page.locator(".sidebar-body").evaluate("body => body.scrollTop")
    assert top == 0, f"holding Space scrolled the list {top} px"
    bulk(False)

    # Unpick the last live run at the bottom. The row above must stay selected through a one-pixel move, then clear when the pointer reaches it.
    relist(FILL + [LIVE])
    last_fill = FILL[-1]
    warning = page.locator(".sidebar-trash-warning")
    bulk(True)
    pick(last_fill, LIVE)
    expect(warning).not_to_be_empty()
    scroll_to(10_000)
    top = row(LIVE).bounding_box()["y"]
    x, y = press(row(LIVE))
    page.mouse.move(x + 1, y)
    render_turn(page)
    assert picked() == {last_fill}, f"the press left {picked()} picked"
    assert row(LIVE).bounding_box()["y"] == top, "the rows moved under the held pointer"
    expect(warning).not_to_be_empty()
    release_at(*center(row(last_fill)), steps=4)
    assert picked() == set(), f"dragging up one row left {picked()} picked"
    expect(warning).to_be_empty()
    # The release drops the warning, and only then do the rows move.
    assert row(LIVE).bounding_box()["y"] > top, "the scroll never clamped"
    bulk(False)

    # At this width the button label wraps only when it includes a count.
    page.set_viewport_size({"width": 720, "height": 900})
    relist(FILL)
    commit = page.locator(".sidebar-trash-commit")
    bulk(True)
    pick(last_fill)
    expect(commit).to_have_text("Move 1 run to Trash")
    scroll_to(10_000)
    top = row(last_fill).bounding_box()["y"]
    x, y = press(row(last_fill))
    assert picked() == set(), f"the press left {picked()} picked"
    expect(commit).to_have_text("Move 1 run to Trash")
    assert row(last_fill).bounding_box()["y"] == top, (
        "the rows moved under the held pointer"
    )
    release_at(x + 1, y)
    expect(commit).to_have_text("Move to Trash")
    assert row(last_fill).bounding_box()["y"] > top, "the label never unwrapped"
    # Releasing over the now-disabled button must still end the drag.
    pick(last_fill)
    expect(commit).to_have_text("Move 1 run to Trash")
    row(last_fill).scroll_into_view_if_needed()
    press(row(last_fill))
    expect(commit).to_be_disabled()
    release_at(*center(commit), steps=4)
    expect(commit).to_have_text("Move to Trash")
    bulk(False)

    # Trashing a hidden pick elsewhere removes the footer line. The visible IDs stay the same, so only the list's bottom edge can end this drag.
    relist(FILL + [A])
    bulk(True)
    pick(A)
    page.locator(".sidebar-filter").fill("fill")
    expect(page.locator(".sidebar-trash-footer-meta span")).to_have_count(2)
    scroll_to(10_000)
    x, y = press(row(last_fill))
    fixture.push_runs(FILL)
    expect(page.locator(".sidebar-trash-footer-meta span")).to_have_count(1)
    assert under(x, y) == FILL[-2], "the footer's shrink didn't move the rows"
    release_at(x + 1, y)
    assert picked() == {last_fill}, f"the footer's shrink picked {picked()}"
    assert not fixture.errors, f"unexpected fixture RPCs: {fixture.errors}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url", help="a dx serve origin")
    parser.add_argument(
        "--browser", choices=("chromium", "firefox", "webkit"), default="chromium"
    )
    args = parser.parse_args()

    with sync_playwright() as playwright:
        browser = getattr(playwright, args.browser).launch(headless=True)
        try:
            checks(browser.new_page(viewport=VIEWPORT), args.url)
        finally:
            browser.close()
    print("paint shift fences passed")


if __name__ == "__main__":
    main()
