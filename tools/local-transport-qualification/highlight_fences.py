"""Check the run menu's Keep highlighted against creation_fences.py's RPC fixture, so it needs only a served frontend.

A notice above the page drops a resting pointer's hover, and a change in the grid behind a maximized chart leaves that chart's.

A kept run:
- holds the highlight against sidebar and chart hover, their leaves included, with the hover dot on its sample and the readout marking it;
- moves on another row's Keep, and survives hiding its run (the chart without it is then drawn undimmed) and a refresh that still lists it;
- pauses on a run page, and ends when the run leaves the run list (a restore brings it back unkept), on leaving the project (with a pointer resting on a chart) and on a reload;
- with same-name grouping on, lifts its run's name group, and a rename moves it to the new name's group;
- clears from its row's menu, its row's padlock or, while the filter hides its row or its marker is off, the header's padlock, in bulk mode too; hover then moves the highlight again. An inline rename, and bulk mode, show no row padlock. Keeping a run ends a drag.

A keyboard press on the row's padlock moves focus to its dots, and on the header's to the run filter, as does focus on the row's when the header's is clicked; with the pointer resting on a chart, the row's re-reads that chart at once.

In a narrow sidebar, a marker click that brings out the header's padlock, flips its action's label or adds a digit to its count leaves the header's size, and so the rows, where they were; the header updates at the press.

Each hold is checked against a positive control: hover moves the highlight before anything is kept, so an unchanged highlight afterwards is the kept run and not a hover that never landed.

Run against a local dx serve:

    python highlight_fences.py http://127.0.0.1:8094 --browser webkit
"""

import argparse
import json

from playwright.sync_api import expect, sync_playwright

from creation_fences import VIEWPORT, CreationFixture, seed_once
from fences_common import press_menu_item, render_turn
from text_scroll_fences import PROJECT, RUNS

A, B, C = RUNS
# The numeric chart, the page's only one (the log panels are collapsed). The snippets below take it as their first argument, looked up afresh by `on_chart`: a dashboard mounted again (back from a run page) builds it again.
CHART = "() => Object.values(window.__kymo_charts || {}).find(chart => chart.__kymo_hl)"
# A run's line alpha on the chart, or null when the chart doesn't draw it (undefined with no chart at all).
ALPHA = """(chart, runId) => {
    if (!chart) return undefined;
    const i = chart.__kymo_hl.runs.indexOf(runId);
    return i < 0 ? null : chart.series[chart.__kymo_copy.lineBase + i].alpha;
}"""
# Mid-plot at value 26: the fixture's runs fill 0-12, 20-32 and 40-52 (the same offset in every column), so B's sample is the nearest in whichever column the pointer lands. On the page, at a whole pixel.
B_SPOT = """chart => {
    chart.over.scrollIntoView({block: 'center'});
    const box = chart.over.getBoundingClientRect();
    return [Math.round(box.left + box.width / 2), Math.round(box.top + chart.valToPos(26, 'y'))];
}"""
# For a run's sample in column `idx`: where it sits in the plot (in CSS px, as the dot is placed), where the hover dot is (null when hidden), the runs of the readout's marked rows and whether the readout shows.
DOT_STATE = """(chart, [runId, idx]) => {
    const i = chart.__kymo_hl.runs.indexOf(runId);
    const dot = chart.over.querySelector('.kymo-hotpt');
    const tip = chart.__kymo_tip;
    return {
        point: [chart.valToPos(chart.data[0][idx], 'x'), chart.valToPos(chart.data[chart.__kymo_copy.lineBase + i][idx], 'y')],
        dot: dot.style.display === 'none' ? null : [parseFloat(dot.style.left), parseFloat(dot.style.top)],
        hot: Array.from(tip?.querySelectorAll('.kymo-tip-row-hot') || [], row => chart.__kymo_hl.runs[+row.dataset.r]),
        readout: !!tip && getComputedStyle(tip).display !== 'none',
    };
}"""


def checks(page, url: str) -> None:
    fixture = CreationFixture()
    fixture.numeric = True
    fixture.serve(page)
    # The first alerts poll, answered below; the fixture answers the later ones.
    alerts = []
    page.route("**/alerts", lambda route: alerts.append(route), times=1)
    # The log panels collapsed, so the numeric chart is the page's only one.
    seed_once(page, {"collapsed": True})
    project_url = f"{url.rstrip('/')}/{PROJECT}/"
    page.goto(project_url, wait_until="domcontentloaded")
    page.wait_for_function(f"({CHART})() != null", timeout=30_000)
    row_a, row_b = (
        page.locator(f'.sidebar-run[data-run-id="{run}"]') for run in (A, B)
    )

    def expect_highlighted(run_id) -> None:
        page.wait_for_function(
            "run => (window.__kymo_hlrun ?? null) === run", arg=run_id, timeout=5_000
        )

    def on_chart(snippet: str, arg=None):
        return page.evaluate(f"arg => ({snippet})(({CHART})(), arg)", arg)

    def expect_alpha(run_id: str, alpha) -> None:
        page.wait_for_function(
            f"([runId, alpha]) => ({ALPHA})(({CHART})(), runId) === alpha",
            arg=[run_id, alpha],
            timeout=20_000,
        )

    def leave() -> None:
        # Inside the sidebar but on no row and no chart.
        page.locator(".sidebar-filter-row").hover()

    def hover_b() -> int:
        """Rest the pointer where B's sample is nearest; the column it landed on."""
        x, y = on_chart(B_SPOT)
        # In steps, so the chart sees the pointer arrive, as browsers deliver it.
        page.mouse.move(x - 20, y)
        page.mouse.move(x, y, steps=4)
        page.wait_for_function(f"() => ({CHART})().cursor.idx != null")
        render_turn(page)
        return on_chart("chart => chart.cursor.idx")

    def expect_dot_on(run_id: str, idx: int, marked=None) -> None:
        """The dot on `run_id`'s sample in column `idx`, and the readout marking `marked` (the highlighted runs: `run_id` alone without grouping)."""
        marked = {run_id} if marked is None else marked
        state = on_chart(DOT_STATE, [run_id, idx])
        dot, expected = state["dot"], state["point"]
        assert dot is not None, f"no dot, where {run_id}'s sample is"
        assert all(abs(a - b) <= 1.5 for a, b in zip(dot, expected)), (
            f"the dot is at {dot}, not on {run_id}'s sample at {expected}"
        )
        assert set(state["hot"]) == marked, (
            f"the readout marks {state['hot']}, not {marked}"
        )
        assert state["readout"], "the readout is hidden"

    def relist(runs) -> None:
        """Answer `runs` from now on, and make the dashboard refetch them; the caller waits for what the reply changes."""
        fixture.runs[:] = runs
        # A reconnect makes the dashboard refetch ListRuns.
        for socket in list(fixture.sockets):
            socket.close()

    def keep(run_id) -> None:
        press_menu_item(
            page.locator(f'.sidebar-run[data-run-id="{run_id}"]'), "Keep highlighted"
        )
        expect_kept(run_id)

    def shown_map() -> dict:
        """Each listed run's marker: whether it is shown on charts."""
        return page.evaluate(
            "() => Object.fromEntries(Array.from(document.querySelectorAll('.sidebar-run'), row => [row.dataset.runId, row.querySelector('input[type=checkbox]').checked]))"
        )

    def expect_kept(run_id) -> None:
        kept = page.locator(".sidebar-run:has(> .run-kept-clear)")
        expect(kept).to_have_count(0 if run_id is None else 1)
        if run_id is not None:
            expect(kept).to_have_attribute("data-run-id", run_id)
        # A listed kept run shown on charts clears from its own row, so the header shows no padlock, only its place.
        expect(page.locator(".sidebar-kept-clear")).to_have_count(0)
        expect(page.locator(".sidebar-kept-slot")).to_have_count(
            0 if run_id is None else 1
        )
        page.wait_for_function(
            "run => run === null ? window.__kymo_keptMatch === null : window.__kymo_keptMatch !== null && window.__kymo_hlrun === run",
            arg=run_id,
            timeout=10_000,
        )

    # Positive controls: hover moves the highlight from the sidebar and from the chart.
    expect_kept(None)
    row_b.hover()
    expect_highlighted(B)
    row_a.hover()
    expect_highlighted(A)
    leave()
    expect_highlighted(None)
    expect_dot_on(B, hover_b())
    expect_highlighted(B)
    # A notice moves the chart from under the resting pointer, so the hover goes rather than leave its readout where the chart was.
    alerts.pop().fulfill(
        json=[
            {"name": "Disk", "summary": "Low", "active_at": "2026-12-21T00:00:00Z"},
        ]
    )
    expect(page.locator(".notice")).to_be_visible()
    expect(page.locator(".kymo-tip")).to_be_hidden()
    expect_highlighted(None)
    page.locator(".notice-button").click()
    expect(page.locator(".notice")).to_have_count(0)
    leave()

    # Keep A: neither row hover nor chart hover, nor leaving them, moves it.
    keep(A)
    expect_alpha(A, 1)
    expect_alpha(B, 0.25)
    row_b.hover()
    render_turn(page)
    expect_highlighted(A)
    assert row_a.evaluate("el => el.classList.contains('sidebar-run-hl')")
    assert not row_b.evaluate("el => el.classList.contains('sidebar-run-hl')")
    # Where B's sample is nearest, the dot still goes to A's, and the readout marks A.
    expect_dot_on(A, hover_b())
    expect_highlighted(A)
    leave()
    render_turn(page)
    expect_highlighted(A)
    expect_alpha(B, 0.25)

    # A maximized chart keeps its hover while the grid behind it changes, which moves nothing in it.
    page.get_by_title("Maximize", exact=True).click()
    page.locator(".maximize-overlay .u-over").wait_for()
    page.locator("main .u-over").wait_for(state="detached")
    panels = page.get_by_placeholder("Filter panels", exact=True)
    panels.focus()
    idx = hover_b()
    page.keyboard.type("train")
    expect(page.locator('.section[data-section-id="logs"]')).to_have_count(0)
    render_turn(page)
    expect_dot_on(A, idx)
    panels.fill("")
    page.locator(".maximize-overlay").get_by_title("Close", exact=True).click()
    page.locator("main .u-over").wait_for()

    # Hiding the kept run keeps it, and the header shows its padlock; its chart, now without it, is undimmed until it shows again.
    row_a.locator(".run-marker-toggle").click()
    expect_alpha(A, None)
    expect_alpha(B, 1)
    expect(row_a.locator(".run-kept-clear")).to_have_count(1)
    expect(page.locator(".sidebar-kept-clear")).to_have_count(1)
    expect_highlighted(A)
    row_a.locator(".run-marker-toggle").click()
    expect_kept(A)
    expect_alpha(A, 1)
    expect_alpha(B, 0.25)
    # Bulk mode keeps it highlighted. A listed kept run shown on charts has no padlock there; a hidden one's row has none either, but the header's clears it.
    page.locator("#sidebar-trash-trigger").click()
    expect(page.locator(".sidebar-trash-mode")).to_have_count(1)
    expect(
        page.locator(".run-kept-clear, .sidebar-kept-clear, .sidebar-kept-slot")
    ).to_have_count(0)
    page.locator(".sidebar-trash-cancel").click()
    row_a.locator(".run-marker-toggle").click()
    expect(page.locator(".run-kept-clear, .sidebar-kept-clear")).to_have_count(2)
    expect(page.locator(".sidebar-kept-slot")).to_have_count(0)
    page.locator("#sidebar-trash-trigger").click()
    expect(page.locator(".sidebar-trash-mode")).to_have_count(1)
    expect(page.locator(".run-kept-clear")).to_have_count(0)
    expect(page.locator(".sidebar-kept-clear")).to_have_count(1)
    expect_highlighted(A)
    page.locator(".sidebar-kept-clear").click()
    page.wait_for_function("window.__kymo_keptMatch === null", timeout=10_000)
    expect(page.locator(".sidebar-kept-clear")).to_have_count(0)
    page.locator(".sidebar-trash-cancel").click()
    expect(page.locator(".sidebar-trash-mode")).to_have_count(0)
    expect_kept(None)
    row_a.locator(".run-marker-toggle").click()
    expect_alpha(A, 1)
    keep(A)

    # Another row's Keep moves the kept run there.
    keep(B)
    expect_alpha(A, 0.25)

    # A run page pauses it, with no run list to show or clear it there; the dashboard gets it back.
    row_a.locator(".run-details-link").click()
    page.wait_for_url(lambda url: url != project_url, timeout=10_000)
    expect_kept(None)
    page.go_back()
    page.wait_for_selector(".sidebar-run", timeout=30_000)
    expect_highlighted(B)
    expect_kept(B)
    # But its run leaving the list while a run page shows clears it, and its restore brings it back unkept. The run page's chart names A as the run list does (GetRun names it by its id), so a name for A in each reply shows the dashboard took that reply: B is back before the run list mounts again, which must find nothing kept.
    row_a.locator(".run-details-link").click()
    page.wait_for_url(lambda url: url != project_url, timeout=10_000)
    for runs, name in (([A, C], "without-b"), (list(RUNS), "with-b")):
        fixture.names[A] = name
        relist(runs)
        page.wait_for_function(
            f"name => ({CHART})()?.__kymo_hl.names.includes(name)",
            arg=name,
            timeout=20_000,
        )
    fixture.names.clear()
    page.go_back()
    expect(row_b).to_have_count(1)
    expect_kept(None)
    keep(B)

    # A run-list refresh that still lists it, at another place, keeps it; the order it lists the runs in shows it landed.
    relist([*RUNS[1:], RUNS[0]])
    expect(page.locator(".sidebar-run").first).to_have_attribute("data-run-id", B)
    render_turn(page)
    expect_kept(B)

    # The run leaving the run list (trashed elsewhere) clears it: a restore brings it back unkept, and hover moves the highlight again.
    relist([run for run in RUNS if run != B])
    expect(row_b).to_have_count(0)
    expect_kept(None)
    relist(list(RUNS))
    expect(row_b).to_have_count(1)
    expect_kept(None)
    # Off the rows, which the relists reordered under the pointer.
    leave()
    expect_highlighted(None)
    row_b.hover()
    expect_highlighted(B)
    keep(B)

    # With its row filtered out, the header's padlock clears it; hover then moves the highlight again.
    field = page.locator(".sidebar-filter")
    field.fill("no run matches this filter")
    expect(row_b).to_have_count(0)
    page.locator(".sidebar-kept-clear").click()
    expect_highlighted(None)
    expect(page.locator(".sidebar-kept-clear")).to_have_count(0)
    field.fill("")
    expect_kept(None)
    row_a.hover()
    expect_highlighted(A)
    # A keyboard press there clears it too, and focus, which went with the padlock, moves to the filter.
    keep(A)
    field.fill("no run matches this filter")
    page.locator(".sidebar-kept-clear").focus()
    page.keyboard.press("Enter")
    expect(field).to_be_focused()
    field.fill("")
    expect_kept(None)

    # So do its row's Clear highlight and its row's padlock. The pointer then rests on that row, which Chromium highlights at once, as hover; WebKit waits for a move.
    for clear in (
        lambda: press_menu_item(row_a, "Clear highlight"),
        lambda: row_a.locator(".run-kept-clear").click(),
    ):
        keep(A)
        clear()
        expect_kept(None)
        row_b.hover()
        expect_highlighted(B)
    # A keyboard press on its row's padlock clears it too, focus moving to that row's dots. With the pointer resting where B's sample is nearest, the chart re-reads at once, so B takes the highlight, the dot and the readout without a move.
    keep(A)
    idx = hover_b()
    expect_highlighted(A)
    row_a.locator(".run-kept-clear").focus()
    page.keyboard.press("Enter")
    expect_kept(None)
    expect(row_a.locator(".run-overflow-trigger")).to_be_focused()
    expect_highlighted(B)
    expect_dot_on(B, idx)
    # Focus on one padlock goes with the keep when the other clears it: the row's, focused, as the header's is clicked, moves to the header's heir.
    keep(A)
    row_a.locator(".run-marker-toggle").click()
    row_a.locator(".run-kept-clear").focus()
    page.locator(".sidebar-kept-clear").click()
    expect_kept(None)
    expect(field).to_be_focused()
    row_a.locator(".run-marker-toggle").click()

    # An inline rename leaves the row no padlock, and Escape brings it back.
    keep(A)
    press_menu_item(row_a, "Rename")
    expect(row_a.locator(".run-name-inline-input")).to_have_count(1)
    expect(row_a.locator(".run-kept-clear")).to_have_count(0)
    page.keyboard.press("Escape")
    expect(row_a.locator(".run-name-inline-input")).to_have_count(0)
    expect_kept(A)

    # Leaving the project drops it, and a pointer resting on a chart leaves nothing highlighted: the Projects page, reached from the keyboard, and back find nothing kept.
    hover_b()
    expect_highlighted(A)
    page.locator(".navbar-brand").focus()
    page.keyboard.press("Enter")
    page.wait_for_url(lambda url: url != project_url, timeout=10_000)
    expect_kept(None)
    expect_highlighted(None)
    page.go_back()
    page.wait_for_selector(".sidebar-run", timeout=30_000)
    expect_kept(None)

    # So does a reload, and hover moves the highlight again.
    keep(A)
    page.reload(wait_until="domcontentloaded")
    page.wait_for_selector(".sidebar-run", timeout=30_000)
    expect_kept(None)
    expect_highlighted(None)
    row_b.hover()
    expect_highlighted(B)

    # Keeping a run ends a drag, as the padlock's place it adds can rewrap a narrow header under the held pointer: with a press held on A's marker, a keyboard Keep on B, then a move across B to C's marker, changes neither.
    shown_before = shown_map()
    marker = row_a.locator(".run-marker-toggle").bounding_box()
    page.mouse.move(
        marker["x"] + marker["width"] / 2, marker["y"] + marker["height"] / 2
    )
    page.mouse.down()
    render_turn(page)
    row_b.locator(".run-overflow-trigger").focus()
    page.keyboard.press("Enter")
    row_b.locator(".run-overflow-menu:popover-open").get_by_role(
        "button", name="Keep highlighted", exact=True
    ).focus()
    page.keyboard.press("Enter")
    expect_kept(B)
    marker = page.locator(
        f'.sidebar-run[data-run-id="{C}"] .run-marker-toggle'
    ).bounding_box()
    page.mouse.move(
        marker["x"] + marker["width"] / 2, marker["y"] + marker["height"] / 2, steps=4
    )
    page.mouse.up()
    render_turn(page)
    assert shown_map() == {**shown_before, A: not shown_before[A]}, (
        f"the drag went on past the Keep: {shown_before} to {shown_map()}"
    )
    row_a.locator(".run-marker-toggle").click()
    press_menu_item(row_b, "Clear highlight")
    expect_kept(None)

    # With same-name grouping on, keeping A lifts its name's group: A alone, then, once A is renamed to B's name (here from elsewhere), A and B, and back to A alone after another rename. The third run stays dimmed: a stale or wrong name would find no group on the chart and leave it undimmed.
    page.evaluate(
        "localStorage.setItem('kymo_user_config_v1', JSON.stringify({highlight_same_name: true}))"
    )
    page.reload(wait_until="domcontentloaded")
    page.wait_for_function(f"({CHART})() != null", timeout=30_000)
    keep(A)
    expect_alpha(B, 0.25)
    fixture.names[A] = B
    relist(list(RUNS))
    expect_alpha(A, 1)
    expect_alpha(B, 1)
    expect_alpha(C, 0.25)
    expect_kept(A)
    # The hover dot goes to the group's sample under the pointer, B's where it is nearest, and the readout marks the group; once the group is A alone, both go to A again.
    expect_dot_on(B, hover_b(), {A, B})
    leave()
    fixture.names.clear()
    relist(list(RUNS))
    expect_alpha(A, 1)
    expect_alpha(B, 0.25)
    expect_alpha(C, 0.25)
    expect_dot_on(A, hover_b())
    leave()
    page.evaluate("localStorage.removeItem('kymo_user_config_v1')")

    def header_state() -> dict:
        """The count's text, and in one snapshot the header's geometry: its height, the widths of its action, count and end group, and the first row's top."""
        return page.evaluate(
            """() => {
                const box = selector => document.querySelector(selector).getBoundingClientRect();
                return {
                    count: document.querySelector('.sidebar-meta').innerText,
                    geometry: [box('.sidebar-actions').height, box('.sidebar-actions > .btn-link').width, box('.sidebar-meta').width, box('.sidebar-actions-end').width, box('.sidebar-run').top],
                };
            }"""
        )

    def narrow_click(run: str) -> None:
        """Press `run`'s marker, move a pixel and release: the count changes at the press and stays changed, and the header's geometry never changes."""
        before = header_state()
        marker = page.locator(
            f'.sidebar-run[data-run-id="{run}"] .run-marker-toggle'
        ).bounding_box()
        x, y = marker["x"] + marker["width"] / 2, marker["y"] + marker["height"] / 2
        page.mouse.move(x, y)
        page.mouse.down()
        render_turn(page)
        page.mouse.move(x + 1, y, steps=2)
        during = header_state()
        page.mouse.up()
        render_turn(page)
        after = header_state()
        assert before["count"] != during["count"] == after["count"], (
            f"the count didn't change at the press: {before}, {during}, {after}"
        )
        assert before["geometry"] == during["geometry"] == after["geometry"], (
            f"the header's geometry changed: {before}, {during}, {after}"
        )

    def expect_shown(runs) -> None:
        shown = shown_map()
        assert shown == {run: run in runs for run in fixture.runs}, (
            f"shown on charts: {shown}"
        )

    def narrow(width: str, shown) -> None:
        """Reload with a sidebar `width`% of the window and `shown` on charts."""
        page.evaluate(
            "([width, key, shown]) => { localStorage.setItem('kymo_sidebar_w', width); localStorage.setItem(key, shown); }",
            [width, f"kymo_selected_runs_v2_{PROJECT}", json.dumps(shown)],
        )
        page.reload(wait_until="domcontentloaded")
        page.wait_for_selector(".sidebar-run", timeout=30_000)

    # A narrow header keeps its height through a click, so the rows stay under the pointer and the click changes its run alone. Hiding the kept run brings out the header's padlock, into the place the header held for it while the run was kept.
    narrow("10", list(RUNS))
    keep(B)
    narrow_click(B)
    expect_shown([A, C])
    expect(page.locator(".sidebar-kept-clear")).to_have_count(1)
    # Showing a run where every run is hidden turns the header's Show all listed into Hide all, which keeps the width the longer label needs.
    narrow("13", [])
    press_menu_item(row_b, "Keep highlighted")
    page.locator(".sidebar-filter").fill("scroll")
    expect(page.locator(".sidebar-actions > .btn-link")).to_have_text("Show all listed")
    expect_shown([])
    narrow_click(A)
    expect_shown([A])
    expect(page.locator(".sidebar-actions > .btn-link")).to_have_text("Hide all")
    # So does the header's action: its Hide all hides A, and turns back into Show all listed.
    before = header_state()
    page.locator(".sidebar-actions > .btn-link").click()
    expect(page.locator(".sidebar-actions > .btn-link")).to_have_text("Show all listed")
    expect_shown([])
    assert header_state()["geometry"] == before["geometry"], (
        f"the action changed the header's geometry: {before}, {header_state()}"
    )
    # The count gaining a digit keeps its width too: ten runs, nine shown, then the tenth. The numeric chart's fixture knows only the first three runs, so it answers nothing here.
    fixture.numeric = False
    fixture.runs[:] = [*RUNS, *(f"digit-run-{i}" for i in range(7))]
    narrow("10", fixture.runs[:9])
    narrow_click(fixture.runs[9])
    expect_shown(fixture.runs)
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
    print("highlight fences passed")


if __name__ == "__main__":
    main()
