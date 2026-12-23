"""Browser fences for the Trash page, using an RPC fixture it answers itself (no backend).

Restoring a row keeps the rows after it, and the focus on its Restore moves to the next row's (docs/run-deletion-ui.md), as it does when a refresh drops a focused row; a Restore that fails keeps focus, and one whose row a refresh drops while it is pending still finishes. Load more keeps focus while it is busy, can take it then, and hands it on when a refresh ends the list. No reply takes focus from a reader who has clicked away. Run against a configured frontend:
    python trash_page_fences.py http://127.0.0.1:8080/ --browser webkit
"""

import argparse
from bisect import bisect_right
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

from fences_common import encode_response, render_turn, request_frame, route_fixture
from text_scroll_fences import pb, wait_until

PROJECT = "trash-fence"
ALL = ("run-a", "run-b", "run-c", "run-d")
# Over two of the page's 100-run pages.
MANY = tuple(f"run-{i:03}" for i in range(205))


class Trash:
    """The page's RPCs, answered locally: listings of `trashed` in the pages asked for (each request's cursor goes into `cursors`; `expired` runs list as Expired, so the page disables their Restore), lookups of single runs, restores (each takes its run out of `trashed`, unless `refuse` is set) and pushes. The next reply to the RPC `hold` names waits for `reply()`."""

    def __init__(self, runs=ALL, expired=()) -> None:
        self.trashed = set(runs)
        self.expired = set(expired)
        self.cursors = []
        self.errors = []
        self.version = 1
        self.refuse = False
        self.hold = None
        self.held = None

    def connect(self, socket) -> None:
        self.socket = socket
        socket.on_message(lambda message: self.on_message(socket, message))

    def on_message(self, socket, message) -> None:
        ident, path, payload = request_frame(message, urlsplit(socket.url).path)
        method = path.rsplit("/", 1)[-1]
        if path == "/kymo.push/control":
            return
        if method == "ListTrash":
            request = pb.ListTrashRequest.FromString(payload)
            listed = sorted(self.trashed)
            if request.run_ids:
                page = [run for run in listed if run in request.run_ids]
                more = False
            else:
                cursor = request.after.run_id
                self.cursors.append(cursor)
                start = bisect_right(listed, cursor)
                page = listed[start : start + request.page_size]
                more = start + len(page) < len(listed)
            rows = [
                pb.RunRecord(
                    run=pb.RunInfo(project_id=PROJECT, run_id=run, run_name=run),
                    state=pb.RUN_LIFECYCLE_STATE_EXPIRED
                    if run in self.expired
                    else pb.RUN_LIFECYCLE_STATE_TRASHED,
                )
                for run in page
            ]
            response = pb.ListTrashResponse(
                runs=rows, global_version=self.version, total_count=len(listed)
            )
            if more:
                response.next.run_id = page[-1]
        elif method == "RestoreRun" and self.refuse:
            response = pb.RestoreRunResponse(
                outcome=pb.RESTORE_RUN_OUTCOME_ERROR, error="database busy"
            )
        elif method == "RestoreRun":
            self.trashed.remove(pb.RestoreRunRequest.FromString(payload).run_id)
            response = pb.RestoreRunResponse(outcome=pb.RESTORE_RUN_OUTCOME_RESTORED)
        else:
            self.errors.append(f"unexpected RPC {path}")
            socket.send(encode_response(ident, b"trash fence: unexpected RPC", code=12))
            return
        reply = encode_response(ident, response.SerializeToString())
        if method == self.hold:
            self.hold, self.held = None, reply
        else:
            socket.send(reply)

    def push(self) -> None:
        self.version += 1
        event = pb.RunVersionsEvent(global_version=self.version)
        self.socket.send(encode_response(0, event.SerializeToString()))

    def reply(self) -> None:
        self.socket.send(self.held)
        self.held = None


def open_trash(page, url: str, trash: Trash):
    page.on("pageerror", lambda error: trash.errors.append(f"page error: {error}"))
    route_fixture(page, trash.connect)
    page.goto(url.rstrip("/") + "/trash", wait_until="domcontentloaded")
    rows = page.locator("tr.trash-run")
    expect(rows).to_have_count(min(len(trash.trashed), 100))
    return rows


def restore_of(page, run: str):
    return page.locator(f'tr.trash-run[data-run-id="{run}"] .trash-run-action button')


def restore_keeps_the_rows_after(page, url: str) -> None:
    trash = Trash()
    rows = open_trash(page, url, trash)
    following = restore_of(page, "run-c").element_handle()
    restore_of(page, "run-b").press("Enter")
    expect(rows).to_have_count(len(ALL) - 1)
    expect(restore_of(page, "run-c")).to_be_focused()
    assert following.evaluate("e => e === document.activeElement"), (
        "restoring a row rebuilt the one after it"
    )
    # A refresh that drops the focused row, restored elsewhere, hands its focus on too: past the last row, to the one before.
    restore_of(page, "run-d").focus()
    trash.trashed.remove("run-d")
    trash.push()
    expect(rows).to_have_count(len(ALL) - 2)
    expect(restore_of(page, "run-c")).to_be_focused()
    assert not trash.errors, trash.errors
    page.close()


def a_failed_restore_keeps_focus(page, url: str) -> None:
    trash = Trash()
    rows = open_trash(page, url, trash)
    trash.refuse = True
    restore_of(page, "run-b").press("Enter")
    expect(page.locator(".trash-action-message")).to_have_text("database busy")
    expect(restore_of(page, "run-b")).to_be_enabled()
    expect(restore_of(page, "run-b")).to_be_focused()
    expect(rows).to_have_count(len(ALL))
    assert not trash.errors, trash.errors
    page.close()


def restore_outlives_its_row(page, url: str) -> None:
    """A Restore's task belongs to the page, not its row, so a refresh that drops the row while the request is pending leaves it running: focus moves on with the refresh, the reply still announces the restore, and the run, trashed again, can be restored again."""
    trash = Trash()
    open_trash(page, url, trash)
    row = page.locator('tr.trash-run[data-run-id="run-b"]')
    restore = restore_of(page, "run-b")
    trash.hold = "RestoreRun"
    restore.press("Enter")
    wait_until(page, lambda: trash.held, "Restore sent no request")
    expect(restore).to_have_attribute("aria-disabled", "true")
    # The push refreshes the listing, which drops the row before the restore's reply lands.
    trash.push()
    expect(row).to_have_count(0)
    expect(restore_of(page, "run-c")).to_be_focused()
    trash.reply()
    expect(page.locator(".trash-action-message")).to_have_text("Run restored.")
    expect(restore_of(page, "run-c")).to_be_focused()
    trash.trashed.add("run-b")
    trash.push()
    expect(restore).to_have_text("Restore")
    assert not trash.errors, trash.errors
    page.close()


def a_held_key_restores_nothing(page, trash: Trash, restore, key: str) -> None:
    """`key`, held since Load more had focus, repeats on the Restore that focus moved to, even past a tap of Shift, then lifts."""
    expect(restore).to_be_focused()
    trashed = set(trash.trashed)
    page.keyboard.press("Shift")
    page.keyboard.down(key)
    page.keyboard.up(key)
    render_turn(page)
    expect(restore).to_be_focused()
    assert trash.trashed == trashed, f"holding {key} restored a run"


def load_more_keeps_focus(page, url: str) -> None:
    """Load more stays focused while its page loads, so Enter there again is ignored, not lost, and the next Enter loads the last page, whose first Restore takes focus."""
    trash = Trash(runs=MANY)
    rows = open_trash(page, url, trash)
    load = page.locator(".trash-load-more button")
    trash.hold = "ListTrash"
    load.press("Enter")
    wait_until(page, lambda: trash.held, "Load more asked for no page")
    expect(load).to_have_attribute("aria-disabled", "true")
    expect(load).to_be_focused()
    # Busy, it is as dim as Trash's disabled buttons, under the pointer too: an aria-disabled button is still :enabled.
    dim = page.locator(".trash-load-more").evaluate("e => getComputedStyle(e).color")
    expect(load).to_have_css("color", dim)
    load.hover()
    expect(load).to_have_css("color", dim)
    # The keyboard, not load.press, which would focus Load more first.
    page.keyboard.press("Enter")
    trash.reply()
    expect(rows).to_have_count(200)
    expect(load).to_be_enabled()
    expect(load).to_be_focused()
    page.keyboard.down("Enter")
    expect(rows).to_have_count(len(MANY))
    a_held_key_restores_nothing(page, trash, restore_of(page, MANY[200]), "Enter")
    assert trash.cursors == ["", MANY[99], MANY[199]], trash.cursors
    assert not trash.errors, trash.errors
    page.close()


def restore_hands_focus_to_busy_load_more(page, url: str) -> None:
    """With no other Restore left, a restored row hands focus to Load more while the refresh after it keeps Load more busy; the Enter held since Restore then loads no page."""
    trash = Trash(runs=MANY, expired=MANY[1:])
    open_trash(page, url, trash)
    load = page.locator(".trash-load-more button")
    trash.hold = "ListTrash"
    restore_of(page, MANY[0]).focus()
    page.keyboard.down("Enter")
    wait_until(page, lambda: trash.held, "the restore refreshed nothing")
    expect(load).to_have_attribute("aria-disabled", "true")
    expect(load).to_be_focused()
    trash.reply()
    expect(load).to_be_enabled()
    asked = len(trash.cursors)
    page.keyboard.down("Enter")
    page.keyboard.up("Enter")
    # A refresh that leaves Load more leaves its focus there.
    render_turn(page)
    expect(load).to_be_focused()
    assert len(trash.cursors) == asked, "the held Enter loaded a page"
    assert not trash.errors, trash.errors
    page.close()


def a_refresh_hands_on_focus(page, url: str) -> None:
    """A refresh hands on the focus of what it removes: a row's to the next one, even one it brings in from the next page, and Load more's, when the list ends, to the first new row after the rows shown or else the last usable Restore."""
    trash = Trash(runs=MANY)
    open_trash(page, url, trash)
    load = page.locator(".trash-load-more button")
    restore_of(page, MANY[99]).focus()
    trash.trashed.remove(MANY[99])
    trash.push()
    expect(restore_of(page, MANY[100])).to_be_focused()
    load.focus()
    trash.trashed -= set(MANY[:10]) | set(MANY[105:])
    # Listed first, as a newly trashed run is.
    trash.trashed.add("newest")
    trash.push()
    expect(load).to_have_count(0)
    expect(restore_of(page, MANY[101])).to_be_focused()
    trash.trashed = set(MANY)
    trash.push()
    load.focus()
    # Space activates on release, so holding it presses nothing yet.
    page.keyboard.down("Space")
    trash.trashed -= set(MANY[100:])
    trash.push()
    expect(load).to_have_count(0)
    a_held_key_restores_nothing(page, trash, restore_of(page, MANY[99]), "Space")
    assert not trash.errors, trash.errors
    page.close()


def a_click_away_keeps_replies_from_taking_focus(page, url: str) -> None:
    """Focus that a click on empty page space took off Load more, or off a Restore, stays off when the final page lands, or the row goes."""
    trash = Trash(runs=MANY[:105])
    rows = open_trash(page, url, trash)
    for hold, button, count in (
        ("ListTrash", page.locator(".trash-load-more button"), 105),
        ("RestoreRun", restore_of(page, MANY[1]), 104),
    ):
        trash.hold = hold
        button.press("Enter")
        wait_until(page, lambda: trash.held, f"{hold} was not asked for")
        page.get_by_role("heading", name="Trash", exact=True).click()
        trash.reply()
        expect(rows).to_have_count(count)
        render_turn(page)
        assert page.evaluate("document.activeElement === document.body"), hold
    assert not trash.errors, trash.errors
    page.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url")
    parser.add_argument(
        "--browser", choices=("chromium", "firefox", "webkit"), default="chromium"
    )
    args = parser.parse_args()
    with sync_playwright() as playwright:
        browser = getattr(playwright, args.browser).launch(headless=True)
        try:
            restore_keeps_the_rows_after(browser.new_page(), args.url)
            a_failed_restore_keeps_focus(browser.new_page(), args.url)
            restore_outlives_its_row(browser.new_page(), args.url)
            load_more_keeps_focus(browser.new_page(), args.url)
            a_click_away_keeps_replies_from_taking_focus(browser.new_page(), args.url)
            restore_hands_focus_to_busy_load_more(browser.new_page(), args.url)
            a_refresh_hands_on_focus(browser.new_page(), args.url)
        finally:
            browser.close()
    print(f"trash page fences passed ({args.browser})")


if __name__ == "__main__":
    main()
