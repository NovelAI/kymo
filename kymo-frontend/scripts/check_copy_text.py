"""Local browser probe for the compiled frontend; never run this in CI.

See ../../docs/copy-text-validation.md for setup and coverage.
"""

import argparse
import base64
import importlib.util
import json
import struct
import sys
import traceback
import zlib
from pathlib import Path
from urllib.parse import unquote, urlsplit

from playwright.sync_api import Browser, Error, Page, expect, sync_playwright

ROOT = Path(__file__).resolve().parents[2]
PROJECT = "copy-probe"
ORIGIN = "http://copy-probe.test"
LOOPBACK = ("127.0.0.1", "localhost", "::1")
TEXT = "  alpha bravo charlie\r\ndelta\tEND  "
CAPTION = "  caption bravo charlie\r\ndelta\tEND  "
LONG_CAPTIONS = [" ".join([word] * 600) for word in ("long", "next")]
PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
)


def protobuf():
    spec = importlib.util.spec_from_file_location(
        "kymo_pb2", ROOT / "python_client/kymo/_generated/kymo_pb2.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Fixture:
    def __init__(self, page: Page, args, *, mode="SelectIndex"):
        self.page, self.args, self.pb = page, args, protobuf()
        self.run_ids = [f"run-{index}" for index in range(2)]
        self.metrics = ["info/run_info", "images/sample"]
        self.blocked = []
        self.errors = []
        page.on("pageerror", lambda error: self.errors.append(str(error)))
        layout = {
            "format_version": 1,
            "project_chart_defaults": {"metadata_diff_only": False},
            "section_overrides": [
                {"key": name, "patch": {"collapsed": False, "max_columns": 1}}
                for name in ("info", "images")
            ],
            "rect_overrides": [
                {
                    "key": "images/sample",
                    "patch": {"options": {"cdn_display_mode": mode}},
                }
            ],
        }
        page.add_init_script(
            f"localStorage.setItem('kymo_layout_diff_{PROJECT}', {json.dumps(json.dumps(layout))});"
            "window.copyProbe = {copies: [], commands: [], calls: [], pending: []};"
            "window.addEventListener('copy', event => {"
            "  copyProbe.copies.push(event.clipboardData.getData('text/plain'));"
            "});"
            "const originalExec = document.execCommand.bind(document);"
            "document.execCommand = (...args) => {"
            " const ok = originalExec(...args);"
            " copyProbe.commands.push({ok, active: navigator.userActivation?.isActive});"
            " return ok;"
            "};"
        )
        page.route("**/*", self.http)
        page.route_web_socket("**/*", self.websocket)

    def run(self, run_id):
        return self.pb.RunInfo(
            project_id=PROJECT,
            run_id=run_id,
            run_name=f"Copy fixture {run_id}",
            ordinal=self.run_ids.index(run_id) + 1,
            created_at_ms=1_700_000_000_000,
            status=self.pb.RUN_STATUS_FINISHED,
            terminated_at_ms=1_700_000_001_000,
        )

    def websocket(self, socket):
        # A routed socket always opens, so the probe answers /grpc-ws2 too.
        if urlsplit(socket.url).path not in ("/grpc-ws", "/grpc-ws2"):
            # dx hot reload is unnecessary for a fixed-bundle probe.
            return
        socket.on_message(lambda frame: self.rpc(socket, frame))

    def rpc(self, socket, frame):
        request_id, length = struct.unpack_from("<IH", frame)
        # /grpc-ws2 marks a zlib body with the length's top bit, and only there does the server read it; raw replies are valid there.
        flag = 0x8000 if urlsplit(socket.url).path == "/grpc-ws2" else 0
        deflated, length = length & flag, length & ~flag
        if 6 + length > len(frame):
            # The server drops a frame whose path runs past its end, as a flagged length does on /grpc-ws.
            self.blocked.append("RPC frame: its path runs past its end")
            return
        method = frame[6 : 6 + length].decode().rsplit("/", 1)[-1]
        payload = frame[6 + length :]
        if deflated:
            # Exactly one complete zlib stream, as the server requires (zlib.decompress accepts trailing bytes). Recorded as blocked: Playwright only logs an exception raised in a socket handler.
            inflater = zlib.decompressobj()
            try:
                payload = inflater.decompress(payload)
            except zlib.error:
                payload = None
            if payload is None or not inflater.eof or inflater.unused_data:
                self.blocked.append(f"RPC {method}: not one complete zlib stream")
                return
        pb = self.pb
        if method == "control":
            return
        if method == "ListProjects":
            response = pb.ListProjectsResponse(project_ids=[PROJECT])
        elif method == "ListRuns":
            response = pb.ListRunsResponse(runs=[self.run(r) for r in self.run_ids])
        elif method == "GetRun":
            request = pb.GetRunRequest.FromString(payload)
            response = pb.GetRunResponse(
                run=pb.RunRecord(run=self.run(request.run_id), state=1)
            )
        elif method in ("ListMetrics", "ListRunSetMetrics"):
            response = pb.ListMetricsResponse(
                metrics=[
                    pb.MetricInfo(metric_name=m, metric_type=1) for m in self.metrics
                ]
            )
        elif method == "PollVersions":
            response = pb.PollVersionsResponse(
                global_version=1,
                project_version=1,
                run_versions={r: 1 for r in self.run_ids},
            )
        elif method == "QueryCdnKeys":
            request = pb.QueryCdnKeysRequest.FromString(payload)
            response = pb.QueryCdnKeysResponse(
                series=[
                    pb.CdnSeries(
                        project_id=PROJECT,
                        run_id=r.run_id,
                        metric_name=r.metric_name,
                        entries=[
                            pb.CdnEntry(
                                step=0,
                                cdn_key=f"probe/{r.run_id}/{r.metric_name}/1.json",
                            )
                        ],
                    )
                    for r in request.refs
                ]
            )
        else:
            self.blocked.append(f"RPC {method}")
            socket.send(struct.pack("<IB", request_id, 12) + b"not in probe")
            return
        socket.send(struct.pack("<IB", request_id, 0) + response.SerializeToString())

    def http(self, route):
        parsed = urlsplit(route.request.url)
        path = unquote(parsed.path)
        headers = {"access-control-allow-origin": "*"}
        if parsed.hostname in ("fonts.googleapis.com", "fonts.gstatic.com"):
            route.fulfill(body="", content_type="text/css")
        elif path == "/alerts":
            route.fulfill(json=[], headers=headers)
        elif path == "/cdn/probe/pixel.png":
            route.fulfill(body=PNG, content_type="image/png", headers=headers)
        elif path.startswith("/cdn/probe/") and path.endswith(".json"):
            if "/info/run_info/" in path:
                data = {
                    "original": TEXT,
                    "empty": "",
                    "boolean": True,
                    "true_string": "true",
                    "array": [1, "two"],
                }
                manifest = {"class": "metadata", "data": data}
            else:
                manifest = {
                    "class": "image_gallery",
                    "items": [
                        {"resource": "probe/pixel.png", "caption": CAPTION},
                        {"resource": "probe/pixel.png", "caption": "second caption"},
                        {"resource": "probe/pixel.png", "caption": LONG_CAPTIONS[0]},
                        {"resource": "probe/pixel.png", "caption": LONG_CAPTIONS[0]},
                        {"resource": "probe/pixel.png", "caption": LONG_CAPTIONS[1]},
                        {"resource": "probe/pixel.png", "caption": ""},
                        {"resource": "probe/pixel.png"},
                    ],
                }
            route.fulfill(json=manifest, headers=headers)
        elif parsed.hostname in ("copy-probe.test", *LOOPBACK):
            route.continue_()
        else:
            self.blocked.append(route.request.url)
            route.abort()

    def open(self, *, secure=False):
        origin = self.args.url.rstrip("/") if secure else ORIGIN
        self.page.goto(f"{origin}/{PROJECT}", wait_until="domcontentloaded")
        try:
            self.page.locator(".metadata-copy-value").first.wait_for(timeout=20_000)
        except Error as error:
            raise AssertionError(
                f"fixture failed: {self.page.locator('#main').inner_text()[:2000]}; errors={self.errors}; blocked={self.blocked}"
            ) from error
        assert self.page.evaluate("isSecureContext") is secure
        if not secure:
            assert self.page.evaluate("typeof navigator.clipboard") == "undefined"

    def assert_clean(self):
        assert not self.blocked, self.blocked
        assert not self.errors, self.errors


def clear_selection(page):
    page.evaluate("getSelection().removeAllRanges()")


def copies(page):
    return page.evaluate("copyProbe.copies")


def wait_for_copy(page, before):
    page.wait_for_function("count => copyProbe.copies.length > count", arg=before)


def metadata(page, key):
    return (
        page.locator(".metadata-row")
        .filter(has=page.locator(".metadata-key-cell", has_text=key))
        .locator(".metadata-copy-value")
        .first
    )


def select_range(target, start, end):
    target.evaluate(
        """(element, [start, end]) => {
            const range = document.createRange();
            const text = document.createTreeWalker(element, NodeFilter.SHOW_TEXT).nextNode();
            range.setStart(text, start); range.setEnd(text, end);
            getSelection().removeAllRanges(); getSelection().addRange(range);
        }""",
        [start, end],
    )


def char_point(target, offset):
    return target.evaluate(
        """(element, offset) => {
            const range = document.createRange();
            const text = document.createTreeWalker(element, NodeFilter.SHOW_TEXT).nextNode();
            range.setStart(text, offset);
            range.setEnd(text, offset + 1);
            const rect = range.getBoundingClientRect();
            // Whole pixels, as a mouse at device scale 1 reports: Chromium selects nothing on a drag whose fractional press point truncates to the other side of a character's midpoint.
            return {x: Math.round(rect.x + rect.width / 2), y: Math.round(rect.y + rect.height / 2)};
        }""",
        offset,
    )


def selection_checks(page, target, value):
    page.bring_to_front()
    # Chromium autoscrolls a selection drag within 20px of a scroller's edge, where scroll_into_view_if_needed can leave the target.
    target.evaluate("element => element.scrollIntoView({block: 'center'})")
    clear_selection(page)
    previous = copies(page)
    # The drag's release is a click on the control, which must see the selection and not copy.
    target.evaluate(
        """element => {
            copyProbe.clicks = 0;
            copyProbe.countClick = () => copyProbe.clicks++;
            element.addEventListener('click', copyProbe.countClick, true);
        }"""
    )
    start, end = char_point(target, 3), char_point(target, 14)
    page.mouse.move(**start)
    page.mouse.down()
    page.wait_for_timeout(100)
    page.mouse.move(**end, steps=15)
    page.wait_for_timeout(100)
    page.mouse.up()
    clicks = target.evaluate(
        """element => {
            element.removeEventListener('click', copyProbe.countClick, true);
            return copyProbe.clicks;
        }"""
    )
    selected = page.evaluate("getSelection().toString()")
    # Most of the 11 dragged characters: an engine's selection may start or end one character off.
    assert len(selected) >= 9 and selected in target.text_content(), (
        f"native drag selected {selected!r}"
    )
    assert clicks == 1, f"the drag ended in {clicks} clicks on the control"
    assert copies(page) == previous, "drag selection overwrote clipboard"
    page.keyboard.press("ControlOrMeta+C")
    assert len(copies(page)) == len(previous) + 1, "native selection copy did not fire"
    previous = copies(page)
    page.mouse.click(**char_point(target, 10))
    assert page.evaluate("getSelection().isCollapsed"), (
        "click did not dismiss selection"
    )
    assert copies(page)[len(previous) :] == [value], (
        "selection-dismiss click did not copy the whole value"
    )
    select_range(target, 3, 8)
    previous = copies(page)
    page.mouse.click(**char_point(target, 17))
    assert page.evaluate("getSelection().isCollapsed"), (
        "click elsewhere did not dismiss selection"
    )
    assert copies(page)[len(previous) :] == [value], (
        "click elsewhere in the value did not copy the whole value"
    )
    # Adjusting a selection is not dismissing it.
    select_range(target, 3, 14)
    previous = copies(page)
    page.keyboard.down("Shift")
    page.mouse.click(**char_point(target, 8))
    page.keyboard.up("Shift")
    assert page.evaluate("getSelection().toString()"), (
        "shift-click cleared the selection"
    )
    assert copies(page) == previous, "shift-click copied the whole value"
    clear_selection(page)
    word = char_point(target, 10)
    page.mouse.dblclick(**word)
    previous = copies(page)
    page.mouse.down(click_count=3)
    page.mouse.up(click_count=3)
    assert page.evaluate("getSelection().toString()"), (
        "triple-click cleared the selection"
    )
    assert copies(page) == previous, "triple-click copied the whole value"
    # Double-click selects a word; only its first click may copy.
    clear_selection(page)
    page.mouse.dblclick(**word)
    assert page.evaluate("getSelection().toString()").strip(), (
        "double-click selected nothing"
    )
    assert len(copies(page)) == len(previous) + 1
    clear_selection(page)


def pointer_copy(page, target, value):
    clear_selection(page)
    target.scroll_into_view_if_needed()
    before = len(copies(page))
    box = target.bounding_box()
    page.mouse.move(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)
    page.mouse.down()
    assert len(copies(page)) == before, "copy fired on press before release"
    page.mouse.up()
    wait_for_copy(page, before)
    assert copies(page)[before:] == [value]
    assert page.locator("textarea").count() == 0


def keyboard_checks(page, target, value):
    target.focus()
    # A foreign selection must not disable deliberate keyboard activation.
    page.evaluate(
        """() => {
            const range = document.createRange();
            range.selectNodeContents(document.querySelector('.metadata-key-cell'));
            getSelection().removeAllRanges(); getSelection().addRange(range);
        }"""
    )
    for key in ("Enter", "Space"):
        before = len(copies(page))
        scroll = page.evaluate("scrollY")
        target.press(key)
        wait_for_copy(page, before)
        assert copies(page)[before:] == [value]
        expect(target).to_be_focused()
        assert page.evaluate("scrollY") == scroll
        before = len(copies(page))
        page.keyboard.down(key)
        page.keyboard.down(key)
        page.keyboard.up(key)
        wait_for_copy(page, before)
        assert copies(page)[before:] == [value], "held key copied repeatedly"
    clear_selection(page)


def controlled_clipboard(page):
    page.evaluate(
        """() => Object.defineProperty(navigator, 'clipboard', {
            configurable: true,
            value: {writeText(text) {
                copyProbe.calls.push(text);
                const attempt = {};
                const promise = new Promise((resolve, reject) => Object.assign(attempt, {resolve, reject}));
                attempt.settled = promise.then(() => {}, () => {});
                copyProbe.pending.push(attempt);
                return promise;
            }}
        })"""
    )


def finish_copy(page, index, *, ok):
    page.evaluate(
        """async ({index, ok}) => {
            const attempt = copyProbe.pending[index];
            if (ok) attempt.resolve(); else attempt.reject(new Error('denied'));
            await attempt.settled;
            await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
        }""",
        {"index": index, "ok": ok},
    )


def async_checks(page, target):
    controlled_clipboard(page)
    clear_selection(page)
    newer = metadata(page, "boolean")
    target.click()
    page.wait_for_function("copyProbe.pending.length === 1")
    newer.click()
    page.wait_for_function("copyProbe.pending.length === 2")
    assert page.evaluate("copyProbe.calls") == [TEXT, "true"]
    finish_copy(page, 1, ok=True)
    commands = page.evaluate("copyProbe.commands.length")
    finish_copy(page, 0, ok=False)
    assert page.evaluate("copyProbe.commands.length") == commands, (
        "older rejection overwrote a newer successful copy"
    )

    results = []
    for delay in (100, 5500):
        page.evaluate("copyProbe.pending = []")
        target.click()
        page.wait_for_function("copyProbe.pending.length === 1")
        before = len(copies(page))
        commands = page.evaluate("copyProbe.commands.length")
        page.evaluate(
            "delay => setTimeout(() => copyProbe.pending[0].reject(new Error('late')), delay)",
            delay,
        )
        page.wait_for_function(
            "count => copyProbe.commands.length > count",
            arg=commands,
            timeout=delay + 3000,
        )
        # Report the real fallback outcome after user activation expires.
        assert page.evaluate("copyProbe.commands.length") == commands + 1
        result = page.evaluate("index => copyProbe.commands[index]", commands)
        assert len(copies(page)) - before == int(result["ok"])
        assert page.locator("textarea").count() == 0
        results.append({"delay_ms": delay, **result})
    return results


def sidebar_copy(page, index):
    name = f"Copy fixture run-{index}"
    page.get_by_role("button", name=f"More actions for {name}", exact=True).click()
    item = page.get_by_role(
        "dialog", name=f"Actions for {name}", exact=True
    ).get_by_role("button", name="Copy run name", exact=True)
    item.click()


def sidebar_checks(page):
    controlled_clipboard(page)
    page.evaluate("copyProbe.pending = []; copyProbe.calls = []")
    toast = page.locator(".run-copy-feedback")
    sidebar_copy(page, 0)
    page.wait_for_function("copyProbe.pending.length === 1")
    sidebar_copy(page, 1)
    page.wait_for_function("copyProbe.pending.length === 2")
    assert page.evaluate("copyProbe.calls") == [
        "Copy fixture run-0",
        "Copy fixture run-1",
    ]
    finish_copy(page, 1, ok=True)
    commands = page.evaluate("copyProbe.commands.length")
    finish_copy(page, 0, ok=False)
    assert page.evaluate("copyProbe.commands.length") == commands, (
        "older sidebar rejection overwrote a newer successful copy"
    )
    assert toast.inner_text() == "", "sidebar copy showed a message"


def caption_navigation(page):
    slider = page.get_by_role("slider", name="Image index")
    caption = page.locator(".cdn-caption").first
    caption.focus()
    caption.evaluate("element => window.copyProbe.captionNode = element")
    slider.evaluate(
        "e => {e.value = '1'; e.dispatchEvent(new Event('input', {bubbles: true}));}"
    )
    expect(caption).to_have_text("second caption")
    assert caption.evaluate("e => e === copyProbe.captionNode")
    expect(caption).to_be_focused()
    slider.evaluate(
        "e => {e.value = '0'; e.dispatchEvent(new Event('input', {bubbles: true}));}"
    )


def preview_checks(page):
    """The full-size preview's caption is text to read, scroll and select, and its button copies it."""
    page.locator(".cdn-image-item img").first.click()
    preview = page.locator(".cdn-lightbox")
    caption = preview.locator(".cdn-lightbox-caption")
    button = preview.locator('button[title="Copy caption"]')

    def button_copy(value):
        before = len(copies(page))
        button.hover()
        page.mouse.down()
        wait_for_copy(page, before)
        page.mouse.up()
        assert copies(page)[before:] == [value]
        expect(button).to_have_attribute("aria-label", "Caption copied")
        # The presses that move the preview must not have to bring focus back.
        expect(preview).to_be_focused()

    assert "\n" in caption.inner_text(), "the caption's line break doesn't show"
    # Clicks, a double-clicked word included, copy nothing.
    before = copies(page)
    caption.click()
    page.mouse.dblclick(**char_point(caption, 10))
    assert page.evaluate("getSelection().toString()").strip()
    caption.click()
    assert copies(page) == before
    # A selection dragged backwards keeps its direction.
    ends = "() => { const s = getSelection(); return [s.anchorOffset, s.focusOffset]; }"
    page.mouse.move(**char_point(caption, 15))
    page.mouse.down()
    page.mouse.move(**char_point(caption, 5), steps=8)
    page.mouse.up()
    anchor, focus = page.evaluate(ends)
    assert anchor > focus
    button_copy(CAPTION)
    assert page.evaluate(ends) == [anchor, focus]
    # The check mark goes, and a copy that fails shows none.
    expect(button).to_have_attribute("aria-label", "Copy caption")
    page.evaluate(
        "copyProbe.exec = document.execCommand; document.execCommand = () => false"
    )
    button.click()
    page.wait_for_timeout(100)
    # Not expect(), which would wait a wrong check mark out.
    assert button.get_attribute("aria-label") == "Copy caption"
    page.evaluate("document.execCommand = copyProbe.exec")
    page.keyboard.press("ArrowRight")
    expect(caption).to_have_text("second caption")
    button_copy("second caption")
    # A long caption scrolls and copies whole. The same one on the next image keeps its place and check mark, and another starts at its top without one.
    page.keyboard.press("ArrowRight")
    expect(caption).to_have_text(LONG_CAPTIONS[0])
    # Clicked, not hovered: browsers can make a scroller focusable, and button_copy checks that the preview kept focus.
    caption.click()
    page.mouse.wheel(0, 60)
    expect(caption).not_to_have_js_property("scrollTop", 0)
    button_copy(LONG_CAPTIONS[0])
    position = preview.locator(".cdn-lightbox-position")
    shown = position.inner_text()
    page.keyboard.press("ArrowRight")
    expect(position).not_to_have_text(shown)
    assert button.get_attribute("aria-label") == "Caption copied"
    expect(caption).not_to_have_js_property("scrollTop", 0)
    page.keyboard.press("ArrowRight")
    expect(caption).to_have_text(LONG_CAPTIONS[1])
    expect(caption).to_have_js_property("scrollTop", 0)
    assert button.get_attribute("aria-label") == "Copy caption"
    # Past the empty caption to the image without one.
    page.keyboard.press("ArrowRight")
    page.keyboard.press("ArrowRight")
    expect(caption).to_have_count(0)
    expect(button).to_have_count(0)
    expect(preview).to_be_focused()
    page.keyboard.press("Escape")
    expect(preview).to_have_count(0)


def run_checks(browser: Browser, args):
    for mode in ("SelectIndex", "GroupByRun", "Interleaved"):
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        try:
            fixture = Fixture(page, args, mode=mode)
            fixture.open()
            original = metadata(page, "original")
            expect(original).to_have_attribute("tabindex", "0")
            expect(original).to_have_attribute("role", "button")
            # Its whitespace shows JSON-quoted, and copies raw.
            assert original.text_content() == json.dumps(TEXT)
            pointer_copy(page, original, TEXT)
            empty = metadata(page, "empty")
            expect(empty).to_have_text('""')
            pointer_copy(page, empty, "")
            true_string = metadata(page, "true_string")
            expect(true_string).to_have_text('"true"')
            pointer_copy(page, true_string, "true")
            selection_checks(page, original, TEXT)
            caption = page.locator(".cdn-caption").first
            caption.scroll_into_view_if_needed()
            expect(caption).to_have_attribute("tabindex", "0")
            pointer_copy(page, caption, CAPTION)
            selection_checks(page, caption, CAPTION)
            keyboard_checks(page, caption, CAPTION)
            caption.focus()
            page.keyboard.press("Shift+Tab")
            page.keyboard.press("Tab")
            expect(caption).to_be_focused()
            assert caption.evaluate("e => getComputedStyle(e).outlineStyle") != "none"
            if mode == "SelectIndex":
                caption_navigation(page)
                before = len(copies(page))
                sidebar_copy(page, 0)
                wait_for_copy(page, before)
                assert copies(page)[-1] == "Copy fixture run-0"
                assert page.locator(".run-copy-feedback").inner_text() == ""
                assert page.locator("textarea").count() == 0
            else:
                pointer_copy(
                    page,
                    page.locator('.cdn-caption[aria-label="Copy empty text"]').first,
                    "",
                )
            # Its ArrowRight walks one run's images in turn only in this mode.
            if mode == "GroupByRun":
                preview_checks(page)
            fixture.assert_clean()
        finally:
            page.close()
    page = browser.new_page(viewport={"width": 1440, "height": 1000})
    try:
        fixture = Fixture(page, args)
        fixture.open(secure=True)
        late_rejection = async_checks(page, metadata(page, "original"))
        sidebar_checks(page)
        fixture.assert_clean()
    finally:
        page.close()
    return late_rejection


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8097")
    parser.add_argument(
        "--engines",
        nargs="+",
        choices=("chromium", "firefox", "webkit"),
        default=["chromium", "firefox", "webkit"],
    )
    parser.add_argument("--headed", action="store_true")
    args = parser.parse_args()
    if urlsplit(args.url).hostname not in LOOPBACK:
        parser.error("--url must point to a local dx server")
    failures = []
    with sync_playwright() as playwright:
        for engine in args.engines:
            try:
                # Proxying through the dx server lets the unresolvable copy-probe.test origin load the bundle with its URL intact.
                browser = getattr(playwright, engine).launch(
                    headless=not args.headed, timeout=30_000, proxy={"server": args.url}
                )
                try:
                    summary = {"engine": engine, "version": browser.version}
                    summary["late_rejection"] = run_checks(browser, args)
                    print(json.dumps(summary), flush=True)
                finally:
                    browser.close()
            except (Error, AssertionError, OSError, ValueError) as error:
                failures.append(engine)
                print(f"{engine}: {error}", file=sys.stderr, flush=True)
                traceback.print_exc()
    return bool(failures)


if __name__ == "__main__":
    raise SystemExit(main())
