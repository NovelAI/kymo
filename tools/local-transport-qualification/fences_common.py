"""Small, protobuf-independent helpers for browser qualification fixtures."""

import re
import struct
import zlib

# kymo's RPC socket, hosted or local, for `route_web_socket`: under dx serve, its development socket opens too.
RPC_SOCKET = re.compile(r"/(?:grpc-ws|trash/_kymo-grpc-ws-local-v1)")


def request_frame(frame: bytes, route: str = "/grpc-ws") -> tuple[int, str, bytes]:
    """Decode a request envelope from the socket at `route` (its URL path, /grpc-ws by default), inflating a compressed body; leave protobuf decoding to the caller. Only /grpc-ws2 reads the compression bit (the path length's top bit, REQUEST_DEFLATED in proto/ws_rpc.rs), as the server does: elsewhere it is part of the path length."""
    if not isinstance(frame, bytes) or len(frame) < 6:
        raise ValueError("invalid RPC request frame")
    request_id, path_len = struct.unpack_from("<IH", frame)
    flag = 0x8000 if route == "/grpc-ws2" else 0
    deflated, path_len = path_len & flag, path_len & ~flag
    if path_len == 0 or len(frame) < 6 + path_len:
        raise ValueError("invalid RPC path length")
    body = frame[6 + path_len :]
    if deflated:
        # Exactly one complete zlib stream, as the server requires: zlib.decompress accepts trailing bytes.
        inflater = zlib.decompressobj()
        try:
            body = inflater.decompress(body)
        except zlib.error as error:
            raise ValueError("invalid compressed RPC body") from error
        if not inflater.eof or inflater.unused_data:
            raise ValueError("invalid compressed RPC body")
    return request_id, frame[6 : 6 + path_len].decode(), body


def encode_response(request_id: int, body: bytes, *, code: int = 0) -> bytes:
    """Wrap an unchanged protobuf body or error message in its response header."""
    return struct.pack("<IB", request_id, code) + body


def drag_handle(page, handle, to_x: float, before_release=None) -> None:
    """Drag `handle` from its middle to `to_x`, in a few moves, calling `before_release` (if any) while the button is still down."""
    box = handle.bounding_box()
    assert box is not None
    y = box["y"] + box["height"] / 2
    page.mouse.move(box["x"] + box["width"] / 2, y)
    page.mouse.down()
    page.mouse.move(to_x, y, steps=6)
    if before_release:
        before_release()
    page.mouse.up()


CHART_HEIGHT = "e => getComputedStyle(e).getPropertyValue('--kymo-chart-height')"


def drag_chart_height(page, rect, dy: float) -> str:
    """Drag `rect`'s resize grip `dy` pixels vertically, wait for its section's chart height to change, and return the new height."""
    before = rect.evaluate(CHART_HEIGHT)
    # The section's chart height stays within 100-800 px, so a drag at the edge it heads for would never change it.
    height = float(before.removesuffix("px"))
    if min(800, max(100, height + dy)) == height:
        raise AssertionError(
            f"a {dy:+} px drag cannot move the chart height off {before}"
        )
    rect.hover()
    grip = rect.locator(".rect-resize-handle").bounding_box()
    assert grip is not None
    x, y = grip["x"] + grip["width"] / 2, grip["y"] + grip["height"] / 2
    page.mouse.move(x, y)
    page.mouse.down()
    page.mouse.move(x, y + dy, steps=6)
    page.mouse.up()
    page.wait_for_function(
        f"([e, before]) => ({CHART_HEIGHT})(e) !== before",
        arg=[rect.element_handle(), before],
    )
    return rect.evaluate(CHART_HEIGHT)


def press_menu_item(row, name: str) -> None:
    """Open run row `row`'s ⋯ menu, press its item `name`, and wait for the menu to close."""
    row.hover()
    row.locator(".run-overflow-trigger").click()
    item = row.locator(".run-overflow-menu:popover-open").get_by_role(
        "button", name=name, exact=True
    )
    # A row's :hover and :focus-within don't extend to its open top-layer menu, so moving onto the menu turns the row content-visibility: auto, and WebKit then gives the menu no box until the next frame; click() alone presses in that frame, so hover first and let click()'s stability check wait it out.
    item.hover()
    item.click()
    row.page.locator(".run-overflow-menu:popover-open").wait_for(state="detached")


def render_turn(page) -> None:
    """Wait two animation frames; this is not an RPC-drain or idle barrier."""
    page.evaluate(
        "() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))"
    )


def route_fixture(page, connect) -> None:
    """Hands the page's RPC socket to `connect` and answers its other backend requests itself: no alerts, and no external stylesheet."""
    page.route_web_socket(RPC_SOCKET, connect)
    page.route(
        "**/alerts",
        lambda route: route.fulfill(content_type="application/json", body="[]"),
    )
    # dx's development shell may inject an external Inter stylesheet. The dashboard itself uses bundled fonts; keep startup independent of Google.
    page.route(
        "https://fonts.googleapis.com/**",
        lambda route: route.fulfill(content_type="text/css", body=""),
    )


def fitted_box(node) -> dict:
    """`node`'s box once the chart around it has taken its container's width, which a chart does on its ResizeObserver's next frame after a layout change."""
    chart_id = node.evaluate("n => n.closest('.chart-container').id")
    node.page.wait_for_function(
        "id => Math.abs(window.__kymo_charts[id].width - document.getElementById(id).getBoundingClientRect().width) <= 1",
        arg=chart_id,
    )
    box = node.bounding_box()
    assert box is not None
    return box
