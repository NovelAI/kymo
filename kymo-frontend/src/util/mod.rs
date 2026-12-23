pub(crate) mod clipboard;
pub(crate) mod js_bridge;
mod live_apply;
pub mod local_storage;
pub(crate) mod resize_observer;
pub mod sections;

pub use live_apply::use_live_apply;

use std::cmp::Ordering;
use std::fmt::Write as _;

use dioxus::html::input_data::MouseButton;
use dioxus::prelude::{
    spawn, Event, Key, KeyboardData, Modifiers, ModifiersInteraction, MountedEvent, MouseData,
    PointerInteraction,
};

pub(crate) const TOP_LAYER_SELECTOR: &str = ":popover-open, dialog:modal";

/// The options panel's element id; one panel is open at a time.
pub const OPTIONS_PANEL_ID: &str = "kymo-panel";
/// The maximize overlay.
pub const MAXIMIZE_OVERLAY_ID: &str = "kymo-maximize";

/// A key for a run on a page that shows several projects.
pub fn run_key(project_id: &str, run_id: &str) -> String {
    serde_json::to_string(&(project_id, run_id)).expect("run identity contains only JSON strings")
}

/// Format epoch milliseconds in the viewer's local timezone.
pub fn local_time(ms: i64) -> String {
    js_sys::Date::new(&wasm_bindgen::JsValue::from_f64(ms as f64))
        .to_locale_string("en-US", &wasm_bindgen::JsValue::UNDEFINED)
        .as_string()
        .unwrap_or_else(|| ms.to_string())
}

/// Esc that an in-app layer may consume, marking it handled with `prevent_default`: Dioxus applies that to the native event, where the page-level Esc layers check it, while `stop_propagation` never leaves Dioxus. Esc cancelling an IME composition, or one that an open native dialog or popover closes on after keydown, is left alone; `prevent_default` would cancel that close.
pub(crate) fn is_app_escape(e: &Event<KeyboardData>) -> bool {
    e.key() == Key::Escape
        && !e.is_composing()
        && web_sys::window()
            .and_then(|window| window.document())
            .and_then(|document| document.query_selector(TOP_LAYER_SELECTOR).ok().flatten())
            .is_none()
}

/// The browser's confirm dialog: true only when the user accepts it.
pub(crate) fn confirm(message: &str) -> bool {
    web_sys::window().is_some_and(|window| window.confirm_with_message(message).unwrap_or(false))
}

/// Compare two strings "naturally": maximal runs of ASCII digits compare by
/// numeric value, everything else byte-for-byte (which, for UTF-8, equals
/// Unicode scalar order). So `block_2` sorts before `block_10`, where plain
/// lexical order puts `block_10` first. A digit run is ranked by length then
/// bytes, so for un-padded numbers this is exactly numeric value. Leading
/// zeros are not normalized: differently-padded spellings of one value (`007`
/// vs `10`) sort by width, not magnitude — acceptable because mixing padding
/// widths within a namespace is a naming error, not ours to paper over. The
/// order stays total, so it's a drop-in `cmp` for sort keys.
///
/// Only *unsigned integer* runs are read numerically: `-` and `.` are ordinary
/// separator bytes, not a sign or decimal point. So an embedded negative sorts
/// by magnitude (`x-2` < `x-10`) and a decimal's fraction compares as a second
/// integer (`t1.5` < `t1.10`). That's the conventional natural-sort rule and is
/// fine for the metric/section *names* this orders; it is not a numeric value
/// comparator.
pub fn natural_cmp(a: &str, b: &str) -> Ordering {
    let (mut a, mut b) = (a.as_bytes(), b.as_bytes());
    loop {
        match (a.first(), b.first()) {
            (None, None) => return Ordering::Equal,
            (None, _) => return Ordering::Less,
            (_, None) => return Ordering::Greater,
            (Some(x), Some(y)) if x.is_ascii_digit() && y.is_ascii_digit() => {
                let (ra, a_rest) = split_digits(a);
                let (rb, b_rest) = split_digits(b);
                match cmp_digit_runs(ra, rb) {
                    Ordering::Equal => {
                        a = a_rest;
                        b = b_rest;
                    }
                    other => return other,
                }
            }
            (Some(x), Some(y)) => match x.cmp(y) {
                Ordering::Equal => {
                    a = &a[1..];
                    b = &b[1..];
                }
                other => return other,
            },
        }
    }
}

/// Split off the maximal leading run of ASCII digits, returning `(run, rest)`.
fn split_digits(s: &[u8]) -> (&[u8], &[u8]) {
    let end = s
        .iter()
        .position(|c| !c.is_ascii_digit())
        .unwrap_or(s.len());
    s.split_at(end)
}

/// Order two ASCII-digit runs: longer runs sort later, equal lengths compare
/// lexically. For numbers without leading zeros that is exactly numeric order,
/// and comparing structurally (never parsing into a fixed-width integer) means
/// arbitrarily long runs can't overflow. Leading zeros are not normalized, so
/// padding width participates in the order — see `natural_cmp`.
fn cmp_digit_runs(a: &[u8], b: &[u8]) -> Ordering {
    a.len().cmp(&b.len()).then_with(|| a.cmp(b))
}

/// Collision-safe id for user-created layout elements (sections, rects).
/// Wall-clock milliseconds alone collide on a fast double-click when the
/// browser coarsens timers (e.g. Firefox resistFingerprinting rounds
/// Date.now() to as much as 100ms) — and `LayoutDiff` silently merges
/// duplicate ids — so mix in a random suffix.
pub fn unique_id(prefix: &str) -> String {
    let ms = js_sys::Date::now() as u64;
    let rand = (js_sys::Math::random() * f64::from(u32::MAX)) as u32;
    format!("{prefix}-{ms}-{rand:08x}")
}

/// Browser-console warning (stderr in host tests).
pub fn warn(msg: &str) {
    #[cfg(target_arch = "wasm32")]
    web_sys::console::warn_1(&wasm_bindgen::JsValue::from_str(msg));
    #[cfg(not(target_arch = "wasm32"))]
    eprintln!("{msg}");
}

/// Stable, collision-free DOM identity for the control that opens an editor.
/// Hex keeps arbitrary layout IDs out of HTML's whitespace-sensitive `id`
/// syntax; `kind` distinguishes a grid chart from its maximized copy.
pub fn editor_trigger_id(kind: &str, identity: &str) -> String {
    let mut id = format!("kymo-editor-{kind}-");
    for byte in identity.as_bytes() {
        write!(id, "{byte:02x}").expect("writing to a String cannot fail");
    }
    id
}

/// After the reordered layout renders, reveal the renamed section by the least distance without moving focus: the whole section when it fits the view, otherwise its header. A section hidden by the panel filter stays hidden.
pub fn reveal_renamed_section(name: &str) {
    let id = serde_json::to_string(&editor_trigger_id("section", name))
        .expect("serializing a string cannot fail");
    let js = format!(
        "requestAnimationFrame(()=>{{const h=document.getElementById({id})?.closest('.section-header');if(!h)return;const s=h.closest('.section');(s.offsetHeight>s.closest('main').clientHeight?h:s).scrollIntoView({{block:'nearest'}});}});"
    );
    let _ = js_sys::eval(&js);
}

/// The control a blur hands focus to, or None when it hands it to nothing (`press_target` then tells what the press landed on).
pub fn blur_target(e: &Event<dioxus::prelude::FocusData>) -> Option<web_sys::Element> {
    use dioxus::web::WebEventExt;
    use wasm_bindgen::JsCast;
    e.data()
        .try_as_web_event()?
        .related_target()?
        .dyn_into()
        .ok()
}

/// False during the blur that switching to another app or tab causes, after which focus comes back to the same element.
pub fn page_has_focus() -> bool {
    web_sys::window()
        .and_then(|w| w.document())
        .and_then(|d| d.has_focus().ok())
        .unwrap_or(true)
}

/// During a blur that hands focus to nothing, what the press causing it landed on: the control under the pointer, else the section (`press_target.js`). None for a press in neutral space (outside every section, on no control) or in the section being named, and for a blur with no press.
pub fn press_target() -> Option<web_sys::Element> {
    use wasm_bindgen::JsCast;
    js_sys::Reflect::get(&web_sys::window()?.into(), &"__kymo_press".into())
        .ok()?
        .dyn_into()
        .ok()
}

/// On the next animation frame, bring `target` into view, focusing it again if focus fell to the page meanwhile. A blur that saves a section's name hands focus on (Tab reaches the next control); the rename can then move that control away with its section, or take focus off it with the section's keyed move (Firefox).
pub fn refocus_if_dropped(target: &web_sys::Element) {
    let refocus = js_sys::Function::new_with_args(
        "t",
        "requestAnimationFrame(()=>{const a=document.activeElement;if(a===document.body)t.focus();else if(a===t)t.scrollIntoView({block:'nearest'})})",
    );
    let _ = refocus.call1(&wasm_bindgen::JsValue::NULL, target);
}

/// On the next animation frame, focus the first of these ids that can take it (one in an inert grid can't), without scrolling the page, if focus was lost by then: fell back to the page (a closing panel or a remount took it along) or left on a disabled control (WebKit keeps it on a button that disables itself). Focus moved to another element stays put, so a control picked before the frame keeps the next key. A later call supersedes one still waiting (WebKit can hold a frame while nothing changes).
pub fn focus_later(ids: &[&str]) {
    let ids = serde_json::to_string(ids).expect("serializing strings cannot fail");
    let js = format!(
        "const n=window.__kymo_focus_seq=(window.__kymo_focus_seq||0)+1;requestAnimationFrame(()=>{{if(n!==window.__kymo_focus_seq||!document.activeElement.matches('body,:disabled'))return;for(const id of {ids}){{const e=document.getElementById(id);if(e){{e.focus({{preventScroll:true}});if(document.activeElement===e)break;}}}}}});"
    );
    let _ = js_sys::eval(&js);
}

/// Whether focus is on the element `id` or inside it.
pub fn focus_is_within(id: &str) -> bool {
    web_sys::window()
        .and_then(|w| w.document())
        .and_then(|d| d.active_element())
        .and_then(|active| active.closest(&format!("#{id}")).ok().flatten())
        .is_some()
}

/// `onmounted` handler that focuses its element at once, so keys typed right after the mount land in it (Chromium runs queued input before timers), and again one task later, because an element mounted by a mousedown handler loses focus to that press's default focus action.
pub fn focus_on_mount(e: MountedEvent) {
    spawn(async move {
        let _ = e.data().set_focus(true).await;
        gloo_timers::future::TimeoutFuture::new(0).await;
        let _ = e.data().set_focus(true).await;
    });
}

/// Sets `signal` to `value` unless it already holds an equal one, since `set` notifies its subscribers even then. The comparison peeks, subscribing no one.
pub fn set_if_changed<T: PartialEq + 'static>(mut signal: dioxus::prelude::Signal<T>, value: T) {
    use dioxus::prelude::*;
    if *signal.peek() != value {
        signal.set(value);
    }
}

/// Instant actions run on primary press (AI-1418), excluding right/middle buttons and macOS Control-click context menus.
/// Every press acts on whatever is under the pointer, a multi-click's later presses included, and its release must not act again. The release's click goes to the pressed element unless the press removed or disabled it (no click) or put something else under the pointer (the click goes to an ancestor the two share). So a press-acting element whose click something else acts on must cancel that click, as the run marker's label does (the browser passes a label's click to its box).
pub fn primary<F>(mut f: F) -> impl FnMut(Event<MouseData>) + Clone + 'static
where
    F: FnMut(Event<MouseData>) + Clone + 'static,
{
    move |e| {
        if e.trigger_button() != Some(MouseButton::Primary) {
            return;
        }
        if e.modifiers().contains(Modifiers::CONTROL)
            && web_sys::window()
                .and_then(|window| window.navigator().platform().ok())
                .is_some_and(|platform| platform.starts_with("Mac"))
        {
            return;
        }
        f(e);
    }
}

/// A display clock for labels that age: re-renders the calling component each time the wait that `wait_ms` returns has passed. Returns the tick, for an effect that must follow it too.
pub fn use_clock_tick(mut wait_ms: impl FnMut() -> u64 + 'static) -> dioxus::prelude::Signal<u64> {
    use dioxus::prelude::*;
    let mut tick = use_signal(|| 0u64);
    // Each run sleeps a fresh `wait_ms()`. The tick's `set` reruns it, so the clock keeps ticking, and so does any write to a signal `wait_ms` reads, so the wait is recomputed from the new value.
    let _clock = use_resource(move || {
        let current = *tick.read();
        let wait_ms = wait_ms();
        async move {
            gloo_timers::future::sleep(std::time::Duration::from_millis(wait_ms)).await;
            tick.set(current.wrapping_add(1));
        }
    });
    // A subscribed read: each tick re-renders the caller, whose labels then age.
    let _ = *tick.read();
    tick
}

#[cfg(test)]
mod natural_cmp_tests {
    use super::*;

    fn sorted(mut v: Vec<&str>) -> Vec<&str> {
        v.sort_by(|a, b| natural_cmp(a, b));
        v
    }

    #[test]
    fn digits_compare_numerically_not_lexically() {
        assert_eq!(
            sorted(vec!["block_10", "block_2", "block_1"]),
            vec!["block_1", "block_2", "block_10"]
        );
    }

    #[test]
    fn handles_multiple_numeric_fields_and_text_tails() {
        assert_eq!(
            sorted(vec![
                "loss/layer10/head2",
                "loss/layer2/head10",
                "loss/layer2/head2"
            ]),
            vec![
                "loss/layer2/head2",
                "loss/layer2/head10",
                "loss/layer10/head2"
            ]
        );
    }

    #[test]
    fn leading_zeros_order_by_width_not_value() {
        // Digit runs aren't zero-normalized: a run is ranked by length first,
        // so differently-padded spellings of one value sort by width. Accepted
        // quirk — mixing padding widths within a namespace is malformed input.
        assert_eq!(natural_cmp("v1", "v01"), Ordering::Less); // shorter run first
        assert_eq!(natural_cmp("v007", "v7"), Ordering::Greater); // wider run later
                                                                  // So a smaller padded value can sort after a larger un-padded one:
        assert_eq!(natural_cmp("a007", "a10"), Ordering::Greater);
        // Equal width compares lexically, which at equal width equals numeric.
        assert_eq!(natural_cmp("v02", "v10"), Ordering::Less);
    }

    #[test]
    fn no_panic_on_large_numbers_or_all_zeros() {
        assert_eq!(
            natural_cmp("a99999999999999999999", "a100000000000000000000"),
            Ordering::Less
        );
        assert_eq!(natural_cmp("x0", "x000"), Ordering::Less);
        assert_eq!(natural_cmp("0", "0"), Ordering::Equal);
    }

    #[test]
    fn prefix_is_less_than_extension() {
        assert_eq!(natural_cmp("loss", "loss/eval"), Ordering::Less);
        assert_eq!(natural_cmp("loss", "loss"), Ordering::Equal);
    }

    #[test]
    fn minus_and_dot_are_separators_not_sign_or_decimal() {
        // Documented, intentional: only unsigned integer runs are numeric, so
        // `-` sorts by magnitude (not signed value) and `.`'s fraction is read
        // as a second integer. Matches the natsort default (unsigned int).
        assert_eq!(natural_cmp("x-2", "x-10"), Ordering::Less);
        assert_eq!(natural_cmp("t1.5", "t1.10"), Ordering::Less);
    }
}

#[cfg(test)]
mod editor_focus_tests {
    use super::*;

    #[test]
    fn trigger_ids_encode_arbitrary_identities_and_mount_roles() {
        let grid = editor_trigger_id("rect-grid", "a b\n-'\"");
        assert_eq!(grid, "kymo-editor-rect-grid-6120620a2d2722");
        assert_ne!(grid, editor_trigger_id("rect-max", "a b\n-'\""));
        assert_ne!(
            editor_trigger_id("section", "ab"),
            editor_trigger_id("section", "a-b")
        );
    }
}
