use dioxus::prelude::*;
use dioxus::web::WebEventExt;

use crate::util::clipboard;

fn selection() -> Option<web_sys::Selection> {
    web_sys::window()?.get_selection().ok().flatten()
}

/// Chromium and WebKit keep a selection until after a click on its text dismisses it.
fn press_hits_selection(x: f64, y: f64) -> bool {
    let Some(selection) = selection() else {
        return false;
    };
    !selection.is_collapsed()
        && (0..selection.range_count())
            .filter_map(|i| selection.get_range_at(i).ok())
            .filter_map(|range| range.get_client_rects())
            .any(|rects| {
                (0..rects.length()).filter_map(|i| rects.item(i)).any(|r| {
                    (r.left()..=r.right()).contains(&x) && (r.top()..=r.bottom()).contains(&y)
                })
            })
}

#[component]
pub(crate) fn CopyText(
    text: String,
    class: &'static str,
    display: Option<String>,
    /// The text's explanation for the ? button (util/help.js): gallery captions carry one; a metadata table says it once itself.
    help: Option<&'static str>,
    /// Whether Tab and clicks can focus it.
    #[props(default = true)]
    focusable: bool,
    /// Wraps onto several lines (kymo.css .fade-lines) instead of staying on one; the caller's class caps the height.
    #[props(default)]
    wrap: bool,
) -> Element {
    let display = display.as_deref().unwrap_or(&text);
    let mut pressed_on_selection = use_signal(|| false);
    let keyboard_text = text.clone();
    rsx! {
        span {
            role: "button",
            tabindex: focusable.then_some(0),
            class: "copy-text {class}",
            title: "{display}",
            "data-help": help,
            aria_label: text.trim().is_empty().then_some("Copy empty text"),
            onmousedown: move |event: Event<MouseData>| {
                // Shift-clicks and multi-clicks adjust the selection rather than dismiss it.
                let plain = !event.modifiers().contains(Modifiers::SHIFT)
                    && event.data().try_as_web_event().is_some_and(|web_event| web_event.detail() == 1);
                let point = event.client_coordinates();
                pressed_on_selection.set(plain && press_hits_selection(point.x, point.y));
            },
            // Release activation lets text-selection gestures finish without replacing the clipboard; a click that dismisses a selection still copies.
            onclick: move |_| {
                let Some(selection) = selection() else { return };
                // Dismiss first so the copy fallback cannot restore the selection.
                if pressed_on_selection.take() {
                    let _ = selection.remove_all_ranges();
                }
                if selection.is_collapsed() {
                    clipboard::write_text(&text);
                }
            },
            onkeydown: move |event: Event<KeyboardData>| {
                if event.key() == Key::Enter || event.key() == Key::Character(" ".to_owned()) {
                    event.prevent_default();
                    event.stop_propagation();
                    if !event.is_auto_repeating() {
                        clipboard::write_text(&keyboard_text);
                    }
                }
            },
            span { class: if wrap { "fade-overflow fade-lines" } else { "fade-overflow" }, span { "{display}" } }
        }
    }
}
