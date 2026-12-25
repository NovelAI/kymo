//! Icon paths from Bootstrap Icons (MIT), Material Icons and Material Symbols (Apache 2.0) and Twemoji (CC-BY 4.0); their notices ship from assets/vendor.

use dioxus::prelude::*;

/// An inline SVG sized in em by `.icon` like a text glyph; `fill` is the host's `currentColor` except in Twemoji graphics.
fn svg_icon(view_box: &'static str, fill: &'static str, shapes: Element) -> Element {
    rsx! {
        svg {
            class: "icon",
            view_box,
            xmlns: "http://www.w3.org/2000/svg",
            fill,
            "aria-hidden": "true",
            {shapes}
        }
    }
}

/// One path in the host's color; `thicken` brings line icons to 1.5-unit lines to balance the filled ones.
fn path_icon(view_box: &'static str, d: &'static str, thicken: bool) -> Element {
    svg_icon(
        view_box,
        "currentColor",
        rsx! {
            path {
                d,
                stroke: if thicken { "currentColor" } else { "none" },
                stroke_width: "0.5",
            }
        },
    )
}

/// A 16×16 Bootstrap Icons path.
fn bootstrap_icon(d: &'static str, thicken: bool) -> Element {
    path_icon("0 0 16 16", d, thicken)
}

/// Bootstrap Icons "gear-fill".
#[component]
pub fn GearIcon() -> Element {
    bootstrap_icon("M9.405 1.05c-.413-1.4-2.397-1.4-2.81 0l-.1.34a1.464 1.464 0 0 1-2.105.872l-.31-.17c-1.283-.698-2.686.705-1.987 1.987l.169.311c.446.82.023 1.841-.872 2.105l-.34.1c-1.4.413-1.4 2.397 0 2.81l.34.1a1.464 1.464 0 0 1 .872 2.105l-.17.31c-.698 1.283.705 2.686 1.987 1.987l.311-.169a1.464 1.464 0 0 1 2.105.872l.1.34c.413 1.4 2.397 1.4 2.81 0l.1-.34a1.464 1.464 0 0 1 2.105-.872l.31.17c1.283.698 2.686-.705 1.987-1.987l-.169-.311a1.464 1.464 0 0 1 .872-2.105l.34-.1c1.4-.413 1.4-2.397 0-2.81l-.34-.1a1.464 1.464 0 0 1-.872-2.105l.17-.31c.698-1.283-.705-2.686-1.987-1.987l-.311.169a1.464 1.464 0 0 1-2.105-.872zM8 10.93a2.929 2.929 0 1 1 0-5.86 2.929 2.929 0 0 1 0 5.858z", false)
}

/// Bootstrap Icons "arrow-clockwise".
#[component]
pub fn SpinnerIcon() -> Element {
    svg_icon(
        "0 0 16 16",
        "currentColor",
        rsx! {
            path {
                fill_rule: "evenodd",
                d: "M8 3a5 5 0 1 0 4.546 2.914.5.5 0 0 1 .908-.417A6 6 0 1 1 8 2v1z",
            }
            path { d: "M8 4.466V.534a.25.25 0 0 1 .41-.192l2.36 1.966c.12.1.12.284 0 .384L8.41 4.658A.25.25 0 0 1 8 4.466z" }
        },
    )
}

/// Material Icons "settings_backup_restore"; deliberately not the undo glyph "↺": the dot marks the default being returned to. The glyph is drawn x 0–21, y 3–21; the viewBox is the 21-unit square around it, so it fills the em box like its navbar neighbours; its 2-unit ring (2/21 em) already matches the thickened icons' 1.5/16 em lines.
#[component]
pub fn ResetIcon() -> Element {
    path_icon("0 1.5 21 21", "M14 12c0-1.1-.9-2-2-2s-2 .9-2 2 .9 2 2 2 2-.9 2-2zm-2-9c-4.97 0-9 4.03-9 9H0l4 4 4-4H5c0-3.87 3.13-7 7-7s7 3.13 7 7-3.13 7-7 7c-1.51 0-2.91-.49-4.06-1.3l-1.42 1.44C8.04 20.3 9.94 21 12 21c4.97 0 9-4.03 9-9s-4.03-9-9-9z", false)
}

/// Material Icons "delete". The can is drawn x 5–19, y 3–21; the viewBox is the 18-unit square around it, so the can is as tall as the full-em gear and maximize icons, and its 2-unit walls (2/18 em) come out 18.5% heavier than the thickened icons' 1.5/16 em lines.
#[component]
pub fn TrashIcon() -> Element {
    path_icon(
        "3 3 18 18",
        "M6 19c0 1.1.9 2 2 2h8c1.1 0 2-.9 2-2V7H6v12zM8 9h8v10H8V9zm7.5-5-1-1h-5l-1 1H5v2h14V4z",
        false,
    )
}

/// Bootstrap Icons "lock-fill": a run's kept highlight.
#[component]
pub fn LockIcon() -> Element {
    bootstrap_icon("M8 0a4 4 0 0 1 4 4v2.05a2.5 2.5 0 0 1 2 2.45v5a2.5 2.5 0 0 1-2.5 2.5h-7A2.5 2.5 0 0 1 2 13.5v-5a2.5 2.5 0 0 1 2-2.45V4a4 4 0 0 1 4-4m0 1a3 3 0 0 0-3 3v2h6V4a3 3 0 0 0-3-3", false)
}

/// Bootstrap Icons "x-lg".
#[component]
pub fn CloseIcon() -> Element {
    bootstrap_icon("M2.146 2.854a.5.5 0 1 1 .708-.708L8 7.293l5.146-5.147a.5.5 0 0 1 .708.708L8.707 8l5.147 5.146a.5.5 0 0 1-.708.708L8 8.707l-5.146 5.147a.5.5 0 0 1-.708-.708L7.293 8z", true)
}

/// Bootstrap Icons "copy", or "check-lg" once `copied`. One path redrawn, not two icons swapped: WebKit measured a scrolled caption beside the button anew after a swap, and moved its text.
#[component]
pub fn CopyIcon(copied: bool) -> Element {
    let path = if copied {
        "M12.736 3.97a.733.733 0 0 1 1.047 0c.286.289.29.756.01 1.05L7.88 12.01a.733.733 0 0 1-1.065.02L3.217 8.384a.757.757 0 0 1 0-1.06.733.733 0 0 1 1.047 0l3.052 3.093 5.4-6.425z"
    } else {
        "M4 2a2 2 0 0 1 2-2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2zm2-1a1 1 0 0 0-1 1v8a1 1 0 0 0 1 1h8a1 1 0 0 0 1-1V2a1 1 0 0 0-1-1zM2 5a1 1 0 0 0-1 1v8a1 1 0 0 0 1 1h8a1 1 0 0 0 1-1v-1h1v1a2 2 0 0 1-2 2H2a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h1v1z"
    };
    bootstrap_icon(path, true)
}

/// Bootstrap Icons "plus-lg".
#[component]
pub fn PlusIcon() -> Element {
    bootstrap_icon("M8 2a.5.5 0 0 1 .5.5v5h5a.5.5 0 0 1 0 1h-5v5a.5.5 0 0 1-1 0v-5h-5a.5.5 0 0 1 0-1h5v-5A.5.5 0 0 1 8 2", true)
}

/// Bootstrap Icons "fullscreen".
#[component]
pub fn MaximizeIcon() -> Element {
    bootstrap_icon("M1.5 1a.5.5 0 0 0-.5.5v4a.5.5 0 0 1-1 0v-4A1.5 1.5 0 0 1 1.5 0h4a.5.5 0 0 1 0 1zM10 .5a.5.5 0 0 1 .5-.5h4A1.5 1.5 0 0 1 16 1.5v4a.5.5 0 0 1-1 0v-4a.5.5 0 0 0-.5-.5h-4a.5.5 0 0 1-.5-.5M.5 10a.5.5 0 0 1 .5.5v4a.5.5 0 0 0 .5.5h4a.5.5 0 0 1 0 1h-4A1.5 1.5 0 0 1 0 14.5v-4a.5.5 0 0 1 .5-.5m15 0a.5.5 0 0 1 .5.5v4a1.5 1.5 0 0 1-1.5 1.5h-4a.5.5 0 0 1 0-1h4a.5.5 0 0 0 .5-.5v-4a.5.5 0 0 1 .5-.5", true)
}

/// Bootstrap Icons "arrows-collapse".
#[component]
pub fn CollapseAllIcon() -> Element {
    bootstrap_icon("M1 8a.5.5 0 0 1 .5-.5h13a.5.5 0 0 1 0 1h-13A.5.5 0 0 1 1 8m7-8a.5.5 0 0 1 .5.5v3.793l1.146-1.147a.5.5 0 0 1 .708.708l-2 2a.5.5 0 0 1-.708 0l-2-2a.5.5 0 1 1 .708-.708L7.5 4.293V.5A.5.5 0 0 1 8 0m-.5 11.707-1.146 1.147a.5.5 0 0 1-.708-.708l2-2a.5.5 0 0 1 .708 0l2 2a.5.5 0 0 1-.708.708L8.5 11.707V15.5a.5.5 0 0 1-1 0z", true)
}

/// Bootstrap Icons "arrows-expand".
#[component]
pub fn ExpandAllIcon() -> Element {
    bootstrap_icon("M1 8a.5.5 0 0 1 .5-.5h13a.5.5 0 0 1 0 1h-13A.5.5 0 0 1 1 8M7.646.146a.5.5 0 0 1 .708 0l2 2a.5.5 0 0 1-.708.708L8.5 1.707V5.5a.5.5 0 0 1-1 0V1.707L6.354 2.854a.5.5 0 1 1-.708-.708zM8 10a.5.5 0 0 1 .5.5v3.793l1.146-1.147a.5.5 0 0 1 .708.708l-2 2a.5.5 0 0 1-.708 0l-2-2a.5.5 0 0 1 .708-.708L7.5 14.293V10.5A.5.5 0 0 1 8 10", true)
}

/// Bootstrap Icons "three-dots".
#[component]
pub fn MoreIcon() -> Element {
    bootstrap_icon("M3 9.5a1.5 1.5 0 1 1 0-3 1.5 1.5 0 0 1 0 3m5 0a1.5 1.5 0 1 1 0-3 1.5 1.5 0 0 1 0 3m5 0a1.5 1.5 0 1 1 0-3 1.5 1.5 0 0 1 0 3", false)
}

/// Material Symbols "question_mark" (outlined, weight 400). The glyph is drawn x 274–687, y −840 to −80; the viewBox is the 823-unit square around it, so it is as tall as the gear beside it in the navbar (a text "?" stood a third shorter, and Bootstrap's "question-lg" at this height was too bold).
#[component]
pub fn QuestionIcon() -> Element {
    path_icon("69 -872 823 823", "M431-330q1-72 16.5-105t58.5-72q42-38 64.5-70.5T593-647q0-45-30-75t-84-30q-52 0-80 29.5T358-661l-84-37q22-59 74.5-100.5T479-840q100 0 154 55.5T687-651q0 48-20.5 87T601-482q-49 47-59 72t-11 80H431Zm48 250q-29 0-49.5-20.5T409-150q0-29 20.5-49.5T479-220q29 0 49.5 20.5T549-150q0 29-20.5 49.5T479-80Z", false)
}

/// Bootstrap Icons "grip-vertical", trimmed to its middle 2×3 dots.
#[component]
pub fn GripIcon() -> Element {
    bootstrap_icon("M7 5a1 1 0 1 1-2 0 1 1 0 0 1 2 0m3 0a1 1 0 1 1-2 0 1 1 0 0 1 2 0M7 8a1 1 0 1 1-2 0 1 1 0 0 1 2 0m3 0a1 1 0 1 1-2 0 1 1 0 0 1 2 0m-3 3a1 1 0 1 1-2 0 1 1 0 0 1 2 0m3 0a1 1 0 1 1-2 0 1 1 0 0 1 2 0", false)
}

/// Bootstrap Icons "caret-left-fill".
#[component]
pub fn CaretLeftIcon() -> Element {
    bootstrap_icon("m3.86 8.753 5.482 4.796c.646.566 1.658.106 1.658-.753V3.204a1 1 0 0 0-1.659-.753l-5.48 4.796a1 1 0 0 0 0 1.506z", false)
}

/// Bootstrap Icons "caret-right-fill".
#[component]
pub fn CaretRightIcon() -> Element {
    bootstrap_icon("m12.14 8.753-5.482 4.796c-.646.566-1.658.106-1.658-.753V3.204a1 1 0 0 1 1.659-.753l5.48 4.796a1 1 0 0 1 0 1.506z", false)
}

/// Bootstrap Icons "caret-up-fill".
#[component]
pub fn CaretUpIcon() -> Element {
    bootstrap_icon("m7.247 4.86-4.796 5.481c-.566.647-.106 1.659.753 1.659h9.592a1 1 0 0 0 .753-1.659l-4.796-5.48a1 1 0 0 0-1.506 0z", false)
}

/// Bootstrap Icons "caret-down-fill".
#[component]
pub fn CaretDownIcon() -> Element {
    bootstrap_icon("M7.247 11.14 2.451 5.658C1.885 5.013 2.345 4 3.204 4h9.592a1 1 0 0 1 .753 1.659l-4.796 5.48a1 1 0 0 1-1.506 0z", false)
}

/// Twemoji "sun".
#[component]
pub fn SunIcon() -> Element {
    svg_icon(
        "0 0 36 36",
        "#FFAC33",
        rsx! {
            path { d: "M16 2s0-2 2-2 2 2 2 2v2s0 2-2 2-2-2-2-2V2zm18 14s2 0 2 2-2 2-2 2h-2s-2 0-2-2 2-2 2-2h2zM4 16s2 0 2 2-2 2-2 2H2s-2 0-2-2 2-2 2-2h2zm5.121-8.707s1.414 1.414 0 2.828-2.828 0-2.828 0L4.878 8.708s-1.414-1.414 0-2.829c1.415-1.414 2.829 0 2.829 0l1.414 1.414zm21 21s1.414 1.414 0 2.828-2.828 0-2.828 0l-1.414-1.414s-1.414-1.414 0-2.828 2.828 0 2.828 0l1.414 1.414zm-.413-18.172s-1.414 1.414-2.828 0 0-2.828 0-2.828l1.414-1.414s1.414-1.414 2.828 0 0 2.828 0 2.828l-1.414 1.414zm-21 21s-1.414 1.414-2.828 0 0-2.828 0-2.828l1.414-1.414s1.414-1.414 2.828 0 0 2.828 0 2.828l-1.414 1.414zM16 32s0-2 2-2 2 2 2 2v2s0 2-2 2-2-2-2-2v-2z" }
            circle { cx: "18", cy: "18", r: "10" }
        },
    )
}

/// Twemoji "crescent moon" without its craters, in a deeper gold than the original so it holds contrast on light backgrounds.
#[component]
pub fn MoonIcon() -> Element {
    svg_icon(
        "0 0 36 36",
        "#F2B705",
        rsx! {
            path { d: "M30.312.776C32 19 20 32 .776 30.312c8.199 7.717 21.091 7.588 29.107-.429C37.9 21.867 38.03 8.975 30.312.776z" }
        },
    )
}
