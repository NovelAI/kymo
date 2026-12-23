use dioxus::prelude::*;
use dioxus::web::WebEventExt;

use crate::components::icons::{
    CaretLeftIcon, CaretRightIcon, GearIcon, GripIcon, PlusIcon, TrashIcon,
};
use crate::components::metric_rect::MetricRect;
use crate::components::section_drag::SectionDrag;
use crate::components::uplot_chart::use_clear_grid_hover;
use crate::state::layout_config::{MetricBinding, ProjectRef, RectOptions, RunRef};
use crate::state::{
    DashboardState, DisplayType, PanelTarget, RectConfig, SectionConfig, UserConfigState,
};
use crate::util::{
    blur_target, confirm, editor_trigger_id, focus_later, focus_on_mount, is_app_escape,
    page_has_focus, press_target, primary, refocus_if_dropped, reveal_renamed_section,
    set_if_changed,
};

/// Greedy row-pack: each rect consumes its `column_span` units of the current
/// row; overflow wraps to the next row; `rows_per_page` rows = one page.
/// Returns where each page starts (always at least one page).
/// `max_columns` is at least 1 (the caller clamps it).
fn pack_into_pages(
    spans: impl IntoIterator<Item = u32>,
    max_columns: u32,
    rows_per_page: u32,
) -> Vec<usize> {
    let mut starts = vec![0];
    if rows_per_page == 0 {
        return starts;
    }
    let mut units_in_row: u32 = 0;
    let mut rows_in_page: u32 = 0;

    for (i, span) in spans.into_iter().enumerate() {
        let span = span.clamp(1, max_columns);
        if units_in_row + span > max_columns {
            units_in_row = 0;
            rows_in_page += 1;
            if rows_in_page == rows_per_page {
                starts.push(i);
                rows_in_page = 0;
            }
        }
        units_in_row += span;
    }
    starts
}

/// Parse the pager's one-based display value into the zero-based index used
/// by `current_page`. Numeric overshoots go to the nearest real page; an
/// empty or otherwise invalid value leaves the current page alone.
fn page_index_from_input(input: &str, total_pages: usize) -> Option<usize> {
    let page = input.trim().parse::<usize>().ok()?;
    Some(page.clamp(1, total_pages) - 1)
}

#[component]
pub fn Section(
    config: SectionConfig,
    /// Search needle from `MetricGrid` (lowercased; empty = show all). Filters rects for display only.
    filter: String,
) -> Element {
    // Immutable id — keys rect ids; the label is what the user sees.
    let section_id = config.name.clone();
    let trigger_id = editor_trigger_id("section", &section_id);
    let body_id = format!("{trigger_id}-body");
    let add_trigger_id = editor_trigger_id("section-add", &section_id);
    let add_panel_id = editor_trigger_id("section-add-panel", &section_id);
    let section_label = config.display_name().to_string();
    let state = use_context::<DashboardState>();
    let mut panel_filter = state.panel_filter;
    let mut current_page = use_signal(|| 0usize);
    let naming = use_memo({
        let section_id = section_id.clone();
        move || state.naming_section.read().as_deref() == Some(section_id.as_str())
    });
    let drag = use_context::<SectionDrag>();
    let (insert_before, insert_after) = drag.marker_on(&section_id);
    let dragging = drag.is_source(&section_id);
    // Outlines the section the options panel edits; a memo, so opening the panel re-renders only that section.
    let options_target = use_memo({
        let section_id = section_id.clone();
        move || {
            state.options_panel.read().as_ref().is_some_and(
                |p| matches!(&p.target, PanelTarget::Section(name) if *name == section_id),
            )
        }
    });

    let display_rects: Vec<&RectConfig> = config
        .rects
        .iter()
        .filter(|r| r.matches_filter(&filter))
        .collect();
    let sections_visible = use_context::<UserConfigState>().sections_visible();
    let collapsed = config.is_collapsed(sections_visible);

    let max_columns = config.max_columns.max(1);
    let spans = display_rects.iter().map(|rect| rect.options.column_span);
    let starts = pack_into_pages(spans, max_columns, config.rows_per_page);
    let total_pages = starts.len();
    // Clamp the page signal so config changes (rows_per_page, max_columns,
    // rect deletions) can't leave us pointing past the end.
    let page = (*current_page.read()).min(total_pages - 1);
    let show_pagination = total_pages > 1;
    let page_input_style = format!("width: calc({}ch + 6px);", total_pages.to_string().len());
    // Previous and Next act on press, before the blur that commits a typed page number, so they blur the field first.
    let step_page = move |by: isize| {
        let _ = js_sys::eval("document.querySelector('.section-page-input:focus')?.blur()");
        let page = (*current_page.peek()).min(total_pages - 1);
        set_if_changed(
            current_page,
            page.saturating_add_signed(by).min(total_pages - 1),
        );
    };
    let end = starts.get(page + 1).copied().unwrap_or(display_rects.len());
    let shown = &display_rects[starts[page]..end];
    // What places this section's panels, and the charts below them. Its columns and chart height count too: a panel that isn't a chart has no resize observer (create.js).
    let layout = (!collapsed).then(|| {
        let panels: Vec<_> = shown
            .iter()
            .map(|rect| (rect.id.clone(), rect.options.column_span))
            .collect();
        (max_columns, config.chart_height, panels)
    });
    use_clear_grid_hover(layout);

    // Every panel's content sizes itself by the section's chart height (kymo.css), so a height change changes no panel props.
    let grid_style = format!(
        "grid-template-columns: repeat({}, 1fr); --kymo-chart-height: {}px;",
        max_columns, config.chart_height
    );

    // Add panel: the header's + and an empty section's + Add panel.
    let add_panel = {
        let section_id = section_id.clone();
        let add_trigger_id = add_trigger_id.clone();
        move |e: Event<MouseData>| {
            e.stop_propagation();
            // As Configure does: if the completed name moved this section, the page follows it at the press, so the button the new chart's Close returns focus to is in view.
            let naming_this = *naming.peek();
            if state.finish_section_name(true) && naming_this {
                reveal_renamed_section(&section_id);
            }
            // An active filter would hide the new blank rect; clear it first. Guarded — set on an already-empty filter still notifies subscribers.
            if !panel_filter.peek().is_empty() {
                panel_filter.set(String::new());
            }
            // Expand before adding so the new rect is visible.
            if collapsed {
                state.edit_section_settings(&section_id, |s| {
                    s.set_collapsed(false, sections_visible)
                });
            }
            // Generated id, not a position: the layout base regenerates
            // as metrics appear/disappear, so a length-based id could
            // collide with an earlier user-added rect in the saved diff.
            let id = crate::util::unique_id(&format!("{}-new", section_id));
            state.add_rect(
                &section_id,
                RectConfig {
                    id: id.clone(),
                    label: String::new(),
                    bindings: vec![MetricBinding {
                        project: ProjectRef::Current,
                        runs: RunRef::Selected,
                        metric_name: String::new(),
                    }],
                    display_type: DisplayType::Numeric,
                    options: RectOptions::default(),
                },
            );
            // The new rect appends to the end; overshoot the page
            // signal and let the render-time clamp resolve it to
            // whatever the last page becomes.
            current_page.set(usize::MAX);
            // Configure's flow: the new chart maximizes beside its editor, which opens on its first metric picker (`BindingEditor`); closing the editor returns to that last page.
            state.open_options_panel(PanelTarget::Chart, add_trigger_id.clone());
            crate::route::focus_chart(Some(id));
        }
    };

    rsx! {
        div {
            class: "section",
            "data-section-id": "{section_id}",
            "data-dragging": "{dragging}",
            "data-insert-before": "{insert_before}",
            "data-insert-after": "{insert_after}",
            "data-options-target": "{options_target}",
            // The whole bar toggles collapse; the action buttons inside stop
            // propagation so they don't double as a toggle.
            div {
                class: "section-header",
                onmousedown: primary({
                    let section_id = section_id.clone();
                    move |_| {
                        // While naming, a press on the bar only leaves the field, whose blur saves the name, and one in the field bubbles here: collapsing would hide the new section's + Add panel.
                        if *naming.peek() {
                            return;
                        }
                        state.edit_section_settings(&section_id, |s| {
                            s.set_collapsed(!collapsed, sections_visible)
                        });
                    }
                }),
                span {
                    class: "section-drag-handle",
                    draggable: "true",
                    title: crate::help::REORDER,
                    "data-help": crate::help::REORDER,
                    aria_hidden: "true",
                    // Pressing the handle must not toggle collapse.
                    onmousedown: move |e: Event<MouseData>| e.stop_propagation(),
                    ondragstart: {
                        let source = section_id.clone();
                        move |event: DragEvent| {
                            let ids = state
                                .layout_config
                                .peek()
                                .as_ref()
                                .map(|layout| layout.sections.iter().map(|s| s.name.clone()).collect())
                                .unwrap_or_default();
                            drag.start(&event, source.clone(), ids);
                        }
                    },
                    ondragend: move |_| drag.end(state),
                    GripIcon {}
                }
                // The name field takes the toggle's place while naming: a button can't hold an input.
                if naming() {
                    {
                        // Enter and Escape hand focus to the section's + Add panel.
                        let add_panel_id = add_panel_id.clone();
                        let section_id = section_id.clone();
                        rsx! {
                            input {
                                class: "section-name-input",
                                aria_label: "Section name",
                                placeholder: "{section_label}",
                                // A field the grid remounts (Back from a run page to its project, say) shows the draft it held; a new one's is empty.
                                initial_value: state.naming_draft.peek().to_string(),
                                onmounted: move |e: MountedEvent| {
                                    if let Some(element) = e.data().try_as_web_event() {
                                        // Reveal the whole section by the least distance, so its + Add panel shows too, not just the input at the viewport edge.
                                        if let Ok(Some(section)) = element.closest(".section") {
                                            let options = web_sys::ScrollIntoViewOptions::new();
                                            options.set_block(web_sys::ScrollLogicalPosition::Nearest);
                                            section.scroll_into_view_with_scroll_into_view_options(&options);
                                        }
                                    }
                                    focus_on_mount(e);
                                },
                                // Uncontrolled: the typed name lives in the field and the untracked draft, so typing re-renders nothing.
                                oninput: move |e: Event<FormData>| {
                                    let mut draft = state.naming_draft;
                                    draft.set(e.value());
                                },
                                onkeydown: {
                                    let section_id = section_id.clone();
                                    move |e: Event<KeyboardData>| {
                                        if e.key() == Key::Enter && !e.is_composing() {
                                            e.prevent_default();
                                            if state.finish_section_name(true) {
                                                reveal_renamed_section(&section_id);
                                            }
                                            focus_later(&[&add_panel_id]);
                                        } else if is_app_escape(&e) {
                                            e.prevent_default();
                                            state.finish_section_name(false);
                                            focus_later(&[&add_panel_id]);
                                        }
                                    }
                                },
                                // Limits: this section's grip can't drag while naming: its press completes the name first and the page follows, as for its bar. Completing a name that moves this section from above a pressed section shifts that one up under the pointer, so Chromium and WebKit start no drag from it, a chart's x-axis pull doesn't start, and a text selection there goes astray.
                                onblur: move |e: Event<FocusData>| {
                                    // Switching app or tab leaves the field open, with its text: focus comes back to it with the window.
                                    if !page_has_focus() {
                                        return;
                                    }
                                    let reached = blur_target(&e);
                                    let stored = state.finish_section_name(true);
                                    match reached {
                                        // Another control took focus and keeps it: the page stays, unless that control moved with the section.
                                        Some(reached) => refocus_if_dropped(&reached),
                                        // A press that focused nothing, on a control or in another section, leaves the page still too. One in neutral space or in this section: the page follows the section.
                                        None if stored && press_target().is_none() => reveal_renamed_section(&section_id),
                                        None => {}
                                    }
                                },
                            }
                        }
                    }
                    span { class: "section-count", "{display_rects.len()}" }
                } else {
                    // The toggle's keyboard face, with no handler of its own: a press bubbles to the bar's mousedown, and Enter or Space on it reaches the same handler through util/kb_activate.js.
                    button {
                        r#type: "button",
                        class: "section-toggle",
                        "data-help": crate::help::SECTION_HEADER,
                        aria_expanded: !collapsed,
                        // A collapsed section renders no body, so there is nothing to point at then.
                        aria_controls: (!collapsed).then(|| body_id.clone()),
                        // On an inner span, not the button: there the mask would fade the focus ring, and the title would repeat the name as an accessible description.
                        span { class: "fade-overflow", title: "{section_label}",
                            span { class: "section-name", "{section_label}" }
                        }
                        span { class: "section-count", "{display_rects.len()}" }
                    }
                }
                button {
                    id: "{add_trigger_id}",
                    class: "section-action icon-button",
                    title: crate::help::ADD_PANEL,
                    "data-help": crate::help::ADD_PANEL,
                    onmousedown: primary(add_panel.clone()),
                    PlusIcon {}
                }
                button {
                    id: "{trigger_id}",
                    class: "section-action icon-button",
                    title: crate::help::SECTION_SETTINGS,
                    "data-help": crate::help::SECTION_SETTINGS,
                    aria_expanded: options_target(),
                    onmousedown: primary({
                        let section_id = section_id.clone();
                        move |e: Event<MouseData>| {
                            e.stop_propagation();
                            // Seed the settings editor from the completed inline name; the panel takes focus, so the page follows this section if the name moved it.
                            let naming_this = *naming.peek();
                            if state.finish_section_name(true) && naming_this {
                                reveal_renamed_section(&section_id);
                            }
                            state.open_options_panel(
                                PanelTarget::Section(section_id.clone()),
                                trigger_id.clone(),
                            );
                        }
                    }),
                    GearIcon {}
                }
                button {
                    class: "section-action delete-action icon-button",
                    title: crate::help::SECTION_TRASH,
                    aria_label: "Delete section",
                    "data-help": crate::help::SECTION_TRASH,
                    onmousedown: primary({
                        let section_label = section_label.clone();
                        let section_id = section_id.clone();
                        move |e| {
                            e.stop_propagation();
                            if confirm(&format!("Delete section \"{section_label}\" and its panels? Logged data is kept.")) {
                                state.delete_section(&section_id);
                            }
                        }
                    }),
                    TrashIcon {}
                }
                // Pagination only makes sense for content you can see.
                if show_pagination && !collapsed {
                    div {
                        class: "section-pagination",
                        onmousedown: move |e: Event<MouseData>| e.stop_propagation(),
                        // Step from the render-clamped `page`, not the raw
                        // signal — adds park the signal past the end and rely
                        // on the clamp, so raw reads would step from nowhere.
                        button {
                            class: "section-action icon-button",
                            title: "Previous page",
                            // Not `disabled`: keyboard focus stays on the button that reaches the end.
                            aria_disabled: page == 0,
                            onmousedown: primary(move |_| step_page(-1)),
                            CaretLeftIcon {}
                        }
                        span { class: "section-page-label",
                            input {
                                class: "section-page-input",
                                style: "{page_input_style}",
                                r#type: "number",
                                min: "1",
                                max: "{total_pages}",
                                value: "{page + 1}",
                                title: "Jump to page",
                                aria_label: "Jump to page, {total_pages} pages total",
                                // Commit on Enter, stepping, or blur. Dioxus
                                // rewrites this volatile value even when the
                                // signal is set to itself, so an empty/invalid
                                // edit reliably restores the committed page.
                                onchange: move |e: Event<FormData>| {
                                    let target = page_index_from_input(&e.value(), total_pages).unwrap_or_else(|| *current_page.peek());
                                    current_page.set(target);
                                },
                            }
                            span { aria_hidden: "true", "/{total_pages}" }
                        }
                        button {
                            class: "section-action icon-button",
                            title: "Next page",
                            aria_disabled: page + 1 == total_pages,
                            onmousedown: primary(move |_| step_page(1)),
                            CaretRightIcon {}
                        }
                    }
                }
            }

            if !collapsed {
                div { id: "{body_id}", class: "section-grid", style: "{grid_style}",
                    if config.rects.is_empty() {
                        div { class: "section-empty",
                            button {
                                id: "{add_panel_id}",
                                class: "btn btn-ghost",
                                onmousedown: primary(add_panel.clone()),
                                PlusIcon {}
                                "Add panel"
                            }
                        }
                    }
                    for &rect in shown {
                        // The keyed div stays the loop body's root, so filtering keeps the plots that stay.
                        div {
                            key: "{rect.id}",
                            style: "grid-column: span {rect.options.column_span.clamp(1, max_columns)};",
                            MetricRect { config: rect.clone() }
                        }
                    }
                }
            }

        }
    }
}

#[cfg(test)]
mod tests {
    use super::{pack_into_pages, page_index_from_input};

    #[test]
    fn packing_wraps_rows_into_pages() {
        // A row wraps when the next span would overflow it, and rows_per_page rows make a page.
        assert_eq!(pack_into_pages([2, 2, 2, 2, 2], 4, 2), [0, 4]);
        // A span clamps to max_columns.
        assert_eq!(pack_into_pages([9, 1], 4, 1), [0, 1]);
        // rows_per_page 0 keeps one page, and no rects give one empty page.
        assert_eq!(pack_into_pages([4, 4, 4], 4, 0), [0]);
        assert_eq!(pack_into_pages([], 4, 2), [0]);
    }

    #[test]
    fn page_input_is_one_based_and_clamped() {
        assert_eq!(page_index_from_input("1", 12), Some(0));
        assert_eq!(page_index_from_input(" 7 ", 12), Some(6));
        assert_eq!(page_index_from_input("12", 12), Some(11));
        assert_eq!(page_index_from_input("0", 12), Some(0));
        assert_eq!(page_index_from_input("99", 12), Some(11));
    }

    #[test]
    fn invalid_page_input_is_rejected() {
        assert_eq!(page_index_from_input("", 12), None);
        assert_eq!(page_index_from_input("page 3", 12), None);
        assert_eq!(page_index_from_input("-1", 12), None);
        assert_eq!(page_index_from_input(&format!("{}0", usize::MAX), 12), None);
    }
}
