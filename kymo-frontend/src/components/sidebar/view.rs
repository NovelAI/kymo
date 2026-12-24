use super::*;
use crate::util::{
    focus_is_within, focus_later, focus_on_mount, is_app_escape, TOP_LAYER_SELECTOR,
};
use dioxus::core::{current_scope_id, Runtime};

/// A run's liveness glyph: shape tells the kind of state, CSS color its severity.
#[component]
pub fn RunStatusIcon(status: RunStatus) -> Element {
    const DOT: &str = "M5 1.5a3.5 3.5 0 1 1 0 7 3.5 3.5 0 1 1 0-7z";
    let (state, title, path, stroked) = match status {
        RunStatus::Running => ("running", crate::help::STATUS_RUNNING, DOT, false),
        RunStatus::Stuck => (
            "stuck",
            crate::help::STATUS_STUCK,
            "M1.8 1.2h2.3v7.6H1.8zM5.9 1.2h2.3v7.6H5.9z",
            false,
        ),
        // Warning triangle with the "!" knocked out (evenodd).
        RunStatus::Unresponsive => (
            "unresponsive",
            crate::help::STATUS_UNRESPONSIVE,
            "M5 .6 9.7 9.2H.3zM4.35 3.4h1.3v3.1h-1.3zM4.35 7.1h1.3v1.2h-1.3z",
            false,
        ),
        RunStatus::PresumedDead => (
            "presumed-dead",
            crate::help::STATUS_PRESUMED_DEAD,
            "M5 1.3a3.7 3.7 0 1 1 0 7.4 3.7 3.7 0 1 1 0-7.4zM2.4 7.6l5.2-5.2",
            true,
        ),
        RunStatus::Crashed => (
            "crashed",
            crate::help::STATUS_CRASHED,
            "M2 2l6 6M8 2 2 8",
            true,
        ),
        RunStatus::Finished => (
            "finished",
            crate::help::STATUS_FINISHED,
            "M1.5 5.4 4 7.8l4.6-5.4",
            true,
        ),
        RunStatus::Unknown => ("unknown", crate::help::STATUS_UNKNOWN, DOT, false),
    };
    rsx! {
        // One text names the state three ways: the accessible name, the title, and the note contextual help shows (one per state on screen).
        span { class: "run-status {state}", role: "img", aria_label: title, title, "data-help": title,
            svg {
                view_box: "0 0 10 10",
                fill: "currentColor",
                fill_rule: "evenodd",
                stroke_width: "1.6",
                stroke_linecap: "round",
                stroke_linejoin: "round",
                "aria-hidden": "true",
                path {
                    d: path,
                    fill: if stroked { "none" },
                    stroke: if stroked { "currentColor" },
                }
            }
        }
    }
}

#[component]
pub fn Sidebar() -> Element {
    let mut state = use_context::<DashboardState>();
    let project_id = state.project_id.read().clone();
    // Run links carry the focused chart along, so a run click under an open maximize overlay lands with the same chart focused.
    // Only the links read it, through a memo that notifies them when the chart changes.
    let chart_focus = use_memo(|| router().current::<Route>().chart_param());
    let runs = state.runs.read();
    let mut filter = use_signal(String::new);
    let mut picking_color_for = use_signal(|| None::<ColorPickerTarget>);
    // Deletion selection is deliberately transient and completely separate
    // from `selected_runs`, whose filled/hollow markers mean "visible on charts".
    let mut trash_pick = use_signal(|| None::<HashSet<String>>);
    // One drag-paint gesture at a time, whichever mode armed it: bulk mode
    // paints the deletion selection, normal mode paints `selected_runs`.
    let paint = use_signal(|| None::<SelectionPaint>);
    let trash_busy = use_signal(|| false);
    let action_feedback = use_signal(String::new);
    let action_feedback_timer = use_signal(|| None::<Task>);
    let mut trash_feedback = use_signal(String::new);
    let mut rename_target = use_signal(|| None::<RenameRunTarget>);
    let run_menu_target = use_signal(|| None::<u64>);
    let mutation_ui = TrashMutationUi {
        dashboard: state,
        picker: trash_pick,
        paint,
        busy: trash_busy,
        feedback: trash_feedback,
    };
    let sidebar_pick_bridge = crate::util::js_bridge::use_bridge("sidebar_pick");

    // Equal targets notify no one, so a run-list refresh that leaves the kept run's id and name alone doesn't call keepHl again.
    let kept_target = use_memo(move || {
        let kept = state.kept_run.read();
        kept_highlight(kept.as_deref()?, &state.runs.read())
    });
    use_effect(move || {
        let args = kept_target.read().as_ref().map_or_else(
            || "null".to_string(),
            |(run_id, name)| format!("{},{}", js_string(run_id), js_string(name)),
        );
        let _ = js_sys::eval(&format!("window.__kymo_keepHl({args})"));
    });
    // Opening a run page or leaving the project unmounts the run list with no mouseleave, and highlight.js outlives it: release the kept run and any hover its rows left. A chart under the pointer may take the hover back until its own teardown.
    use_drop(|| {
        let _ = js_sys::eval("window.__kymo_keepHl(null)");
    });

    // Filtering and run updates replace rows; Trash mode changes their classes.
    // After those Dioxus renders, highlight.js reapplies its classes and ends a hover whose row is gone or in Trash mode.
    use_effect(move || {
        let _ = filter.read();
        let _ = state.runs.read();
        let _ = trash_pick.read();
        let _ = js_sys::eval("window.__kymo_refreshHl()");
    });

    use_future(move || {
        let js = sidebar_pick_bridge
            .script(SIDEBAR_PICK_BRIDGE_JS)
            .replace("__TOP_LAYER_SELECTOR__", &js_string(TOP_LAYER_SELECTOR));
        async move {
            let mut eval = document::eval(&js);
            while let Ok(action) = eval.recv::<String>().await {
                set_if_changed(paint, None);
                if action == "cancel" && trash_pick.peek().is_some() && !*trash_busy.peek() {
                    trash_feedback.set(String::new());
                    close_trash_picker(trash_pick, paint);
                }
            }
        }
    });
    // Restore selected runs from localStorage on first load
    let mut loaded = use_signal(|| false);
    let mut skip_initial_persist = use_signal(|| true);
    if !*loaded.read() && !runs.is_empty() {
        loaded.set(true);
        let key_v2 = selected_runs_key(&project_id);
        let selection = if let Some(saved) = local_storage::get(&key_v2) {
            restored_json_run_selection(&saved, &runs)
        } else if let Some(saved) = local_storage::get(&legacy_selected_runs_v2_key(&project_id))
            .filter(|value| is_json_run_selection(value))
        {
            restored_json_run_selection(&saved, &runs)
        } else {
            let legacy_key = legacy_selected_runs_v1_key(&project_id);
            local_storage::get(&legacy_key).and_then(|saved| restored_run_selection(&saved, &runs))
        };
        if let Some(selection) = selection {
            // An encoded empty selection shows no runs, distinct from missing
            // or stale data (which keeps first-load auto-selection).
            state.selected_runs.set(selection);
        }
    }

    // Once the list has loaded, an empty project forgets its saved selection, however its runs left (this tab, another tab, or before this visit).
    use_effect({
        let project_id = project_id.clone();
        move || {
            if *state.runs_loaded.read() && state.runs.read().is_empty() {
                forget_run_selection(&project_id);
            }
        }
    });

    // Persist selected runs to localStorage on change (only after initial load)
    use_effect({
        let project_id = project_id.clone();
        move || {
            let sel = state.selected_runs.read();
            if !*loaded.read() {
                return;
            }
            // A drag writes the selection at each row it crosses: save once, when it ends. Only during such a drag does this effect subscribe to `paint`, so a bulk-mode pick, which sets `paint` too but leaves the selection alone, never reruns it.
            if paint.peek().is_some() {
                let _ = paint.read();
                return;
            }
            // Restoring state is a pure read. Persist only after the next state
            // change so an ordinary visit leaves rollback state untouched.
            if *skip_initial_persist.peek() {
                skip_initial_persist.set(false);
                return;
            }
            // An empty project keeps no saved selection (the effect above).
            if state.runs.peek().is_empty() {
                return;
            }
            let key = selected_runs_key(&project_id);
            if local_storage::set(&key, &persisted_run_selection(&sel)) {
                remove_owned_legacy_run_selections(&project_id);
            }
        }
    });

    let listed = use_memo(move || {
        let filter_text = filter.read().to_lowercase();
        let runs: Vec<Rc<RunInfo>> = state
            .runs
            .read()
            .iter()
            .filter(|r| super::run_matches_filter(r, &filter_text))
            .map(|run| Rc::new(run.clone()))
            .collect();
        ListedRuns {
            run_ids: runs.iter().map(|run| run.run_id.clone()).collect(),
            blocks: run_blocks(&runs),
        }
    });
    use_context_provider(|| RowContext {
        listed,
        mutation_ui,
        rename_target,
        picking_color_for,
        action_feedback,
        action_feedback_timer,
        chart_focus,
        run_menu_target,
        sidebar: current_scope_id(),
    });
    let show_run_ordinals =
        *use_memo(move || sidebar_needs_run_ordinals(&state.runs.read())).read();
    let listed_now = listed.read();
    let filtered_run_ids = &listed_now.run_ids;

    let in_trash_mode = trash_pick.read().is_some();
    let mut pending_trash = trash_pick.read().clone().unwrap_or_default();
    // A push or a locally confirmed partial mutation can remove runs while
    // bulk mode is open. Never leave those stale identities commit-able.
    let picked = |run: &&RunInfo| pending_trash.contains(&run.run_id);
    if !pending_trash.is_empty() && runs.iter().filter(picked).count() < pending_trash.len() {
        pending_trash = runs
            .iter()
            .filter(picked)
            .map(|run| run.run_id.clone())
            .collect();
        trash_pick.set(Some(pending_trash.clone()));
    }

    // Close the picker when its anchor, the row's ⋯ trigger, unmounts (filtering, a run-list change, Trash mode); merely skipping its render would reopen it with the row.
    let row_gone = |run_id: &String| in_trash_mode || !filtered_run_ids.contains(run_id);
    let mut color_picker_target = picking_color_for.read().clone();
    if let Some(orphan) = color_picker_target.take_if(|target| row_gone(&target.run_id)) {
        picking_color_for.set(None);
        // The picker may own focus; fall back like any other close.
        focus_run_overflow_trigger(orphan.ordinal);
    }
    // The rename editor closes the same way, including one armed after its row unmounted.
    let mut active_rename = rename_target.read().clone();
    if let Some(orphan) = active_rename.take_if(|target| row_gone(&target.run_id)) {
        rename_target.set(None);
        focus_run_overflow_trigger(orphan.ordinal);
    }
    let selected = state.selected_runs.read();
    let kept_run = state.kept_run.read();
    let kept_id = kept_run.as_deref();
    let pending_count = pending_trash.len();
    let active_selected_count = if in_trash_mode {
        pending_count
    } else {
        selected.len()
    };
    let header_padlock_label =
        header_kept_run(kept_id, filtered_run_ids, &selected, &runs).map(|run| {
            format!(
                "{} on {}",
                crate::help::CLEAR_KEPT_HIGHLIGHT,
                sidebar_run_label(run, show_run_ordinals)
            )
        });
    let (select_all, clear_all) = selection_action_labels(in_trash_mode, !filter.read().is_empty());
    let (action_label, action_twin) = if active_selected_count == 0 {
        (select_all, clear_all)
    } else {
        (clear_all, select_all)
    };
    let bulk_move_pending = in_trash_mode && *trash_busy.read();
    let action_feedback_text = action_feedback.read().clone();
    let trash_feedback_text = trash_feedback.read().clone();
    let toast_text = if in_trash_mode {
        ""
    } else if !trash_feedback_text.is_empty() {
        trash_feedback_text.as_str()
    } else {
        action_feedback_text.as_str()
    };
    // Live during a drag, which changes only listed picks and so not this count.
    let outside_filter = if filtered_run_ids.len() == runs.len() {
        0
    } else {
        let listed_picks = filtered_run_ids
            .iter()
            .filter(|id| pending_trash.contains(*id))
            .count();
        pending_count - listed_picks
    };
    rsx! {
        // util/width_drag.js sizes this box with an inline flex-basis mid-drag, so Dioxus must never set a style on it.
        div {
            class: if bulk_move_pending {
                "sidebar sidebar-trash-mode sidebar-trash-busy"
            } else if in_trash_mode {
                "sidebar sidebar-trash-mode"
            } else {
                "sidebar"
            },
            onmouseleave: move |_| set_if_changed(paint, None),
            div { class: "sidebar-actions",
                button {
                    class: "btn-link",
                    disabled: (active_selected_count == 0 && filtered_run_ids.is_empty()) || bulk_move_pending,
                    // The label a click flips to holds the button's size (kymo.css, `[data-width]`).
                    "data-width": action_twin,
                    onmousedown: primary(move |_| {
                        set_if_changed(paint, None);
                        let listed_run_ids = &listed.read().run_ids;
                        if in_trash_mode {
                            if let Some(pick) = trash_pick.write().as_mut() {
                                all_or_none_selection(pick, listed_run_ids);
                            }
                        } else {
                            all_or_none_selection(&mut state.selected_runs.write(), listed_run_ids);
                        }
                    }),
                    span { "{action_label}" }
                }
                div { class: "sidebar-actions-end",
                    if let Some(label) = header_padlock_label {
                        button {
                            id: "sidebar-kept-clear",
                            // Both padlocks' first class, so help shows one note for the two (a family is its text and first class).
                            class: "icon-button",
                            // The note stays generic; the title and accessible name include the run's name, as the header stands apart from its row.
                            title: "{label}",
                            aria_label: "{label}",
                            "data-help": crate::help::CLEAR_KEPT_HIGHLIGHT,
                            // Disabled with its focus heir, the run filter.
                            disabled: bulk_move_pending,
                            onmousedown: primary(move |e| clear_kept(e, state.kept_run, "sidebar-filter")),
                            LockIcon {}
                        }
                    } else if kept_id.is_some() && !in_trash_mode {
                        // The padlock's place, held while a run is kept, so a marker click that hides or shows the kept run leaves the header's size alone. A bulk-mode click picks runs and leaves the markers alone, so bulk mode holds no place.
                        span { class: "sidebar-kept-slot" }
                    }
                    span {
                        class: "sidebar-meta",
                        "data-help": if in_trash_mode { crate::help::COUNTER_TRASH } else { crate::help::COUNTER_SHOWN },
                        // The widest count holds the count's size (kymo.css, `[data-width]`).
                        "data-width": "{runs.len()}/{runs.len()}",
                        aria_live: "polite",
                        aria_atomic: "true",
                        span { "{active_selected_count}/{runs.len()}" }
                    }
                    if in_trash_mode {
                        button {
                            class: "sidebar-trash-cancel icon-button",
                            disabled: bulk_move_pending,
                            title: "Cancel trash selection",
                            aria_label: "Cancel trash selection",
                            onmounted: focus_on_mount,
                            onmousedown: primary(move |_| {
                                trash_feedback.set(String::new());
                                close_trash_picker(trash_pick, paint);
                            }),
                            CloseIcon {}
                        }
                    } else {
                        button {
                            id: "sidebar-trash-trigger",
                            class: "icon-button",
                            title: crate::help::TRASH_SELECT,
                            // It starts the selection; nothing is deleted until the footer's button.
                            aria_label: "Select runs to move to Trash",
                            "data-help": crate::help::TRASH_SELECT,
                            disabled: *trash_busy.read(),
                            onmousedown: primary(move |_| {
                                if *trash_busy.peek() {
                                    return;
                                }
                                trash_feedback.set(String::new());
                                set_if_changed(paint, None);
                                trash_pick.set(Some(HashSet::new()));
                            }),
                            TrashIcon {}
                        }
                    }
                }
            }

            div { class: "sidebar-filter-row",
                input {
                    id: "sidebar-filter",
                    class: "sidebar-filter",
                    "data-help": crate::help::RUN_FILTER,
                    "data-help-within": ":focus",
                    placeholder: "Filter runs",
                    disabled: bulk_move_pending,
                    value: "{filter}",
                    oninput: move |e: Event<FormData>| filter.set(e.value()),
                    // Esc clears, like the navbar filter.
                    onkeydown: move |e: Event<KeyboardData>| {
                        if is_app_escape(&e) && !filter.peek().is_empty() {
                            e.prevent_default();
                            filter.set(String::new());
                        }
                    },
                }
            }

            // highlight.js searches a name group's rows from this id.
            div { id: "sidebar-body", class: "sidebar-body",
                if let Some(message) = run_list_empty_message(runs.len(), filtered_run_ids.len()) {
                    p { class: "sidebar-empty", "{message}" }
                }
                for rows in listed_now.blocks.iter() {
                    RunBlock {
                        key: "{ordinal_block(rows[0].ordinal)}",
                        rows: rows.clone(),
                        selected: block_mask(rows, &selected),
                        pending: block_mask(rows, &pending_trash),
                        kept: kept_id.and_then(|id| rows.iter().position(|run| run.run_id == id)),
                        in_trash_mode,
                        show_run_ordinals,
                        renaming: active_rename.as_ref().filter(|target| rows.iter().any(|run| run.run_id == target.run_id)).cloned(),
                    }
                }
            }

            if in_trash_mode {
                div { class: "sidebar-trash-footer",
                    div { class: "sidebar-trash-footer-meta",
                        span { "Click or drag across runs" }
                        if outside_filter > 0 {
                            span { "{outside_filter} selected outside filter" }
                        }
                    }
                    // Always mounted so the live region exists before its text changes.
                    div { class: "sidebar-trash-warning", role: "status",
                        TextBetweenDrags { paint, text: live_trash_warning(&runs, &pending_trash) }
                    }
                    if !trash_feedback_text.is_empty() {
                        div {
                            class: "sidebar-trash-feedback",
                            role: "status",
                            aria_live: "polite",
                            aria_atomic: "true",
                            "{trash_feedback_text}"
                        }
                    }
                    button {
                        class: "btn btn-primary sidebar-trash-commit",
                        disabled: pending_count == 0 || bulk_move_pending,
                        // The runs this render's footer counts, sorted only when pressed.
                        onmousedown: primary({
                            let project_id = project_id.clone();
                            move |_| {
                                let mut requested = pending_trash.iter().cloned().collect::<Vec<_>>();
                                requested.sort_unstable();
                                submit_trash_runs(project_id.clone(), requested, mutation_ui)
                            }
                        }),
                        TrashIcon {}
                        TextBetweenDrags { paint, text: trash_commit_label(pending_count, bulk_move_pending) }
                    }
                }
            }

            // Dragged by util/width_drag.js, which sizes its parent: it must stay a direct child of `.sidebar`.
            div { class: "sidebar-resize", "data-help": crate::help::RESIZE }
        }

        // Bulk mode draws no ⋯ to open it.
        if !in_trash_mode {
            RunMenu { show_run_ordinals }
        }

        if let Some(ColorPickerTarget { run_id, run_label, ordinal, opened }) = color_picker_target {
            {
                let color = run_color(&run_id, ordinal);
                let (color_run_id, opened_color) = (run_id.clone(), color.clone());
                rsx! {
                    ColorPicker {
                        key: "{opened}",
                        run_id,
                        run_label,
                        current_color: color,
                        anchor_ordinal: ordinal,
                        on_close: move |_| {
                            picking_color_for.set(None);
                            // Only a changed color repaints the run markers and charts.
                            if run_color(&color_run_id, ordinal) != opened_color {
                                let v = *state.color_version.read();
                                state.color_version.set(v + 1);
                            }
                            focus_run_overflow_trigger(ordinal);
                        },
                    }
                }
            }
        }

        div {
            class: "run-copy-feedback",
            role: "status",
            aria_live: "polite",
            aria_atomic: "true",
            title: "{toast_text}",
            // The toast paints a background, so the fade goes on an inner span, rendered only for non-empty text so :empty still matches.
            if !toast_text.is_empty() {
                span { class: "fade-overflow", span { "{toast_text}" } }
            }
        }

    }
}

/// The filtered run list: its ids, which the drag-paint handlers walk, and its runs grouped as the `RunBlock`s render them.
#[derive(PartialEq)]
struct ListedRuns {
    run_ids: Rc<[String]>,
    blocks: Vec<Rc<[Rc<RunInfo>]>>,
}

/// Sidebar state the rows and the run menu share, provided once instead of passed as props.
#[derive(Clone, Copy)]
struct RowContext {
    listed: Memo<ListedRuns>,
    mutation_ui: TrashMutationUi,
    rename_target: Signal<Option<RenameRunTarget>>,
    picking_color_for: Signal<Option<ColorPickerTarget>>,
    action_feedback: Signal<String>,
    action_feedback_timer: Signal<Option<Task>>,
    chart_focus: Memo<Option<String>>,
    /// The ordinal of the run whose ⋯ last opened the run menu.
    run_menu_target: Signal<Option<u64>>,
    sidebar: ScopeId,
}

impl RowContext {
    /// Run `f` in the sidebar's scope, so the tasks it spawns survive their row's removal (a trashed run's row, and the run menu's items for it, unmount at once).
    fn in_sidebar(self, f: impl FnOnce()) {
        Runtime::current().in_scope(self.sidebar, f)
    }

    fn list_place(self) -> ListPlace {
        let body = web_sys::window()
            .and_then(|window| window.document()?.query_selector(".sidebar-body").ok()?);
        ListPlace {
            run_ids: self.listed.read().run_ids.clone(),
            edges: body
                .map(|body| body.get_bounding_client_rect())
                .map(|rect| (rect.top(), rect.bottom())),
        }
    }
}

/// `text` as of the last render with no drag under way. The bulk footer's still-logging line and its button's label use it: a change in either can resize the footer and so the list, which would end the drag and, in a list scrolled to its end, move the rows under the held pointer.
#[component]
fn TextBetweenDrags(paint: Signal<Option<SelectionPaint>>, text: String) -> Element {
    // Not a signal, as it is set during the render that reads it.
    let mut held = use_hook(|| CopyValue::new(String::new()));
    if paint.read().is_none() {
        held.set(text);
    }
    rsx! { "{held}" }
}

/// A padlock's press: clears the keep, which removes both padlocks, and moves focus to `heir` only if a padlock had it.
fn clear_kept(e: Event<MouseData>, mut kept_run: Signal<Option<String>>, heir: &str) {
    e.prevent_default();
    let had_focus = ["run-kept-clear", "sidebar-kept-clear"]
        .into_iter()
        .any(focus_is_within);
    kept_run.set(None);
    if had_focus {
        focus_later(&[heir]);
    }
}

/// Highlight `run` on every chart and in the run list, or clear the highlight.
fn highlight_run(run: Option<&RunInfo>) {
    let call = match run {
        Some(run) => format!(
            "window.__kymo_setHl({},{})",
            js_string(&run.run_id),
            js_string(&run.run_name)
        ),
        None => "window.__kymo_setHl(null)".to_string(),
    };
    let _ = js_sys::eval(&call);
}

const RUN_MENU_ID: &str = "run-overflow-menu";

fn element_by_id(id: &str) -> Option<web_sys::HtmlElement> {
    let element = web_sys::window()?.document()?.get_element_by_id(id)?;
    Some(element.unchecked_into())
}

/// The run menu, if it is open.
fn open_run_menu() -> Option<web_sys::HtmlElement> {
    element_by_id(RUN_MENU_ID).filter(|menu| menu.matches(":popover-open").unwrap_or(false))
}

/// Hide the run menu if it is open, and return whether it was. Hiding it hands focus inside it back to the ⋯ that opened it.
fn hide_run_menu() -> bool {
    let Some(menu) = open_run_menu() else {
        return false;
    };
    let _ = menu.hide_popover();
    true
}

/// Point the run menu at row `ordinal`, whose ⋯ was clicked, before the click's default action toggles it. Only that ⋯ carries `popovertarget`: a browser reports every button that carries it as expanded while the menu is open. `showPopover` with a source can't replace it: a second press on the ⋯ would dismiss the menu, and its click open it again.
fn aim_run_menu(ordinal: u64, mut run_menu_target: Signal<Option<u64>>) {
    let trigger = |ordinal: u64| element_by_id(&run_overflow_trigger_id(ordinal));
    let aimed = *run_menu_target.peek();
    if aimed != Some(ordinal) {
        // Open for another row, it closes first, so the click opens it here rather than closing it.
        hide_run_menu();
        if let Some(previous) = aimed.and_then(trigger) {
            let _ = previous.remove_attribute("popovertarget");
        }
        run_menu_target.set(Some(ordinal));
    }
    // Set even when the target stays: a row that left the list or went through bulk mode comes back with a new ⋯.
    if let Some(trigger) = trigger(ordinal) {
        let _ = trigger.set_attribute("popovertarget", RUN_MENU_ID);
    }
}

/// The ⋯ menu, one for all the rows: a menu in each row, almost never opened, would cost thousands of elements in a long list. It acts on the run whose ⋯ opened it and sits beside that ⋯.
#[component]
fn RunMenu(show_run_ordinals: bool) -> Element {
    let RowContext {
        listed,
        run_menu_target,
        ..
    } = use_context();
    // The run whose ⋯ was clicked last, if it is listed. The handlers below look it up when they run, as the menu can open before it renders that run.
    let target_run = move || {
        let ordinal = (*run_menu_target.read())?;
        listed
            .read()
            .blocks
            .iter()
            .flat_map(|rows| rows.iter())
            .find(|run| run.ordinal == ordinal)
            .cloned()
    };
    let run = target_run();
    // The menu isn't inside its row, so it is closed here when the row leaves the list.
    if let (Some(ordinal), None) = (*run_menu_target.read(), &run) {
        if hide_run_menu() {
            focus_run_overflow_trigger(ordinal);
        }
    }
    let anchor = run
        .as_ref()
        .map(|run| format!("position-anchor: --run-overflow-{};", run.ordinal));
    let label = run
        .as_ref()
        .map(|run| format!("Actions for {}", sidebar_run_label(run, show_run_ordinals)));
    rsx! {
        // One element, its first item included, whatever run it shows: a click can open it before it renders the click's run (Firefox, on Enter), and opening focuses that item.
        div {
            id: RUN_MENU_ID,
            class: "run-overflow-menu",
            style: anchor,
            popover: "auto",
            role: "dialog",
            aria_label: label,
            // A press's default action focuses what it lands on, or <body> when that can't take focus (the divider, a button in WebKit, or an item, which hides this menu on press). Cancelling every press here keeps focus where it was or where the item put it: the picker, the rename input, or the ⋯ the hiding menu hands it back to. Anything added here must let its press bubble to this handler, and a field here could not be focused by clicking it.
            onmousedown: |e| e.prevent_default(),
            // The menu keeps its run highlighted, as the row does: it isn't inside the row, so moving onto it leaves the row.
            onmouseenter: move |_| highlight_run(target_run().as_deref()),
            onmouseleave: |_| highlight_run(None),
            // Enter on another row's ⋯ moves the menu there, which sends no mouseenter if the pointer rests on it before and after.
            ontoggle: move |_| {
                if open_run_menu().is_some_and(|menu| menu.matches(":hover").unwrap_or(false)) {
                    highlight_run(target_run().as_deref());
                }
            },
            button {
                autofocus: true,
                onmousedown: primary(move |_| {
                    if let Some(run) = target_run() {
                        crate::util::clipboard::write_text(&run.run_name);
                    }
                    hide_run_menu();
                }),
                "Copy run name"
            }
            if let Some(run) = run {
                RunMenuItems { display_name: sidebar_run_label(&run, show_run_ordinals), run }
            }
        }
    }
}

/// The run menu's items for `run` after its first.
#[component]
fn RunMenuItems(run: Rc<RunInfo>, display_name: String) -> Element {
    let row = use_context::<RowContext>();
    let RowContext {
        mutation_ui,
        mut rename_target,
        mut picking_color_for,
        mut action_feedback,
        ..
    } = row;
    let TrashMutationUi {
        dashboard: mut state,
        feedback: mut trash_feedback,
        ..
    } = mutation_ui;
    // Marker colors come from localStorage; a changed color bumps this version to repaint them.
    let _ = state.color_version.read();
    let ordinal = run.ordinal;
    let color = run_color(&run.run_id, ordinal);
    let is_kept = state.kept_run.read().as_deref() == Some(run.run_id.as_str());
    rsx! {
        button {
            onmousedown: primary({
                let target = RenameRunTarget {
                    project_id: run.project_id.clone(),
                    run_id: run.run_id.clone(),
                    current_name: run.run_name.clone(),
                    display_label: display_name.clone(),
                    ordinal,
                };
                move |_| {
                    trash_feedback.set(String::new());
                    action_feedback.set(String::new());
                    hide_run_menu();
                    rename_target.set(Some(target.clone()));
                }
            }),
            "Rename"
        }
        button {
            onmousedown: primary({
                let (run_id, run_label) = (run.run_id.clone(), display_name.clone());
                move |_| {
                    action_feedback.set(String::new());
                    // The picker is anchored to the row trigger, so pointer and keyboard activation place it identically after the menu exits.
                    hide_run_menu();
                    let opened = picking_color_for.peek().as_ref().map_or(0, |target| target.opened + 1);
                    picking_color_for.set(Some(ColorPickerTarget {
                        run_id: run_id.clone(),
                        run_label: run_label.clone(),
                        ordinal,
                        opened,
                    }));
                }
            }),
            span {
                class: "run-menu-color-swatch",
                style: "background: {color};",
                aria_hidden: "true",
            }
            "Change color…"
        }
        button {
            onmousedown: primary({
                let run = run.clone();
                move |_| {
                    hide_run_menu();
                    state.kept_run.set((!is_kept).then(|| run.run_id.clone()));
                }
            }),
            LockIcon {}
            if is_kept {
                "Clear highlight"
            } else {
                "Keep highlighted"
            }
        }
        div { class: "run-overflow-divider" }
        button {
            "data-help": crate::help::TRASH_RUN,
            onmousedown: primary({
                let project_id = run.project_id.clone();
                let run_id = run.run_id.clone();
                move |_| {
                    hide_run_menu();
                    row.in_sidebar(|| submit_trash_runs(project_id.clone(), vec![run_id.clone()], mutation_ui));
                }
            }),
            TrashIcon {}
            "Delete"
            // The bulk footer warns of this for a selection; a single Delete has no other step to say it in.
            if crate::state::app_state::is_live(&run) {
                span { class: "run-menu-warning", "Still logging; new points will be dropped" }
            }
        }
    }
}

/// A run's status and name, in its row's link or, in Trash mode, a span.
fn status_and_name(run: &RunInfo, show_run_ordinals: bool) -> Element {
    let display_name = sidebar_run_label(run, show_run_ordinals);
    rsx! {
        RunStatusIcon { status: run.status() }
        // The shared host stays in flow while its pointer-transparent name pops out on hover.
        span { class: "run-name-host fade-overflow", "data-help": show_run_ordinals.then_some(crate::help::RUN_NUMBER),
            span { class: "run-name", "{display_name}" }
        }
    }
}

/// A row's link to its run page, carrying the focused chart. It takes the run, not its contents as children: those differ at every render of the row, so each marker change rebuilt the link (Show all took a quarter longer at 6,000 runs).
/// It renders the anchor itself and reads only the chart-focus memo, since the router's `Link` reads the whole route and so re-renders on every navigation, a maximize included.
#[component]
fn RunLink(run: Rc<RunInfo>, show_run_ordinals: bool) -> Element {
    let RowContext { chart_focus, .. } = use_context();
    let route = Route::RunPage {
        project_id: PathId(run.project_id.clone()),
        run_id: PathId(run.run_id.clone()),
        chart: chart_focus().into(),
    };
    let href = router().prefix().unwrap_or_default() + &route.to_string();
    rsx! {
        a {
            class: "run-details run-details-link",
            href,
            // Like `Link`: a plain primary click navigates in place; modified and other clicks keep the browser's behavior.
            onclick: move |e: MouseEvent| {
                if e.modifiers().is_empty() && e.trigger_button() == Some(MouseButton::Primary) {
                    e.prevent_default();
                    navigator().push(route.clone());
                }
            },
            {status_and_name(&run, show_run_ordinals)}
        }
    }
}

/// Consecutive runs that share an ordinal block (`ordinal_block`), with bitmasks marking which are selected or picked, and the kept run's place among them. Off screen, the browser skips a block as one box (kymo.css), and a render that changes none of its rows skips them too. Runs list newest first and an ordinal never changes, so a new run joins the top block, or starts a new one, and leaves the others as they are.
#[component]
fn RunBlock(
    rows: Rc<[Rc<RunInfo>]>,
    selected: u32,
    pending: u32,
    kept: Option<usize>,
    in_trash_mode: bool,
    show_run_ordinals: bool,
    renaming: Option<RenameRunTarget>,
) -> Element {
    rsx! {
        div { class: "sidebar-run-block", style: "--rows: {rows.len()}",
            for (i, run) in rows.iter().enumerate() {
                RunRow {
                    key: "{run.run_id}",
                    run: run.clone(),
                    is_selected: selected & (1 << i) != 0,
                    is_pending_trash: pending & (1 << i) != 0,
                    is_kept: kept == Some(i),
                    in_trash_mode,
                    show_run_ordinals,
                    renaming: renaming.as_ref().filter(|target| target.run_id == run.run_id).cloned(),
                }
            }
        }
    }
}

/// One run row, its own component so a selection change re-renders only the rows whose props it changes.
#[component]
fn RunRow(
    run: Rc<RunInfo>,
    is_selected: bool,
    is_pending_trash: bool,
    is_kept: bool,
    in_trash_mode: bool,
    show_run_ordinals: bool,
    renaming: Option<RenameRunTarget>,
) -> Element {
    let row = use_context::<RowContext>();
    let RowContext {
        mutation_ui,
        mut rename_target,
        mut action_feedback,
        action_feedback_timer,
        run_menu_target,
        ..
    } = row;
    let TrashMutationUi {
        dashboard: mut state,
        picker: mut trash_pick,
        mut paint,
        busy: trash_busy,
        ..
    } = mutation_ui;
    // Marker colors come from localStorage; a changed color bumps this version to repaint them.
    let _ = state.color_version.read();
    // Each handler holds the row's run, not copies of its strings.
    let [run_select, run_key, run_hover, run_visibility_start, run_toggle] =
        std::array::from_fn(|_| run.clone());
    let ordinal = run.ordinal;
    let color = run_color(&run.run_id, ordinal);
    let display_name = sidebar_run_label(&run, show_run_ordinals);
    rsx! {
        div {
            class: if is_pending_trash {
                "sidebar-run sidebar-run-trash-selected"
            } else {
                "sidebar-run"
            },
            // highlight.js finds the highlighted run's row by its id, and a name group's rows by the name.
            id: "sidebar-run-{run.run_id}",
            "data-run-id": "{run.run_id}",
            "data-run-name": "{run.run_name}",
            role: in_trash_mode.then_some("checkbox"),
            tabindex: (in_trash_mode && !*trash_busy.read()).then_some("0"),
            aria_checked: in_trash_mode.then_some(is_pending_trash),
            aria_disabled: in_trash_mode.then(|| *trash_busy.read()),
            aria_label: in_trash_mode.then(|| format!("Select {display_name} for Trash")),
            // util/kb_activate.js sends ARIA checkboxes a paired down/up for a click with detail 0.
            // Physical presses come here directly and keep paint armed.
            onmousedown: primary(move |_| {
                if !in_trash_mode || *trash_busy.peek() {
                    return;
                }
                let mut trash = trash_pick.write();
                let Some(pick) = trash.as_mut() else {
                    return;
                };
                paint.set(Some(SelectionPaint::begin(pick, &run_select.run_id, row.list_place())));
            }),
            onkeydown: move |e: Event<KeyboardData>| {
                if in_trash_mode
                    && !*trash_busy.peek()
                    && (e.key() == Key::Enter
                        || e.key() == Key::Character(" ".to_string()))
                {
                    // Cancel repeats too, or a held Space scrolls the list.
                    e.prevent_default();
                    if e.is_auto_repeating() {
                        return;
                    }
                    set_if_changed(paint, None);
                    let mut trash = trash_pick.write();
                    let Some(pick) = trash.as_mut() else {
                        return;
                    };
                    toggle_membership(pick, &run_key.run_id);
                }
            },
            // In normal mode hover highlights this run on every chart, unless a run is kept.
            // Trash mode keeps hover local to the deletion-selection row.
            onmouseenter: move |e: Event<MouseData>| {
                if !e.held_buttons().contains(MouseButton::Primary)
                    || paint.peek().is_none()
                {
                    // The window bridge delivers release asynchronously; hover without a held primary button clears stale paint.
                    set_if_changed(paint, None);
                } else {
                    let list = row.list_place();
                    if let Some(range) = advance_selection_paint(&mut paint.write(), &list, &run_hover.run_id) {
                        if in_trash_mode {
                            if trash_pick.peek().as_ref().is_some_and(|pick| range.changes(pick)) {
                                if let Some(pick) = trash_pick.write().as_mut() {
                                    range.apply(pick);
                                }
                            }
                        } else if range.changes(&state.selected_runs.peek()) {
                            range.apply(&mut state.selected_runs.write());
                        }
                    }
                }
                if in_trash_mode {
                    return;
                }
                highlight_run(Some(&run_hover));
            },
            onmouseleave: move |_| {
                if !in_trash_mode {
                    highlight_run(None);
                }
            },
            if in_trash_mode {
                span { class: "run-marker-toggle",
                    "aria-hidden": "true",
                    "data-help": crate::help::TRASH_MARKING,
                    span {
                        // Keep chart visibility visible in Trash mode; the selected row class adds deletion fill and its warning halo without a second state check.
                        class: if is_selected {
                            "run-marker run-marker-filled"
                        } else {
                            "run-marker"
                        },
                        style: "--run-color: {color};",
                    }
                }
            } else {
                // Native checkbox semantics stay intact while the specialized CSS presents the run color as a filled (visible) or hollow (hidden) circle.
                // The label owns the full-height hit target and the row's left padding.
                label {
                    class: "run-marker-toggle",
                    "data-help": crate::help::VISIBILITY_DRAG,
                    onmousedown: primary(move |e: Event<MouseData>| {
                        // Paint visibility without taking keyboard focus from another control.
                        e.prevent_default();
                        paint.set(Some(SelectionPaint::begin(
                            &mut state.selected_runs.write(),
                            &run_visibility_start.run_id,
                            row.list_place(),
                        )));
                    }),
                    // Cancel the originating pointer click on the label: WebKit forwards it to the input with detail 0, indistinguishable from keyboard activation. This prevents a second toggle after painting on press.
                    onclick: move |e: Event<MouseData>| {
                        if e.data().as_web_event().detail() != 0 {
                            e.prevent_default();
                        }
                    },
                    // WebKit also activates native checkboxes on auxiliary clicks.
                    onauxclick: move |e: Event<PointerData>| e.prevent_default(),
                    input {
                        r#type: "checkbox",
                        class: "run-marker run-marker-input",
                        checked: is_selected,
                        style: "--run-color: {color};",
                        // The row names the run; the accessible name carries it.
                        title: if is_selected { "Hide run" } else { "Show run" },
                        aria_label: "{display_name} visible on charts",
                        onchange: move |_| {
                            toggle_membership(&mut state.selected_runs.write(), &run_toggle.run_id);
                        },
                    }
                }
            }
            if in_trash_mode {
                span { class: "run-details", {status_and_name(&run, show_run_ordinals)} }
            } else {
                if let Some(target) = renaming {
                    span { class: "run-details",
                        RunStatusIcon { status: run.status() }
                        InlineRunRename {
                            target,
                            on_close: move |restore_focus: bool| {
                                rename_target.set(None);
                                if restore_focus {
                                    focus_run_overflow_trigger(ordinal);
                                }
                            },
                            on_renamed: move |run_name: String| {
                                row.in_sidebar(|| {
                                    flash_feedback(
                                        action_feedback,
                                        action_feedback_timer,
                                        format!("Renamed to “{run_name}”"),
                                    )
                                });
                            },
                            on_error: move |message: String| {
                                action_feedback.set(message);
                            },
                        }
                    }
                } else {
                    RunLink { run: run.clone(), show_run_ordinals }
                    // The kept run's padlock (the run menu's Keep highlighted) clears it, left of where the ⋯ shows; like the ⋯, it gives way to an inline rename.
                    if is_kept {
                        button {
                            id: "run-kept-clear",
                            class: "icon-button run-kept-clear",
                            title: crate::help::CLEAR_KEPT_HIGHLIGHT,
                            aria_label: format!("{} on {display_name}", crate::help::CLEAR_KEPT_HIGHLIGHT),
                            "data-help": crate::help::CLEAR_KEPT_HIGHLIGHT,
                            onmousedown: primary(move |e| clear_kept(e, state.kept_run, &run_overflow_trigger_id(ordinal))),
                            LockIcon {}
                        }
                    }
                }
                button {
                    id: run_overflow_trigger_id(ordinal),
                    class: "run-overflow-trigger icon-button",
                    style: "anchor-name: --run-overflow-{ordinal};",
                    title: crate::help::MORE_ACTIONS,
                    // Hard to find: shown on every row while help's notes show (kymo.css).
                    "data-help": crate::help::MORE_ACTIONS,
                    aria_label: "More actions for {display_name}",
                    aria_haspopup: "dialog",
                    aria_controls: RUN_MENU_ID,
                    onclick: move |_| aim_run_menu(ordinal, run_menu_target),
                    MoreIcon {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dioxus::dioxus_core::Mutation;

    #[test]
    fn trash_button_count_changes_only_between_drags() {
        type Signals = (Signal<Option<SelectionPaint>>, Signal<HashSet<String>>);
        fn footer() -> Element {
            let (paint, picked) = use_context::<Signals>();
            let text = trash_commit_label(picked.read().len(), false);
            rsx! { TextBetweenDrags { paint, text } }
        }
        fn new_text(dom: &mut VirtualDom, change: impl FnOnce()) -> Option<String> {
            dom.in_runtime(change);
            let edits = dom.render_immediate_to_vec().edits;
            edits.into_iter().find_map(|edit| match edit {
                Mutation::SetText { value, .. } => Some(value),
                _ => None,
            })
        }
        let mut dom = VirtualDom::new(footer);
        let (mut paint, mut picked): Signals = dom.in_scope(ScopeId::ROOT, || {
            (Signal::new(None), Signal::new(HashSet::new()))
        });
        dom.provide_root_context((paint, picked));
        dom.rebuild_in_place();

        let list = || ListPlace {
            run_ids: ["a", "b", "c"].map(String::from).into(),
            edges: Some((80.0, 800.0)),
        };
        let header_click = move || all_or_none_selection(&mut picked.write(), &list().run_ids);
        assert_eq!(
            new_text(&mut dom, header_click).as_deref(),
            Some("Move 3 runs to Trash")
        );
        // Unpick two rows in one drag. Only release updates the label.
        let press = || {
            let drag = SelectionPaint::begin(&mut picked.write(), "a", list());
            paint.set(Some(drag));
        };
        assert_eq!(new_text(&mut dom, press), None);
        let enter = || {
            advance_selection_paint(&mut paint.write(), &list(), "b")
                .unwrap()
                .apply(&mut picked.write());
        };
        assert_eq!(new_text(&mut dom, enter), None);
        assert_eq!(
            new_text(&mut dom, || paint.set(None)).as_deref(),
            Some("Move 1 run to Trash")
        );
        assert_eq!(
            new_text(&mut dom, header_click).as_deref(),
            Some("Move to Trash")
        );
    }
}
