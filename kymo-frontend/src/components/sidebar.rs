mod view;

pub use view::{RunStatusIcon, Sidebar};

use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use dioxus::core::Task;
use dioxus::html::input_data::MouseButton;
use dioxus::prelude::*;
use dioxus::web::WebEventExt;
use wasm_bindgen::JsCast;

use crate::components::color_picker::ColorPicker;
use crate::components::icons::{CloseIcon, LockIcon, MoreIcon, TrashIcon};
use crate::components::uplot_chart::run_color;
use crate::grpc::proto::{RunInfo, RunStatus, TrashRunOutcome, TrashRunResult};
use crate::grpc::GrpcClient;
use crate::route::{PathId, Route};
use crate::state::app_state::{find_run, request_refresh};
use crate::state::trash::lookup_trashed_runs;
use crate::state::DashboardState;
use crate::util::{is_app_escape, js_bridge::js_string, local_storage, primary, set_if_changed};

/// A transport cut, not a product limit. Arbitrarily large selections are
/// sent sequentially so one WebSocket frame and one response stay modest.
const TRASH_RPC_CHUNK: usize = 256;
const MAX_RUN_NAME_BYTES: usize = 2_048;

#[derive(PartialEq)]
struct SelectionPaint {
    value: bool,
    last_run_id: String,
    list: ListPlace,
}

/// The listed runs, in order, and their scroller's top and bottom in the window. While these stay the same, only a scroll moves the rows. `TextBetweenDrags` keeps a drag's own picks from changing them.
#[derive(PartialEq)]
struct ListPlace {
    run_ids: Rc<[String]>,
    edges: Option<(f64, f64)>,
}

#[derive(Debug, PartialEq, Eq)]
struct TrashMutationSummary {
    succeeded: HashSet<String>,
    failed: HashSet<String>,
    first_failure: Option<String>,
}

#[derive(Clone, Copy)]
struct TrashMutationUi {
    dashboard: DashboardState,
    picker: Signal<Option<HashSet<String>>>,
    paint: Signal<Option<SelectionPaint>>,
    busy: Signal<bool>,
    feedback: Signal<String>,
}

#[derive(Clone, PartialEq)]
struct RenameRunTarget {
    project_id: String,
    run_id: String,
    current_name: String,
    display_label: String,
    ordinal: u64,
}

#[derive(Clone)]
struct ColorPickerTarget {
    run_id: String,
    run_label: String,
    ordinal: u64,
    /// Numbers each "Change color…" to key the picker: a browser can hide an open popover without its toggle event (WebKit's showModal and element fullscreen), and only a fresh mount shows it again.
    opened: u64,
}

/// Whether any name repeats; callers then give every entry its "#ordinal", not just the repeats.
pub(crate) fn names_repeat<'a>(names: impl IntoIterator<Item = &'a str>) -> bool {
    let mut seen = HashSet::new();
    names.into_iter().any(|name| !seen.insert(name))
}

pub(crate) fn sidebar_needs_run_ordinals(runs: &[RunInfo]) -> bool {
    names_repeat(runs.iter().map(|run| run.run_name.as_str()))
}

/// Whether the run filter's text (lowercased) finds a run: in its name, in its ID, or in its number, which may be typed as the list shows it, with a `#`.
pub(crate) fn run_matches_filter(run: &RunInfo, filter: &str) -> bool {
    filter.is_empty()
        || run.run_name.to_lowercase().contains(filter)
        || run.run_id.to_lowercase().contains(filter)
        || run
            .ordinal
            .to_string()
            .contains(filter.strip_prefix('#').unwrap_or(filter))
}

pub(crate) fn sidebar_run_label(run: &RunInfo, show_ordinal: bool) -> String {
    if show_ordinal {
        format!("{} #{}", run.run_name, run.ordinal)
    } else {
        run.run_name.clone()
    }
}

/// The kept run as highlight.js takes it: its id, and its current name, so same-name grouping follows a rename. None once the run has left the list (the dashboard then clears the keep).
fn kept_highlight(run_id: &str, runs: &[RunInfo]) -> Option<(String, String)> {
    find_run(runs, run_id).map(|run| (run.run_id.clone(), run.run_name.clone()))
}

/// The kept run the run list's header offers to clear: while its row is filtered out or its marker is off, in bulk mode too.
fn header_kept_run<'a>(
    kept: Option<&str>,
    listed: &[String],
    hidden: &HashSet<String>,
    runs: &'a [RunInfo],
) -> Option<&'a RunInfo> {
    let run_id = kept?;
    if !hidden.contains(run_id) && listed.iter().any(|id| id == run_id) {
        return None;
    }
    find_run(runs, run_id)
}

/// A run's ordinal block (`RunBlock`): 32 ordinals, one bit each of the block's `u32` masks. Ordinals are unique in a project, so a block holds at most 32 runs.
fn ordinal_block(ordinal: u64) -> u64 {
    ordinal / u64::from(u32::BITS)
}

/// The listed runs in ordinal blocks: consecutive runs whose ordinals share a block.
fn run_blocks(runs: &[Rc<RunInfo>]) -> Vec<Rc<[Rc<RunInfo>]>> {
    runs.chunk_by(|a, b| ordinal_block(a.ordinal) == ordinal_block(b.ordinal))
        .map(Rc::from)
        .collect()
}

/// Which of a block's runs are in `set`, as bits.
fn block_mask(rows: &[Rc<RunInfo>], set: &HashSet<String>) -> u32 {
    rows.iter()
        .enumerate()
        .filter(|(_, run)| set.contains(&run.run_id))
        .fold(0, |mask, (i, _)| mask | 1 << i)
}

fn hidden_runs_key(project_id: &str) -> String {
    format!("kymo_hidden_runs_{project_id}")
}

/// The run ids saved as JSON under `key`, if any are.
fn read_run_ids(key: &str) -> Option<HashSet<String>> {
    serde_json::from_str(&local_storage::get(key)?).ok()
}

fn store_hidden_runs(project_id: &str, hidden: &HashSet<String>) -> bool {
    let saved = serde_json::to_string(hidden).expect("run IDs always serialize as JSON strings");
    local_storage::set(&hidden_runs_key(project_id), &saved)
}

/// Loads the runs the user hid, at the project's first list. Only then is an older selection converted: against a later list, a run that started since would count as hidden.
pub(crate) fn load_hidden_runs(state: DashboardState, runs: &[RunInfo]) {
    let project_id = state.project_id.peek();
    let hidden = read_run_ids(&hidden_runs_key(&project_id)).or_else(|| {
        let hidden = converted_hidden_runs(runs, &saved_shown_runs(&project_id)?);
        // The old value stays until a change, for a rolled-back bundle.
        store_hidden_runs(&project_id, &hidden);
        Some(hidden)
    });
    set_hidden_runs(state, hidden.unwrap_or_default());
}

/// Picks up what other tabs hid or showed, unless this one holds changes the browser refused to save. Limit: a choice made in either tab meanwhile can then be lost.
fn reload_hidden_runs(state: DashboardState) {
    if *state.hidden_runs.peek() == *state.saved_hidden_runs.peek() {
        if let Some(hidden) = read_run_ids(&hidden_runs_key(&state.project_id.peek())) {
            set_hidden_runs(state, hidden);
        }
    }
}

fn set_hidden_runs(mut state: DashboardState, hidden: HashSet<String>) {
    state.saved_hidden_runs.set(hidden.clone());
    set_if_changed(state.hidden_runs, hidden);
}

/// Saves the runs the user hid or showed in this tab since the last save. The rest stay as saved, maybe by another tab.
fn save_hidden_runs(mut state: DashboardState) {
    let hidden = state.hidden_runs.read();
    let before = state.saved_hidden_runs.peek();
    if *hidden == *before {
        return;
    }
    let project_id = state.project_id.peek();
    let saved = read_run_ids(&hidden_runs_key(&project_id));
    let mut saved = saved.unwrap_or_else(|| before.clone());
    apply_change(&mut saved, &before, &hidden);
    drop(before);
    if store_hidden_runs(&project_id, &saved) {
        state.saved_hidden_runs.set(hidden.clone());
        local_storage::remove(&selected_runs_key(&project_id));
        remove_owned_legacy_run_selections(&project_id);
    }
}

/// Applies the change from `before` to `now` to `saved`.
fn apply_change(saved: &mut HashSet<String>, before: &HashSet<String>, now: &HashSet<String>) {
    saved.retain(|run_id| now.contains(run_id) || !before.contains(run_id));
    saved.extend(now.difference(before).cloned());
}

/// The hidden runs of a selection saved as the `shown` ones: every other run, as one that started since looks the same. Two cases hide none, taking the others as started since, though the user may have hidden them: all of them are newer than the shown runs, or the shown runs have all left the list. With none shown, the user had hidden all.
fn converted_hidden_runs(runs: &[RunInfo], shown: &HashSet<String>) -> HashSet<String> {
    let (listed, others): (Vec<_>, Vec<_>) =
        runs.iter().partition(|run| shown.contains(&run.run_id));
    let newest = listed.iter().map(|run| run.ordinal).max();
    if !shown.is_empty() && others.iter().all(|run| Some(run.ordinal) > newest) {
        return HashSet::new();
    }
    others.iter().map(|run| run.run_id.clone()).collect()
}

/// The shown runs in the formats saved before the hidden ones were.
fn saved_shown_runs(project_id: &str) -> Option<HashSet<String>> {
    read_run_ids(&selected_runs_key(project_id))
        .or_else(|| read_run_ids(&legacy_selected_runs_v2_key(project_id)))
        .or_else(|| {
            let v1 = local_storage::get(&legacy_selected_runs_v1_key(project_id))?;
            let run_ids = v1.split(',').filter(|run_id| !run_id.is_empty());
            Some(run_ids.map(str::to_string).collect())
        })
}

fn selected_runs_key(project_id: &str) -> String {
    format!("kymo_selected_runs_v2_{project_id}")
}

fn legacy_selected_runs_v2_key(project_id: &str) -> String {
    format!("mkdb2_selected_runs_v2_{project_id}")
}

fn legacy_selected_runs_v1_key(project_id: &str) -> String {
    format!("mkdb2_selected_runs_{project_id}")
}

/// Removes this project's legacy selections. Its v2 key is project `v2_<id>`'s v1 key: the value there is this project's if it is JSON, the other's if it is a comma-separated list.
fn remove_owned_legacy_run_selections(project_id: &str) {
    let v2 = legacy_selected_runs_v2_key(project_id);
    if read_run_ids(&v2).is_some() {
        local_storage::remove(&v2);
    }
    let v1 = legacy_selected_runs_v1_key(project_id);
    if read_run_ids(&v1).is_none() {
        local_storage::remove(&v1);
    }
}

/// Warns, never blocks (docs/run-deletion-ui.md).
fn live_trash_warning(runs: &[RunInfo], pending: &HashSet<String>) -> String {
    let live = runs
        .iter()
        .filter(|run| crate::state::app_state::is_live(run) && pending.contains(&run.run_id))
        .count();
    match live {
        0 => String::new(),
        1 => "1 selected run is still logging; its new points will be dropped.".to_string(),
        n => format!("{n} selected runs are still logging; their new points will be dropped."),
    }
}

/// The label of the bulk footer's button, which starts the move.
fn trash_commit_label(count: usize, busy: bool) -> String {
    match count {
        _ if busy => "Moving to Trash…".to_string(),
        0 => "Move to Trash".to_string(),
        1 => "Move 1 run to Trash".to_string(),
        n => format!("Move {n} runs to Trash"),
    }
}

fn result_failure(result: &TrashRunResult) -> String {
    if !result.error.is_empty() {
        return result.error.clone();
    }
    match result.outcome() {
        TrashRunOutcome::NotFound => "run not found".to_string(),
        TrashRunOutcome::Expired => "recovery already expired".to_string(),
        TrashRunOutcome::Error => "server could not move the run".to_string(),
        TrashRunOutcome::Unknown => "unknown server result".to_string(),
        _ => "run was not moved".to_string(),
    }
}

fn summarize_trash_results(
    requested: &[String],
    results: &HashMap<String, Result<(), String>>,
) -> TrashMutationSummary {
    let mut succeeded = HashSet::new();
    let mut failed = HashSet::new();
    let mut first_failure = None;
    for run_id in requested {
        let failure = match results.get(run_id) {
            Some(Ok(())) => {
                succeeded.insert(run_id.clone());
                continue;
            }
            Some(Err(message)) => message.as_str(),
            None => "server omitted a run result",
        };
        failed.insert(run_id.clone());
        first_failure.get_or_insert_with(|| failure.to_string());
    }
    TrashMutationSummary {
        succeeded,
        failed,
        first_failure,
    }
}

fn submit_trash_runs(project_id: String, requested: Vec<String>, ui: TrashMutationUi) {
    let mut busy = ui.busy;
    let mut feedback = ui.feedback;
    if requested.is_empty() || *busy.peek() {
        return;
    }
    busy.set(true);
    feedback.set(String::new());
    spawn(async move {
        let grpc = GrpcClient::new();
        let mut results = HashMap::<String, Result<(), String>>::new();
        let mut ambiguous = Vec::new();
        for (chunk_index, chunk) in requested.chunks(TRASH_RPC_CHUNK).enumerate() {
            match grpc.trash_runs(&project_id, chunk).await {
                Ok(response) => {
                    let mut returned = response
                        .results
                        .into_iter()
                        .map(|result| (result.run_id.clone(), result))
                        .collect::<HashMap<_, _>>();
                    for run_id in chunk {
                        let Some(result) = returned.remove(run_id) else {
                            ambiguous.push(run_id.clone());
                            continue;
                        };
                        let outcome = match result.outcome() {
                            TrashRunOutcome::Trashed | TrashRunOutcome::AlreadyTrashed => Ok(()),
                            TrashRunOutcome::Error | TrashRunOutcome::Unknown => {
                                ambiguous.push(run_id.clone());
                                Err(result_failure(&result))
                            }
                            _ => Err(result_failure(&result)),
                        };
                        results.insert(run_id.clone(), outcome);
                    }
                }
                Err(status) => {
                    let first = chunk_index * TRASH_RPC_CHUNK;
                    // Only this chunk may have run, and not even it if it was never sent; the chunks after it never were.
                    let may_have_run = !crate::grpc::not_sent(&status);
                    for (offset, run_id) in requested[first..].iter().enumerate() {
                        let error = if offset >= chunk.len() {
                            "not sent after the connection failed".to_string()
                        } else if may_have_run {
                            ambiguous.push(run_id.clone());
                            format!("the request did not return a result: {}", status.message())
                        } else {
                            status.message().to_string()
                        };
                        results.insert(run_id.clone(), Err(error));
                    }
                    break;
                }
            }
        }

        // Verify only missing or uncertain results; a failed lookup leaves those runs selected.
        if !ambiguous.is_empty() {
            feedback.set("Verifying uncertain results…".to_string());
            if let Ok(records) = lookup_trashed_runs(&project_id, &ambiguous).await {
                let confirmed = records
                    .iter()
                    .filter_map(|record| record.run.as_ref())
                    .filter(|run| run.project_id == project_id)
                    .map(|run| run.run_id.as_str())
                    .collect::<HashSet<_>>();
                for run_id in &ambiguous {
                    if confirmed.contains(run_id.as_str()) {
                        results.insert(run_id.clone(), Ok(()));
                    }
                }
            }
        }
        apply_trash_results(&results, &requested, ui);
        // Reconcile the list, which also covers outcome-unknown transport failures: the server may have committed a chunk whose response was lost.
        request_refresh(ui.dashboard.runs_refresh);
        busy.set(false);
    });
}

fn apply_trash_results(
    results: &HashMap<String, Result<(), String>>,
    requested: &[String],
    ui: TrashMutationUi,
) {
    let mut picker = ui.picker;
    let mut feedback = ui.feedback;
    let summary = summarize_trash_results(requested, results);
    // Read before the row unmounts: once it has, focus is on the page either way.
    let heir = match requested {
        [run_id] if summary.succeeded.contains(run_id) => row_focus_heir(run_id),
        _ => None,
    };
    if !summary.succeeded.is_empty() {
        let mut left = ui.dashboard.runs.peek().clone();
        left.retain(|run| !summary.succeeded.contains(&run.run_id));
        ui.dashboard.replace_runs(left);
    }

    if picker.peek().is_some() {
        if summary.failed.is_empty() {
            close_trash_picker(picker, ui.paint);
        } else {
            picker.set(Some(summary.failed.clone()));
        }
    }
    if let Some(heir) = heir {
        focus_when_mounted(&heir, Some(".sidebar-filter:not(:disabled)"), false);
    }

    let moved = summary.succeeded.len();
    let failed = summary.failed.len();
    let failure_detail = summary.first_failure.as_deref().unwrap_or("unknown error");
    let message = match (moved, failed) {
        (moved, 0) => format!(
            "Moved {moved} {} to Trash.",
            if moved == 1 { "run" } else { "runs" }
        ),
        (0, failed) => format!(
            "Couldn’t move {failed} {}: {}",
            if failed == 1 { "run" } else { "runs" },
            failure_detail
        ),
        (moved, failed) => format!(
            "Moved {moved}; {failed} failed or unresolved and remain selected: {failure_detail}",
        ),
    };
    feedback.set(message.clone());
    // A normal-row Trash and a fully successful bulk operation leave bulk
    // mode, so their toast should not occupy the sidebar indefinitely. Partial
    // failures stay inline beside the selected retry set until retry/cancel.
    if picker.peek().is_none() {
        spawn(async move {
            gloo_timers::future::sleep(std::time::Duration::from_secs(4)).await;
            if feedback.peek().as_str() == message.as_str() {
                feedback.set(String::new());
            }
        });
    }
}

fn set_membership(selected: &mut HashSet<String>, run_id: &str, value: bool) {
    if value {
        selected.insert(run_id.to_string());
    } else {
        selected.remove(run_id);
    }
}

/// Flips one run's membership and reports the value it landed on.
fn toggle_membership(selected: &mut HashSet<String>, run_id: &str) -> bool {
    let value = !selected.contains(run_id);
    set_membership(selected, run_id, value);
    value
}

fn all_or_none_selection(selected: &mut HashSet<String>, listed: &[String]) {
    if selected.is_empty() {
        selected.extend(listed.iter().cloned());
    } else {
        selected.clear();
    }
}

/// The header action's two labels: for nothing picked or shown (it picks or shows all) and for something (it clears or hides all).
fn selection_action_labels(
    in_trash_mode: bool,
    filter_active: bool,
) -> (&'static str, &'static str) {
    match (in_trash_mode, filter_active) {
        (false, false) => ("Show all", "Hide all"),
        (false, true) => ("Show all listed", "Hide all"),
        (true, false) => ("Select all", "Select none"),
        (true, true) => ("Select all listed", "Select none"),
    }
}

fn run_list_empty_message(total: usize, visible: usize) -> Option<&'static str> {
    if total == 0 {
        Some("No runs")
    } else if visible == 0 {
        Some("No matching runs")
    } else {
        None
    }
}

impl SelectionPaint {
    fn begin(selected: &mut HashSet<String>, run_id: &str, list: ListPlace) -> Self {
        Self {
            value: toggle_membership(selected, run_id),
            last_run_id: run_id.to_string(),
            list,
        }
    }
}

/// The rows crossed in one step of a drag. Check them before borrowing the selection for writing, which would notify its readers even on a backtrack.
struct PaintRange<'a> {
    ids: &'a [String],
    value: bool,
}

impl PaintRange<'_> {
    fn changes(&self, set: &HashSet<String>) -> bool {
        self.ids.iter().any(|id| set.contains(id) != self.value)
    }

    fn apply(&self, set: &mut HashSet<String>) {
        for id in self.ids {
            set_membership(set, id, self.value);
        }
    }
}

/// Advance the drag to `run_id`, a backtrack included, and return the runs from its last row to `run_id`. If the list has changed or moved since the press, the drag ends instead (None): the row may have come to the pointer, not the pointer to the row.
fn advance_selection_paint<'a>(
    paint: &mut Option<SelectionPaint>,
    list: &'a ListPlace,
    run_id: &str,
) -> Option<PaintRange<'a>> {
    // Put back only if it goes on, so an early return ends it.
    let mut active = paint.take().filter(|active| active.list == *list)?;
    let position = |id: &str| list.run_ids.iter().position(|listed| listed == id);
    let (from, to) = (position(&active.last_run_id)?, position(run_id)?);
    run_id.clone_into(&mut active.last_run_id);
    let value = active.value;
    *paint = Some(active);
    Some(PaintRange {
        ids: &list.run_ids[from.min(to)..=from.max(to)],
        value,
    })
}

/// Ends drag-paint on any primary release, pointer cancellation, or window blur, and handles bulk-mode Escape below native top-layer surfaces. `js_bridge` owns predecessor eviction and late-drop fencing.
const SIDEBAR_PICK_BRIDGE_JS: &str = r#"(()=>{
function send(kind){try{dioxus.send(kind);}catch(_){td();}}
// Only a press that landed on a run row can arm a gesture, in either mode, so tracking that here keeps every other release in the app from crossing into WASM to run a no-op. Over-approximating is fine: Rust may decline to arm, and a spurious 'end' is idempotent.
let armed=false;
function arm(e){if(e.button===0&&e.target.closest&&e.target.closest('.sidebar-run'))armed=true;}
function end(e){if(e.type==='mouseup'&&e.button!==0)return;if(!armed)return;armed=false;send('end');}
function key(e){
  // Bulk mode is a page-level Esc layer: it takes Esc that no in-app layer consumed, no IME composition is using, and no native dialog or popover will close. On `document` it runs before the maximized chart's `window` listener.
  if(e.key==='Escape'&&!e.isComposing&&!e.defaultPrevented&&!document.querySelector(__TOP_LAYER_SELECTOR__)&&document.querySelector('.sidebar-trash-mode:not(.sidebar-trash-busy)')){
    e.preventDefault();send('cancel');
  }
}
// One table adds and removes the listeners, so the two can't drift apart.
const ON=[
  [window,'mousedown',arm,true],
  [window,'mouseup',end,true],
  [window,'pointercancel',end,true],
  [window,'blur',end,false],
  [document,'keydown',key,false],
];
function cleanup(){for(const [t,type,fn,capture] of ON)t.removeEventListener(type,fn,capture);}
const td=window.__kymo_bridges.mount(__BRIDGE_NAME__,__BRIDGE_OWNER__,cleanup);
for(const [t,type,fn,capture] of ON)t.addEventListener(type,fn,capture);
})()"#;

/// Closing the picker parks focus on the Trash trigger when the picker would take it along: focus in the sidebar (a picker control, or a selection row, which WebKit leaves focused after it stops being focusable) or already on the page (a pending reply's disabled controls drop it there). Focus the user moved elsewhere stays: a maximized panel or the grid, where Escape also cancels the picker, or anything focused while a reply was pending. Read before the picker unmounts.
fn close_trash_picker(
    mut picker: Signal<Option<HashSet<String>>>,
    paint: Signal<Option<SelectionPaint>>,
) {
    let park = web_sys::window()
        .and_then(|window| window.document()?.active_element())
        .is_none_or(|active| active.matches("body, .sidebar *").unwrap_or(true));
    set_if_changed(paint, None);
    picker.set(None);
    if park {
        focus_when_mounted("sidebar-trash-trigger", None, false);
    }
}

/// The id of the ⋯ trigger that inherits focus from `run_id`'s row as it is trashed: the next row's, else the previous row's, else empty (the run filter takes it). Rows are the only elements inside a block, and the nonempty list contains only blocks.
///
/// `None` unless focus is on that row's ⋯ (bulk mode draws none), where the closing menu hands it back. After a Safari click it is instead on the hidden menu's first item for about a frame, then on the page; a later reply may find it wherever the user moved on to.
fn row_focus_heir(run_id: &str) -> Option<String> {
    let trigger = web_sys::window()?.document()?.active_element()?;
    if !trigger.matches(".run-overflow-trigger").ok()? {
        return None;
    }
    let row = trigger.closest(".sidebar-run").ok()??;
    if row.get_attribute("data-run-id").as_deref() != Some(run_id) {
        return None;
    }
    let block = row.parent_element()?;
    Some(
        row.next_element_sibling()
            .or_else(|| block.next_element_sibling()?.first_element_child())
            .or_else(|| row.previous_element_sibling())
            .or_else(|| block.previous_element_sibling()?.last_element_child())
            .and_then(|heir| heir.query_selector(".run-overflow-trigger").ok().flatten())
            .map(|trigger| trigger.id())
            .unwrap_or_default(),
    )
}

fn focus_when_mounted(
    primary_id: &str,
    fallback_selector: Option<&str>,
    preserve_existing_focus: bool,
) {
    let primary_id = js_string(primary_id);
    let fallback_selector = fallback_selector.map_or_else(|| "null".to_string(), js_string);
    let _ = document::eval(&format!(
        "(()=>{{\
            let attempts=0;\
            const focus=()=>{{\
                if({preserve_existing_focus}&&document.activeElement&&document.activeElement!==document.body)return;\
                const target=document.getElementById({primary_id})\
                    ||({fallback_selector}&&document.querySelector({fallback_selector}));\
                if(target){{target.focus();return;}}\
                if(attempts++<10)requestAnimationFrame(focus);\
            }};\
            requestAnimationFrame(focus);\
        }})()"
    ));
}

/// The DOM id of the ⋯ on row `ordinal`.
fn run_overflow_trigger_id(ordinal: u64) -> String {
    format!("run-overflow-trigger-{ordinal}")
}

/// Focus the row's ⋯ (the run filter once the row is gone) when focus was lost, not when the user already moved it: pressing a control while a rename reply was pending, or light-dismissing the picker onto one.
fn focus_run_overflow_trigger(ordinal: u64) {
    focus_when_mounted(
        &run_overflow_trigger_id(ordinal),
        Some(".sidebar-filter:not(:disabled)"),
        true,
    );
}

fn flash_feedback(mut feedback: Signal<String>, mut timer: Signal<Option<Task>>, message: String) {
    if let Some(previous) = timer.take() {
        previous.cancel();
    }
    feedback.set(message.clone());
    timer.set(Some(spawn(async move {
        gloo_timers::future::sleep(std::time::Duration::from_millis(1_800)).await;
        if feedback.peek().as_str() == message {
            feedback.set(String::new());
        }
    })));
}

fn apply_rename_if_current(
    runs: &mut [RunInfo],
    project_id: &str,
    run_id: &str,
    expected_name: &str,
    renamed_name: &str,
) {
    // A second rename or a fresher ListRuns response may have landed while
    // this request was in flight. Only apply the optimistic label when the
    // row is still the snapshot this editor changed, and preserve all newer
    // status/timestamp fields from the list response.
    if let Some(run) = runs.iter_mut().find(|run| {
        run.project_id == project_id && run.run_id == run_id && run.run_name == expected_name
    }) {
        run.run_name = renamed_name.to_string();
    }
}

#[component]
fn InlineRunRename(
    target: RenameRunTarget,
    on_close: EventHandler<bool>,
    on_renamed: EventHandler<String>,
    on_error: EventHandler<String>,
) -> Element {
    let state = use_context::<DashboardState>();
    let mut draft = use_signal(|| target.current_name.clone());
    let mut busy = use_signal(|| false);
    let mut error = use_signal(String::new);
    let normalized = draft.read().trim().to_string();
    let name_too_long = normalized.len() > MAX_RUN_NAME_BYTES;
    let validation_error = if !error.read().is_empty() {
        error.read().clone()
    } else if name_too_long {
        format!("Name must be at most {MAX_RUN_NAME_BYTES} UTF-8 bytes.")
    } else {
        String::new()
    };
    let error_id = format!("run-rename-error-{}", target.ordinal);

    let submit = {
        let target = target.clone();
        move |restore_focus: bool| {
            if *busy.peek() {
                return;
            }
            let run_name = draft.peek().trim().to_string();
            if run_name.is_empty() || run_name == target.current_name {
                on_close.call(restore_focus);
                return;
            }
            let validation = if run_name.len() > MAX_RUN_NAME_BYTES {
                Some(format!(
                    "Name must be at most {MAX_RUN_NAME_BYTES} UTF-8 bytes."
                ))
            } else {
                None
            };
            if let Some(message) = validation {
                // Blur is ordinary light dismissal for an invalid draft; Enter
                // keeps the editor open and exposes the validation result.
                if restore_focus {
                    error.set(message.clone());
                    on_error.call(message);
                } else {
                    on_close.call(false);
                }
                return;
            }

            busy.set(true);
            error.set(String::new());
            on_error.call(String::new());
            let target = target.clone();
            spawn(async move {
                let result = GrpcClient::new()
                    .rename_run(&target.project_id, &target.run_id, &run_name)
                    .await;
                // Re-read the canonical list whatever the outcome: a response can arrive after a newer rename/status ListRuns refresh and must not become the last local writer, and a transport cut can hide a committed rename; while disconnected, the reconnect's resync reconciles instead.
                request_refresh(state.runs_refresh);
                busy.set(false);
                match result {
                    Ok(response) => {
                        let Some(updated) = response.run.filter(|run| {
                            run.project_id == target.project_id && run.run_id == target.run_id
                        }) else {
                            let message = "Server returned an invalid run.".to_string();
                            error.set(message.clone());
                            on_error.call(message);
                            return;
                        };
                        let renamed_name = updated.run_name.clone();
                        let mut next_runs = state.runs.peek().clone();
                        apply_rename_if_current(
                            &mut next_runs,
                            &target.project_id,
                            &target.run_id,
                            &target.current_name,
                            &renamed_name,
                        );
                        state.replace_runs(next_runs);
                        on_renamed.call(renamed_name);
                        on_close.call(restore_focus);
                    }
                    Err(status) => {
                        // The inline draft stays for a retry.
                        let message = match status.message() {
                            "" => "Couldn’t rename the run.".to_string(),
                            detail => format!("Couldn’t rename the run: {detail}"),
                        };
                        error.set(message.clone());
                        on_error.call(message);
                    }
                }
            });
        }
    };

    rsx! {
        span {
            class: "run-name-host run-name-inline-host",
            aria_busy: *busy.read(),
            input {
                class: if validation_error.is_empty() {
                    "run-name-inline-input"
                } else {
                    "run-name-inline-input run-name-inline-input-error"
                },
                r#type: "text",
                value: "{draft}",
                readonly: *busy.read(),
                aria_label: "Rename {target.display_label}",
                aria_invalid: (!validation_error.is_empty()).then_some("true"),
                aria_describedby: (!validation_error.is_empty()).then_some(error_id.as_str()),
                title: (!validation_error.is_empty()).then_some(validation_error.as_str()),
                // Focused at once: the overflow menu cancels the default action of the press on Rename (view.rs), which would blur the input, and a blur ends the rename.
                onmounted: move |e| {
                    let input = e.as_web_event().unchecked_into::<web_sys::HtmlInputElement>();
                    let _ = input.focus();
                    input.select();
                },
                oninput: move |e: Event<FormData>| {
                    draft.set(e.value());
                    if !error.peek().is_empty() {
                        error.set(String::new());
                        on_error.call(String::new());
                    }
                },
                onkeydown: {
                    let mut submit = submit.clone();
                    move |e: Event<KeyboardData>| {
                        if e.key() == Key::Enter && !e.is_composing() {
                            e.prevent_default();
                            submit(true);
                        } else if is_app_escape(&e) {
                            e.prevent_default();
                            if !*busy.peek() {
                                on_close.call(true);
                            }
                        }
                    }
                },
                onblur: {
                    let mut submit = submit;
                    move |_| submit(false)
                },
            }
            if !validation_error.is_empty() {
                span {
                    id: "{error_id}",
                    class: "visually-hidden",
                    role: "alert",
                    "{validation_error}"
                }
            }
        }
    }
}

#[cfg(test)]
mod selection_pick_tests {
    use std::collections::{HashMap, HashSet};
    use std::rc::Rc;

    use crate::grpc::proto::{RunInfo, RunStatus};

    use super::{
        advance_selection_paint, all_or_none_selection, apply_change, apply_rename_if_current,
        block_mask, converted_hidden_runs, header_kept_run, kept_highlight,
        legacy_selected_runs_v1_key, legacy_selected_runs_v2_key, live_trash_warning, run_blocks,
        run_list_empty_message, run_matches_filter, selected_runs_key, selection_action_labels,
        sidebar_needs_run_ordinals, sidebar_run_label, summarize_trash_results, ListPlace,
        SelectionPaint,
    };

    fn list_place(run_ids: &[&str], top: f64, bottom: f64) -> ListPlace {
        ListPlace {
            run_ids: run_ids.iter().map(|id| id.to_string()).collect(),
            edges: Some((top, bottom)),
        }
    }

    #[test]
    fn a_kept_highlight_carries_the_current_name_and_is_none_out_of_the_list() {
        let mut runs = ["a", "b"].map(|run_id| RunInfo {
            run_id: run_id.into(),
            run_name: "shared".into(),
            ..Default::default()
        });
        assert_eq!(
            kept_highlight("b", &runs),
            Some(("b".into(), "shared".into()))
        );
        runs[1].run_name = "renamed".into();
        assert_eq!(
            kept_highlight("b", &runs),
            Some(("b".into(), "renamed".into()))
        );
        assert_eq!(kept_highlight("b", &runs[..1]), None);
    }

    #[test]
    fn the_header_offers_a_kept_run_filtered_out_or_with_its_marker_off() {
        let runs = ["a", "b"].map(|run_id| RunInfo {
            run_id: run_id.into(),
            ..Default::default()
        });
        let listed = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect::<Vec<_>>();
        let header = |kept, listed: &[String], hidden: &HashSet<String>| {
            header_kept_run(kept, listed, hidden, &runs).map(|run| run.run_id.as_str())
        };
        let (all, none) = (listed(&["a", "b"]), HashSet::new());
        assert_eq!(header(None, &listed(&["b"]), &none), None);
        assert_eq!(
            header(Some("a"), &all, &none),
            None,
            "listed and shown: its row clears it"
        );
        assert_eq!(
            header(Some("a"), &listed(&["b"]), &none),
            Some("a"),
            "filtered out"
        );
        assert_eq!(
            header(Some("a"), &all, &HashSet::from(["a".into()])),
            Some("a"),
            "its marker off"
        );
        assert_eq!(
            header(Some("gone"), &all, &none),
            None,
            "out of the run list"
        );
    }

    #[test]
    fn runs_group_into_ordinal_blocks_and_masks_mark_their_rows() {
        let run = |ordinal: u64| {
            Rc::new(RunInfo {
                run_id: format!("r{ordinal}"),
                ordinal,
                ..Default::default()
            })
        };
        // Newest first, with a gap: 65, 64 | 63, 40, 32 | 31, 0.
        let runs = [65, 64, 63, 40, 32, 31, 0].map(run);
        let blocks = run_blocks(&runs);
        let ordinals = |block: &Rc<[Rc<RunInfo>]>| block.iter().map(|run| run.ordinal).collect();
        assert_eq!(
            blocks.iter().map(ordinals).collect::<Vec<Vec<_>>>(),
            [vec![65, 64], vec![63, 40, 32], vec![31, 0]]
        );
        let set = HashSet::from(["r63".to_string(), "r32".to_string(), "r0".to_string()]);
        assert_eq!(block_mask(&blocks[0], &set), 0);
        assert_eq!(block_mask(&blocks[1], &set), 0b101);
        assert_eq!(block_mask(&blocks[2], &set), 0b10);

        // A full block uses every bit of its mask.
        let full: Vec<_> = (32..64).rev().map(run).collect();
        let blocks = run_blocks(&full);
        assert_eq!(blocks.len(), 1);
        let all = full.iter().map(|run| run.run_id.clone()).collect();
        assert_eq!(block_mask(&blocks[0], &all), u32::MAX);
    }

    #[test]
    fn live_trash_warning_counts_selected_running_and_stuck_runs() {
        let run = |run_id: &str, status: RunStatus| RunInfo {
            run_id: run_id.to_string(),
            status: status as i32,
            ..Default::default()
        };
        let runs = [
            run("running", RunStatus::Running),
            run("stuck", RunStatus::Stuck),
            run("unresponsive", RunStatus::Unresponsive),
            run("finished", RunStatus::Finished),
            run("unselected", RunStatus::Running),
        ];
        let pick = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect::<HashSet<_>>();
        assert_eq!(
            live_trash_warning(&runs, &pick(&["unresponsive", "finished"])),
            ""
        );
        assert_eq!(
            live_trash_warning(&runs, &pick(&["stuck", "finished"])),
            "1 selected run is still logging; its new points will be dropped."
        );
        assert_eq!(
            live_trash_warning(&runs, &pick(&["running", "stuck", "unresponsive"])),
            "2 selected runs are still logging; their new points will be dropped."
        );
    }

    #[test]
    fn a_legacy_v2_selection_key_is_another_projects_v1_key() {
        assert_eq!(
            legacy_selected_runs_v2_key("x"),
            legacy_selected_runs_v1_key("v2_x")
        );
        assert_eq!(selected_runs_key("x"), "kymo_selected_runs_v2_x");
    }

    #[test]
    fn sidebar_pick_uses_the_shared_lifecycle() {
        crate::util::js_bridge::validate_template(super::SIDEBAR_PICK_BRIDGE_JS);
    }

    #[test]
    fn drag_paints_one_value_across_skipped_rows_and_backtracking() {
        let mut selected = HashSet::new();
        // A refresh can rebuild the list with the same IDs during a drag.
        let list = || list_place(&["a", "b", "c", "d"], 80.0, 800.0);
        for selecting in [true, false] {
            let mut paint = Some(SelectionPaint::begin(&mut selected, "b", list()));
            let mut enter = |selected: &mut HashSet<String>, run_id| {
                advance_selection_paint(&mut paint, &list(), run_id)
                    .unwrap()
                    .apply(selected);
            };
            enter(&mut selected, "d");
            assert_eq!(selected.contains("c"), selecting, "skipped row");
            assert_eq!(selected.contains("a"), !selecting, "untouched row");

            // Backtrack past the start.
            enter(&mut selected, "a");
            assert_eq!(selected.len(), if selecting { 4 } else { 0 });
        }
    }

    #[test]
    fn a_drag_back_over_rows_it_painted_changes_nothing() {
        let mut selected = HashSet::new();
        let list = list_place(&["a", "b", "c"], 80.0, 800.0);
        let mut paint = Some(SelectionPaint::begin(
            &mut selected,
            "a",
            list_place(&["a", "b", "c"], 80.0, 800.0),
        ));
        advance_selection_paint(&mut paint, &list, "c")
            .unwrap()
            .apply(&mut selected);
        let back = advance_selection_paint(&mut paint, &list, "b").unwrap();
        assert!(!back.changes(&selected));
        // The backtrack advanced the cursor, so the next step starts at b.
        let next = advance_selection_paint(&mut paint, &list, "a").unwrap();
        assert_eq!(next.ids, &list.run_ids[..2]);
        assert!(!next.changes(&selected));
        selected.remove("b");
        assert!(next.changes(&selected));
    }

    #[test]
    fn a_drag_ends_when_the_list_changes_or_moves() {
        for (now, entered) in [
            // A run arrives above the pressed one, which moves down a row.
            (list_place(&["a", "b", "c"], 80.0, 800.0), "a"),
            // A run leaves the list.
            (list_place(&["b"], 80.0, 800.0), "b"),
            // One arrives as another leaves.
            (list_place(&["a", "b"], 80.0, 800.0), "a"),
            // The page's notice bar appears.
            (list_place(&["b", "c"], 110.0, 800.0), "c"),
            // The bulk footer shrinks.
            (list_place(&["b", "c"], 80.0, 830.0), "c"),
            // The entered row isn't listed.
            (list_place(&["b", "c"], 80.0, 800.0), "gone"),
        ] {
            let mut selected = HashSet::new();
            let pressed = list_place(&["b", "c"], 80.0, 800.0);
            let mut paint = Some(SelectionPaint::begin(&mut selected, "b", pressed));
            assert!(advance_selection_paint(&mut paint, &now, entered).is_none());
            assert!(paint.is_none());
            assert_eq!(selected, HashSet::from(["b".to_string()]));
        }
    }

    #[test]
    fn select_all_uses_only_listed_runs_and_select_none_clears_everything() {
        let mut pick = HashSet::new();
        let listed = ["a", "b"].map(String::from);

        all_or_none_selection(&mut pick, &listed);
        assert_eq!(pick, HashSet::from(listed.clone()));

        pick.insert("hidden".to_string());
        all_or_none_selection(&mut pick, &listed);
        assert!(pick.is_empty());

        all_or_none_selection(&mut pick, &listed);
        assert_eq!(pick, HashSet::from(listed));
    }

    #[test]
    fn selection_action_names_empty_filtered_lists_explicitly() {
        assert_eq!(
            selection_action_labels(false, false),
            ("Show all", "Hide all")
        );
        assert_eq!(
            selection_action_labels(false, true),
            ("Show all listed", "Hide all")
        );
        assert_eq!(
            selection_action_labels(true, false),
            ("Select all", "Select none")
        );
        assert_eq!(
            selection_action_labels(true, true),
            ("Select all listed", "Select none")
        );
    }

    #[test]
    fn run_list_empty_state_distinguishes_filters_from_no_runs() {
        assert_eq!(run_list_empty_message(0, 0), Some("No runs"));
        assert_eq!(run_list_empty_message(3, 0), Some("No matching runs"));
        assert_eq!(run_list_empty_message(3, 2), None);
    }

    #[test]
    fn the_run_filter_matches_names_ids_and_numbers_with_or_without_the_hash() {
        let run = RunInfo {
            run_name: "Baseline".to_string(),
            run_id: "3F9C-ab".to_string(),
            ordinal: 117,
            ..Default::default()
        };
        // A `#` alone, on the way to a number, narrows nothing.
        for hit in ["", "base", "3f9c", "117", "#117", "#11", "17", "#17", "#"] {
            assert!(run_matches_filter(&run, hit), "{hit:?} should find the run");
        }
        for miss in ["118", "#118", "candidate", "#base"] {
            assert!(
                !run_matches_filter(&run, miss),
                "{miss:?} should not find the run"
            );
        }
    }

    #[test]
    fn sidebar_run_labels_disambiguate_every_row_only_when_names_repeat() {
        let unique = [
            RunInfo {
                run_name: "baseline".to_string(),
                ordinal: 7,
                ..Default::default()
            },
            RunInfo {
                run_name: "candidate".to_string(),
                ordinal: 2,
                ..Default::default()
            },
        ];
        assert!(!sidebar_needs_run_ordinals(&unique));
        assert_eq!(sidebar_run_label(&unique[0], false), "baseline");

        let duplicates = [
            RunInfo {
                run_name: "baseline".to_string(),
                ordinal: 1,
                ..Default::default()
            },
            RunInfo {
                run_name: "baseline".to_string(),
                ordinal: 2,
                ..Default::default()
            },
            RunInfo {
                run_name: "baseline #1".to_string(),
                ordinal: 3,
                ..Default::default()
            },
        ];
        assert!(sidebar_needs_run_ordinals(&duplicates));
        assert_eq!(
            duplicates
                .iter()
                .map(|run| sidebar_run_label(run, true))
                .collect::<Vec<_>>(),
            ["baseline #1", "baseline #2", "baseline #1 #3"]
        );
    }

    /// Run ids of one character each.
    fn ids(ids: &str) -> HashSet<String> {
        ids.chars().map(String::from).collect()
    }

    /// Runs numbered from 1, oldest first.
    fn numbered(ids: &str) -> Vec<RunInfo> {
        let run = |(run_id, ordinal): (char, u64)| RunInfo {
            run_id: run_id.to_string(),
            ordinal,
            ..Default::default()
        };
        ids.chars().zip(1..).map(run).collect()
    }

    #[test]
    fn a_converted_selection_hides_the_others_unless_all_started_since() {
        let converted = |shown: &str| converted_hidden_runs(&numbered("abcd"), &ids(shown));
        assert_eq!(converted("ab"), ids(""), "c and d started since");
        assert_eq!(converted("ac"), ids("bd"), "b was hidden");
        assert_eq!(converted("abcd"), ids(""));
        assert_eq!(converted("z"), ids(""), "z has left the list");
        assert_eq!(converted(""), ids("abcd"), "Hide all");
    }

    #[test]
    fn a_save_changes_only_what_this_tab_changed() {
        // What `saved` becomes as this tab's hidden runs go from `before` to `now`.
        let saves = |saved: &str, before: &str, now: &str| {
            let mut saved = ids(saved);
            apply_change(&mut saved, &ids(before), &ids(now));
            saved
        };
        assert_eq!(saves("a", "a", "ab"), ids("ab"));
        assert_eq!(saves("ab", "ab", "b"), ids("b"));
        assert_eq!(saves("abc", "a", "ad"), ids("abcd"), "others hid b and c");
        assert_eq!(saves("b", "ab", "abc"), ids("bc"), "another showed a");
    }

    #[test]
    fn partial_server_results_remove_only_confirmed_runs() {
        let requested = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let results = HashMap::from([
            ("a".to_string(), Ok(())),
            ("b".to_string(), Err("busy".to_string())),
        ]);

        let summary = summarize_trash_results(&requested, &results);
        assert_eq!(summary.succeeded, HashSet::from(["a".to_string()]));
        assert_eq!(
            summary.failed,
            HashSet::from(["b".to_string(), "c".to_string()])
        );
        assert_eq!(summary.first_failure.as_deref(), Some("busy"));
    }

    #[test]
    fn rename_response_changes_only_the_name_on_the_expected_snapshot() {
        let mut runs = vec![
            RunInfo {
                project_id: "p".to_string(),
                run_id: "a".to_string(),
                run_name: "old".to_string(),
                created_at_ms: 42,
                ..Default::default()
            },
            RunInfo {
                project_id: "p".to_string(),
                run_id: "b".to_string(),
                run_name: "keep".to_string(),
                ..Default::default()
            },
        ];

        apply_rename_if_current(&mut runs, "p", "a", "old", "new");
        assert_eq!(runs[0].run_name, "new");
        assert_eq!(runs[0].created_at_ms, 42);
        assert_eq!(runs[1].run_name, "keep");

        // A delayed response from the first rename must not overwrite a newer
        // rename that was already observed through ListRuns.
        apply_rename_if_current(&mut runs, "p", "a", "old", "stale");
        assert_eq!(runs[0].run_name, "new");
    }
}
