use std::collections::{BTreeMap, HashSet};
use std::rc::Rc;

use dioxus::prelude::*;

use crate::grpc::proto::{RunInfo, RunLifecycleState, RunRecord, RunStatus};
use crate::grpc::GrpcClient;
use crate::route::{PathId, Route};
use crate::state::layout_config::{
    local_bases, DisplayType, LayoutDiff, LoadResult, MetricBinding, OptionOverride,
    OptionsBaseline, RectConfig, RectOptions, SectionConfig, ViewContext, MAX_SECTION_COLUMNS,
};
use crate::state::section_order::SectionGap;
use crate::state::LayoutConfig;
use crate::util::{set_if_changed, warn};

const DISPLAY_RUN_CACHE_CAP: usize = 2_048;

/// The runs that leave as the run list goes from `old` to `new`, and `selected` without them and with the runs that join. Every selected run is in `old`.
fn run_list_change(
    old: &[RunInfo],
    new: &[RunInfo],
    mut selected: HashSet<String>,
) -> (Vec<RunInfo>, HashSet<String>) {
    // Every new id; the old ones are crossed off below, leaving the runs that joined.
    let mut new_ids: HashSet<&str> = new.iter().map(|run| run.run_id.as_str()).collect();
    let mut removed = Vec::new();
    for run in old {
        if new_ids.remove(run.run_id.as_str()) {
            continue;
        }
        selected.remove(&run.run_id);
        removed.push(run.clone());
    }
    selected.extend(new_ids.into_iter().map(String::from));
    (removed, selected)
}

fn merge_display_runs(cache: &mut Vec<RunInfo>, seen: &[RunInfo]) {
    let seen_keys = seen
        .iter()
        .map(|run| (run.project_id.as_str(), run.run_id.as_str()))
        .collect::<HashSet<_>>();
    cache.retain(|cached| {
        !seen_keys.contains(&(cached.project_id.as_str(), cached.run_id.as_str()))
    });
    for run in seen[..seen.len().min(DISPLAY_RUN_CACHE_CAP)].iter().rev() {
        cache.push(run.clone());
    }
    let excess = cache.len().saturating_sub(DISPLAY_RUN_CACHE_CAP);
    if excess > 0 {
        cache.drain(..excess);
    }
}

/// Load the saved diff, treating Missing as an empty diff. On a corrupt
/// store: warn, surface the recovery page, and return None so the caller
/// aborts its operation — overwriting the store from here would destroy
/// every customization (which a newer build might still parse) to salvage
/// one gesture. `replace`, not `push`: the redirect re-fires while the
/// corrupt key persists, so a pushed history entry turns Back into a loop.
pub fn load_diff_or_route(project_id: &str, context: &str) -> Option<LayoutDiff> {
    match LayoutDiff::load_strict(project_id) {
        LoadResult::Loaded(diff) => Some(diff),
        LoadResult::Missing => Some(LayoutDiff::default()),
        LoadResult::Corrupt(msg) => {
            warn(&format!(
                "[layout] corrupt saved diff for {project_id} ({context}): {msg}"
            ));
            navigator().replace(Route::SettingsErrorPage {
                project_id: PathId(project_id.to_string()),
            });
            None
        }
    }
}

/// What the options panel edits. One panel at a time; opening another target switches it.
#[derive(Clone, Debug, PartialEq)]
pub enum PanelTarget {
    ProjectDefaults,
    /// A section, by its immutable `name`.
    Section(String),
    /// Whichever chart is maximized: the panel follows `maximized`, and closes when nothing is.
    Chart,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OpenPanel {
    pub target: PanelTarget,
    /// The control that opened the panel; see `OptionsPanel`.
    pub return_focus_id: String,
    /// Configure on a grid chart maximized the chart now shown, so closing the panel un-maximizes it.
    pub unmaximize_on_close: bool,
    /// Whether the editor takes focus as it mounts: an opened panel does; a chart panel following the maximize to another chart (←/→) does only if the panel it replaces held focus, so keys pressed on the maximized chart stay with it. The panel it replaces returns no focus when this is set.
    pub take_focus: bool,
}

/// What a CDN panel's manifests hold together.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CdnManifestClass {
    ImageGallery,
    Metadata,
    FileList,
    /// Metadata beside images or files, which no view shows together.
    Mixed,
}

/// What a chart body learned about a chart's content, for the chart panel's editor (a body's own signals die with it), from the data sources it was learned from.
#[derive(Clone, Debug, PartialEq)]
pub struct ChartFacts {
    pub rect_id: String,
    pub bindings: Vec<MetricBinding>,
    pub cdn_class: Option<CdnManifestClass>,
    pub display_type: Option<DisplayType>,
}

/// Record what a chart body knows of `rect`'s content in `facts` (`DashboardState::reported_chart_facts` or `handed_over_chart_facts`), replacing what it held.
pub fn set_chart_facts(
    facts: Signal<Option<ChartFacts>>,
    rect: &RectConfig,
    cdn_class: Option<CdnManifestClass>,
    display_type: Option<DisplayType>,
) {
    let next = Some(ChartFacts {
        rect_id: rect.id.clone(),
        bindings: rect.configured_bindings().cloned().collect(),
        cdn_class,
        display_type,
    });
    set_if_changed(facts, next);
}

#[derive(Clone, Debug, PartialEq)]
pub struct DirectRunView {
    pub record: RunRecord,
    pub server_now_ms: i64,
    pub observed_monotonic_ms: f64,
}

impl DirectRunView {
    pub fn new(record: RunRecord, server_now_ms: i64) -> Self {
        Self {
            record,
            server_now_ms,
            observed_monotonic_ms: crate::state::trash::monotonic_now_ms(),
        }
    }

    pub fn authoritative_now_ms(&self) -> i64 {
        crate::state::trash::extrapolated_now_ms(self.server_now_ms, self.observed_monotonic_ms)
    }
}

/// Identity of a saved `Specific` binding: (project_id, run_id).
pub type ExplicitRunKey = (String, String);

/// Settled outcome of one explicit-binding metadata lookup, valid for the
/// project generation it was read at. A MISSING entry means "not yet known"
/// — either never attempted or the attempt failed transiently — and is what
/// makes the fetch pass retryable without a second bookkeeping structure.
#[derive(Clone, Debug, PartialEq)]
pub enum ExplicitRunMetadata {
    Present {
        run: RunInfo,
        generation: u64,
    },
    /// The run does not exist, is permanently unavailable, or the binding
    /// itself is unaskable. Settled until the project generation moves.
    Absent {
        generation: u64,
    },
}

impl ExplicitRunMetadata {
    pub fn generation(&self) -> u64 {
        match self {
            Self::Present { generation, .. } | Self::Absent { generation } => *generation,
        }
    }
}

/// Merge the display-metadata sources in precedence order. Freshness, not convenience, sets the order: the active list is re-read whole on every rise of the project version it doesn't already cover; explicit metadata is a point lookup keyed to that same generation; the direct-run record is a point lookup the same rises refresh, so it ties with the list (the run page's navbar prefers it: `resolve_page_run`); the FIFO cache is stale by construction — it only remembers rows that have already left a fresher source.
///
/// The FIFO must stay last. It remembers runs as they leave the active list,
/// so ranking it above the direct-run record let a remembered pre-rename row
/// shadow the fresh one on that run's own page.
fn merge_display_sources<'a>(
    active: &'a [RunInfo],
    explicit: impl IntoIterator<Item = &'a RunInfo>,
    direct: Option<&'a RunInfo>,
    cached: &'a [RunInfo],
) -> Vec<RunInfo> {
    let mut runs = Vec::with_capacity(active.len() + cached.len());
    // The identities already taken: rescanning the output instead would be quadratic in the FIFO's 2,048 rows.
    let mut seen = HashSet::with_capacity(runs.capacity());
    for run in active.iter().chain(explicit).chain(direct).chain(cached) {
        if seen.insert((run.project_id.as_str(), run.run_id.as_str())) {
            runs.push(run.clone());
        }
    }
    runs
}

/// A run page's run: its name (its id while no source has it), and its liveness status while it is active.
///
/// The page's own GetRun record wins once loaded: every live rise of the project's version refreshes it (the active list only when its loaded version doesn't cover the rise), and its reply is one row where the list's can be megabytes. Until then the list's row stands in; `list_row` is a closure so that the caller subscribes to the list only then. A settled miss or error leaves the id.
///
/// A run outside the active lifecycle has no status: from Trash on, the server refuses the run's new data and stops tracking its liveness, so any status would be a stale guess. The Trash page shows none either.
fn resolve_page_run(
    direct: &DirectRunLoad,
    list_row: impl FnOnce() -> Option<RunInfo>,
    run_id: &str,
) -> (String, Option<RunStatus>) {
    let known = match direct {
        DirectRunLoad::Loaded(view) => view.record.run.as_ref().map(|run| {
            let active = view.record.state() == RunLifecycleState::Active;
            (run.run_name.clone(), active.then(|| run.status()))
        }),
        DirectRunLoad::NotFound | DirectRunLoad::Error(_) => None,
        DirectRunLoad::Idle | DirectRunLoad::Loading => {
            list_row().map(|run| (run.run_name.clone(), Some(run.status())))
        }
    };
    known.unwrap_or_else(|| (run_id.to_string(), None))
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum DirectRunLoad {
    #[default]
    Idle,
    Loading,
    Loaded(DirectRunView),
    NotFound,
    Error(String),
}

/// Bump a reload generation, unless the socket is down: the reconnect's resync reloads the page, and a reload queued now would go out beside it.
pub fn request_refresh(mut refresh: Signal<u64>) {
    if crate::grpc::connection().1 {
        let next = refresh.peek().wrapping_add(1);
        refresh.set(next);
    }
}

#[derive(Clone, Copy)]
pub struct DashboardState {
    pub project_id: Signal<String>,
    pub runs: Signal<Vec<RunInfo>>,
    /// Bounded, display-only metadata remembered INCIDENTALLY: rows observed
    /// leaving the active list or a Trash view. It names saved Specific
    /// panels after a run leaves discovery, but never participates in binding
    /// resolution. Saved `Specific` bindings have their own store below — this
    /// one is best-effort and evicts under pressure.
    pub display_run_cache: Signal<Vec<RunInfo>>,
    /// Display metadata for saved `Specific` bindings whose runs are not in
    /// this project's active list — cross-project bindings and runs sitting in
    /// Trash. Keyed to the binding identity rather than remembered by
    /// observation, so it is bounded by the LAYOUT (pruned as bindings
    /// disappear) and cannot be evicted out from under a panel that still
    /// needs the name. BTreeMap, not HashMap: it feeds `display_runs`, and a
    /// randomized iteration order would make that merge non-deterministic.
    pub explicit_run_metadata: Signal<BTreeMap<ExplicitRunKey, ExplicitRunMetadata>>,
    /// False until the first successful `list_runs` — before that, an empty
    /// `runs` means "still loading", not "this project has no runs".
    pub runs_loaded: Signal<bool>,
    /// Project version from the same database snapshot as the published `runs`. None means the server cannot certify coverage. This is independent of `project_versions`: list coverage says nothing about a concurrent direct GetRun or cross-project metadata lookup.
    pub runs_project_version: CopyValue<Option<u64>>,
    /// Latest connection/event-loss resync. Zero means the first connection is not ready. Run lists, direct lookups, metric discovery and chart caches share this invalidation generation.
    pub resync_gen: Signal<u64>,
    pub selected_runs: Signal<HashSet<String>>, // keyed by run_id (UUID)
    pub current_run: Signal<Option<String>>,    // run_id (UUID)
    /// Point lookup for a direct run route. Deleted records live here, never
    /// in `runs`, so they can label a view-only page without leaking into
    /// project discovery or All-run bindings.
    pub direct_run: Signal<DirectRunLoad>,
    pub direct_run_refresh: Signal<u64>,
    /// Bumped when someone asks for a fresh run list: an uncovered project-version
    /// observation (`push.rs`) or a UI mutation. The list fetch keys on this and
    /// on `resync_gen`.
    pub runs_refresh: Signal<u64>,
    /// Per-run data versions, fed primarily by server push and backed by the
    /// visible-tab minute poll plus reconnect resync. Charts key their refetch
    /// off the versions of the runs THEY render, so one run logging does not
    /// refetch every chart.
    /// Chart, gallery and text replies fold in their stamps too ([`crate::state::answer_stamps`]).
    pub run_versions: Signal<std::collections::HashMap<String, u64>>,
    /// Latest observed run-list/metadata version for every project in this
    /// dashboard's binding scope. Cross-project Specific bindings key their
    /// display-metadata lookups on this without treating a rename as chart
    /// data that needs refetching.
    pub project_versions: Signal<std::collections::HashMap<String, u64>>,
    /// Per-run counters of pushed metric-discovery invalidations. Registry
    /// changes and Restore both make affected panels re-list metric types;
    /// data landing on known metrics never touches this.
    pub metrics_gen: Signal<std::collections::HashMap<String, u64>>,
    pub layout_config: Signal<Option<LayoutConfig>>,
    /// The pristine auto-generated layout for the current metric set.
    /// `layout_config` = this + the user's persisted `LayoutDiff`.
    pub base_layout: Signal<Option<LayoutConfig>>,
    pub layout_generation: Signal<u64>,
    pub color_version: Signal<u64>,
    /// The maximized chart as of its maximize or its latest applied edit ([`Self::edit_rect`]). The overlay and the chart panel read the live layout's copy, so this only shows while the layout doesn't hold the rect: a `?chart=` link that lands ahead of the metrics sweep, or a chart that left the layout while maximized (its panel then closes).
    pub maximized: Signal<Option<RectConfig>>,
    /// The open options panel, docked beside the main column.
    pub options_panel: Signal<Option<OpenPanel>>,
    /// The maximized chart body's latest report on its content.
    pub reported_chart_facts: Signal<Option<ChartFacts>>,
    /// What the grid copy knew when Configure maximized it, filling in what the maximized copy hasn't learned yet.
    pub handed_over_chart_facts: Signal<Option<ChartFacts>>,
    /// THE x-axis zoom for step-axis charts, the single pathway linking them: None unzoomed, (step_min, Some(step_max)) a fixed window, (step_min, None) a following one that takes in new steps. Every zoom gesture on a step chart (a selection, an axis pull, a reset click) bubbles to the document-level ZoomBridge (uplot_chart.rs), which writes it here, and every step-axis chart's fetch subscribes to it, so a zoom reaches the whole group (the uPlot cursor sync does not replay a reset-click zoom-out) and panels mounting later (collapsed sections, other pages, the maximize overlay) come up in the same window. Time/custom-x charts zoom client-side and ignore it.
    pub step_zoom: Signal<Option<(i64, Option<i64>)>>,
    /// Navbar "filter panels" text; empty = no filter. Transient view state like `step_zoom`/`maximized` — never persisted to the layout diff, but survives navigation. The grid hides panels whose label/metric names don't match.
    pub panel_filter: Signal<String>,
    /// Id of the run whose highlight the run menu's Keep highlighted holds; a run page pauses it, and the run leaving `runs` clears it (`dashboard_layout.rs`). Transient like `panel_filter`: a reload or leaving the project drops it.
    pub kept_run: Signal<Option<String>>,
    /// Whether a `MetricGrid` is mounted. A run page that can't show its run renders none while `layout_config` keeps the last layout, so the navbar's collapse toggle checks this.
    pub grid_mounted: Signal<bool>,
    /// The newly added section whose inline name field should mount and take focus; one at a time, so adding another saves this one's name first.
    /// Limit: if Reset layout or another tab removes this section before the field's blur, the draft survives until the next + Section press, or a section's Configure or Add panel press, whose save of a non-blank draft then warns that the section is gone.
    pub naming_section: Signal<Option<String>>,
    /// What that field holds. Untracked, and the field is uncontrolled, so a keystroke re-renders nothing.
    pub naming_draft: CopyValue<String>,
    /// CopyValue (untracked, never written) rather than a bare GrpcClient,
    /// so the whole state struct is Copy and handlers can capture it
    /// without a clone per closure.
    pub grpc: CopyValue<GrpcClient>,
    /// [`Self::display_runs()`]'s merge, computed once per change of its sources rather than once per reading panel. Readers subscribe to the merged list alone, so a source write that leaves it equal re-renders nothing.
    display_runs: Memo<Rc<Vec<RunInfo>>>,
    /// [`Self::display_runs()`]'s identities plus every settled explicit-run entry (Present or Absent alike): the runs this page can NAME. Backs the panel readiness rule (components/metric_rect.rs) so thousands of panels each check their few refs against a set instead of scanning the run list.
    known_runs: Memo<Rc<HashSet<ExplicitRunKey>>>,
    /// [`Self::view_context()`], built once per change of the page, selection or run list rather than once per resolving panel, and equal contexts notify no one.
    view_context: Memo<Rc<ViewContext>>,
}

impl DashboardState {
    pub fn new(project_id: String) -> Self {
        let project_id = Signal::new(project_id);
        let runs = Signal::new(Vec::new());
        let display_run_cache = Signal::new(Vec::new());
        let explicit_run_metadata = Signal::new(BTreeMap::new());
        let direct_run = Signal::new(DirectRunLoad::Idle);
        let selected_runs = Signal::new(HashSet::new());
        let current_run = Signal::new(None);
        let display_runs = Memo::new(move || {
            let direct = direct_run.read();
            let direct = match &*direct {
                DirectRunLoad::Loaded(view) => view.record.run.as_ref(),
                _ => None,
            };
            let explicit = explicit_run_metadata.read();
            Rc::new(merge_display_sources(
                &runs.read(),
                explicit.values().filter_map(|entry| match entry {
                    ExplicitRunMetadata::Present { run, .. } => Some(run),
                    ExplicitRunMetadata::Absent { .. } => None,
                }),
                direct,
                &display_run_cache.read(),
            ))
        });
        // The project's run ids, rebuilt only when its run list changes; every selection change's view context shares them.
        let run_ids = Memo::new(move || {
            runs.read()
                .iter()
                .map(|r| r.run_id.clone())
                .collect::<Rc<[String]>>()
        });
        let known_runs = Memo::new(move || {
            let mut known: HashSet<ExplicitRunKey> = display_runs
                .read()
                .iter()
                .map(|run| (run.project_id.clone(), run.run_id.clone()))
                .collect();
            known.extend(explicit_run_metadata.read().keys().cloned());
            Rc::new(known)
        });
        Self {
            project_id,
            runs,
            display_run_cache,
            explicit_run_metadata,
            display_runs,
            known_runs,
            view_context: Memo::new(move || {
                Rc::new(ViewContext::new(
                    project_id.read().clone(),
                    current_run.read().clone(),
                    &selected_runs.read(),
                    run_ids.read().clone(),
                ))
            }),
            runs_loaded: Signal::new(false),
            runs_project_version: CopyValue::new(None),
            resync_gen: Signal::new(0),
            selected_runs,
            current_run,
            direct_run,
            direct_run_refresh: Signal::new(0),
            runs_refresh: Signal::new(0),
            run_versions: Signal::new(std::collections::HashMap::new()),
            project_versions: Signal::new(std::collections::HashMap::new()),
            metrics_gen: Signal::new(std::collections::HashMap::new()),
            layout_config: Signal::new(None),
            base_layout: Signal::new(None),
            layout_generation: Signal::new(0),
            color_version: Signal::new(0),
            maximized: Signal::new(None),
            options_panel: Signal::new(None),
            reported_chart_facts: Signal::new(None),
            handed_over_chart_facts: Signal::new(None),
            step_zoom: Signal::new(None),
            panel_filter: Signal::new(String::new()),
            kept_run: Signal::new(None),
            grid_mounted: Signal::new(false),
            naming_section: Signal::new(None),
            naming_draft: CopyValue::new(String::new()),
            grpc: CopyValue::new(GrpcClient::new()),
        }
    }

    /// A run page's run as its navbar shows it ([`resolve_page_run`]); `None` on a project page. Subscribes the caller to the sources it reads.
    pub fn page_run(&self) -> Option<(String, Option<RunStatus>)> {
        let current_run = self.current_run.read();
        let run_id = current_run.as_deref()?;
        Some(resolve_page_run(
            &self.direct_run.read(),
            || find_run(&self.runs.read(), run_id).cloned(),
            run_id,
        ))
    }

    /// Make `runs` the run list. A run that left it leaves the selection and is remembered for display; a new one is selected. It peeks, as the refresh that calls it must not subscribe to the list it writes.
    pub fn replace_runs(mut self, runs: Vec<RunInfo>) {
        let old = self.runs.peek();
        // Catches any field's change, liveness `status` included.
        if *old == runs {
            return;
        }
        // Most refreshes change a status or a name, not which runs are listed.
        if !old
            .iter()
            .map(|run| &run.run_id)
            .eq(runs.iter().map(|run| &run.run_id))
        {
            let (removed, selected) =
                run_list_change(&old, &runs, self.selected_runs.peek().clone());
            self.remember_display_runs(&removed);
            set_if_changed(self.selected_runs, selected);
        }
        // Release the peek before writing the signal.
        drop(old);
        self.runs.set(runs);
    }

    pub fn remember_display_runs(&self, runs: &[RunInfo]) {
        // Most list changes only add runs; the cache holds up to 2,048 to copy.
        if runs.is_empty() {
            return;
        }
        let mut next = self.display_run_cache.peek().clone();
        merge_display_runs(&mut next, runs);
        set_if_changed(self.display_run_cache, next);
    }

    /// Record one settled explicit-binding lookup. Published per completion
    /// rather than per pass: this signal is only ever PEEKED by the fetch
    /// resource, so a write cannot cancel the lookups still in flight
    /// alongside it.
    pub fn record_explicit_metadata(&self, key: ExplicitRunKey, entry: ExplicitRunMetadata) {
        let mut store = self.explicit_run_metadata;
        // Guard first, then mutate in place: `Signal::set` notifies even for an
        // equal value, and publishing per completion makes a clone-per-write
        // quadratic in the plan.
        if store.peek().get(&key) == Some(&entry) {
            return;
        }
        store.write().insert(key, entry);
    }

    /// Drop entries whose binding no longer exists. This is what bounds the
    /// store by layout size instead of by a capacity cap.
    pub fn prune_explicit_metadata(&self, live: &HashSet<ExplicitRunKey>) {
        let mut store = self.explicit_run_metadata;
        if store.peek().keys().all(|key| live.contains(key)) {
            return;
        }
        store.write().retain(|key, _| live.contains(key));
    }

    /// Metadata for display only. Explicit, cached, and direct records may be deleted and must never feed discovery or binding resolution, so callers use this only for presentation: names, ordinals, and colors, plus status and lifecycle timestamps for the `info/run_info` panel's server timing (`add_server_timing`), the gallery's pending wording (`decorate_cdn_series`), and the log panel's tail-follow.
    /// See [`merge_display_sources`] for why the sources rank the way they do.
    pub fn display_runs(&self) -> Rc<Vec<RunInfo>> {
        self.display_runs.read().clone()
    }

    /// The `known_runs` memo's set. Subscribes the caller.
    pub fn known_runs(&self) -> Rc<HashSet<ExplicitRunKey>> {
        self.known_runs.read().clone()
    }

    /// What bindings resolve against: the page's project, its direct run, the sidebar selection and the active run ids. Subscribes the caller.
    pub fn view_context(&self) -> Rc<ViewContext> {
        self.view_context.read().clone()
    }

    /// The panel filter in the form panels match it against: trimmed, lowercased, empty for no filter.
    pub fn panel_needle(&self) -> String {
        self.panel_filter.read().trim().to_lowercase()
    }

    /// The single write funnel for layout edits: re-read the saved diff,
    /// apply one intent `f` to it, persist, and refresh the displayed layout
    /// as `diff.apply(base)`.
    ///
    /// Re-reading per edit picks up edits other tabs saved before this
    /// gesture instead of overwriting them with this tab's stale picture.
    /// The read-modify-write itself is not atomic — two tabs saving in the
    /// same instant still lose one whole gesture (accepted: localStorage
    /// has no transactions, and a lost gesture is redoable). Displaying the
    /// round-trip means anything the diff can't represent snaps back
    /// immediately instead of silently reverting on the next load. Intents
    /// preserve unrelated settings; ordering additionally protects hidden
    /// sections and anchors while minimizing visible placements.
    /// All reads in here and in the public edit methods are `peek`, never
    /// `read`: these are imperative commands, and `read()` would subscribe
    /// whatever reactive context the caller happens to run in (e.g. the
    /// binding editor's live-apply effect) to the very signal this method
    /// writes. Since `Signal::set` notifies even for equal values, that
    /// turns one edit into an infinite effect → set → effect loop.
    fn record_edit(&self, f: impl FnOnce(&mut LayoutDiff, &LayoutConfig)) {
        self.record_edit_if_changed(|diff, base| {
            f(diff, base);
            true
        });
    }

    /// Saves the diff when `f` returns true (it made the edit), and returns that; false also when the stored diff can't be read. `f` must leave the diff as it found it when it returns false, since the layout shown is refreshed from the diff either way.
    fn record_edit_if_changed(
        &self,
        f: impl FnOnce(&mut LayoutDiff, &LayoutConfig) -> bool,
    ) -> bool {
        let project_id = self.project_id.peek().clone();
        let base = self.base_layout.peek().clone();
        // Mid-session corruption (another tab running a different build?):
        // drop this one edit and surface the recovery page.
        let Some(mut diff) = load_diff_or_route(&project_id, "edit dropped") else {
            return false;
        };
        // Ahead of the metrics sweep (a panel opened early), an edit goes against the empty base: one needing a discovered chart finds nothing to edit, the rest saves, and the sweep's layout, which reads the diff after it, shows it.
        let changed = match &base {
            Some(base) => f(&mut diff, base),
            None => f(&mut diff, &LayoutConfig::auto_generate(&[])),
        };
        if changed {
            diff.save(&project_id);
        }
        if let Some(base) = base {
            let mut layout_signal = self.layout_config;
            layout_signal.set(Some(diff.apply(&base)));
        }
        changed
    }

    /// Edit some of `name`'s settings on the section as stored, leaving the others as they are: the options panel stays open beside the grid, so a collapse or chart-height drag made meanwhile must survive its edits. A section the stored layout no longer shows (deleted, perhaps in another tab) records nothing, and the refreshed layout drops it.
    pub fn edit_section_settings(&self, name: &str, edit: impl FnOnce(&mut SectionConfig)) {
        self.record_element_edit(&format!("section {name}"), |diff, base| {
            diff.edit_section_settings(base, name, edit)
        });
    }

    /// [`Self::record_edit_if_changed`] for an edit to the one layout element `what` names, which returns false, recording nothing, once the stored layout no longer shows it; that also warns in the console.
    fn record_element_edit(
        &self,
        what: &str,
        edit: impl FnOnce(&mut LayoutDiff, &LayoutConfig) -> bool,
    ) -> bool {
        self.record_edit_if_changed(|diff, base| {
            let applied = edit(diff, base);
            if !applied {
                warn(&format!(
                    "[layout] {what} no longer in layout; edit not saved"
                ));
            }
            applied
        })
    }

    /// Open the options panel on `target`, opened by the control `return_focus_id`, replacing whatever it showed. The open target's own trigger, shown pressed meanwhile, closes it instead; a chart panel's never shows while it is open (hidden on the maximized chart, inert in the grid beneath), so a Configure pressed again before its maximize lands opens it again.
    /// A chart panel opened with nothing maximized comes from Configure on a grid chart, which maximizes the chart next; closing the panel un-maximizes it again, whichever target the panel shows by then.
    pub fn open_options_panel(&self, target: PanelTarget, return_focus_id: String) {
        let mut open = self.options_panel;
        let current = open.peek().clone();
        let shown =
            target != PanelTarget::Chart && current.as_ref().is_some_and(|p| p.target == target);
        if shown {
            self.close_options_panel();
            return;
        }
        let unmaximize_on_close = (target == PanelTarget::Chart && self.maximized.peek().is_none())
            || current.is_some_and(|p| p.unmaximize_on_close);
        open.set(Some(OpenPanel {
            target,
            return_focus_id,
            unmaximize_on_close,
            take_focus: true,
        }));
    }

    /// Close the options panel (it returns focus to its opener as it goes), un-maximizing a chart Configure maximized in the same render: closing the panel first would widen the chart for a frame, a rebuild and maybe a refetch for a chart about to go. `ProjectDashboard`'s `?chart=` effect then finds nothing left to do.
    pub fn close_options_panel(&self) {
        let mut open = self.options_panel;
        let Some(panel) = open.peek().clone() else {
            return;
        };
        open.set(None);
        if panel.unmaximize_on_close {
            let mut maximized = self.maximized;
            maximized.set(None);
            crate::route::focus_chart(None);
        }
    }

    /// The maximized chart as the loaded layout holds it, with its section's columns (which bound the chart panel's Width), or, while the layout doesn't hold it, its snapshot ([`Self::maximized`]) with the most columns a section can have. Subscribes the caller.
    pub fn maximized_rect(&self) -> Option<(RectConfig, u32)> {
        let snapshot = self.maximized.read().clone()?;
        let resolved = self
            .layout_config
            .read()
            .as_ref()
            .and_then(|layout| layout.resolve_rect(&snapshot.id));
        Some(resolved.unwrap_or((snapshot, MAX_SECTION_COLUMNS)))
    }

    /// What is known about `rect`'s content as (CDN class, display type). The maximized chart's report holds through edits until it reports again; while it loads, the grid's fills in, if it was for the sources now shown. Subscribes the caller.
    pub fn chart_facts(
        &self,
        rect: &RectConfig,
    ) -> (Option<CdnManifestClass>, Option<DisplayType>) {
        let reported = self.reported_chart_facts.read();
        let handed_over = self.handed_over_chart_facts.read();
        let known = [
            reported.as_ref().filter(|f| f.rect_id == rect.id),
            handed_over.as_ref().filter(|f| {
                f.rect_id == rect.id && f.bindings.iter().eq(rect.configured_bindings())
            }),
        ];
        let known = known.iter().flatten();
        (
            known.clone().find_map(|f| f.cdn_class),
            known.clone().find_map(|f| f.display_type),
        )
    }

    /// Collapse or expand the named sections as one edit (see [`LayoutDiff::set_sections_collapsed`]).
    pub fn set_sections_collapsed(
        &self,
        names: &[String],
        collapsed: bool,
        sections_visible: bool,
    ) {
        self.record_edit_if_changed(|diff, base| {
            diff.set_sections_collapsed(base, names, collapsed, sections_visible)
        });
    }

    pub fn delete_section(&self, name: &str) {
        // A name being typed for this section goes with it, rather than being saved to a section that is gone by the next press.
        let mut naming = self.naming_section;
        if naming.peek().as_deref() == Some(name) {
            naming.set(None);
        }
        self.record_edit(|diff, base| diff.delete_section(base, name));
    }

    pub fn add_section(&self, section: SectionConfig) {
        self.record_edit(|diff, base| diff.add_section(base, &section));
    }

    /// Open the name field of `section`, just added: one write replaces the open one, whose typed name is then saved.
    pub fn begin_section_name(&self, section: String) {
        let mut naming = self.naming_section;
        let previous = naming.write().replace(section);
        let typed = self.take_naming_draft();
        if let Some(previous) = previous {
            self.save_section_name(&previous, &typed);
        }
    }

    /// Enter/blur keeps the name; Escape leaves the section's initial label. Returns whether it kept a non-blank name, which can move the section.
    pub fn finish_section_name(&self, save: bool) -> bool {
        let mut naming = self.naming_section;
        // A write wakes every section's naming memo even when it finds nothing, and every Configure and add press calls this.
        let Some(section) = naming.peek().clone() else {
            return false;
        };
        naming.set(None);
        let typed = self.take_naming_draft();
        save && self.save_section_name(&section, &typed)
    }

    fn take_naming_draft(&self) -> String {
        let mut draft = self.naming_draft;
        draft.take()
    }

    /// Store `typed`, trimmed, as `section`'s label, unless it is blank. Returns whether it was non-blank.
    fn save_section_name(&self, section: &str, typed: &str) -> bool {
        let label = typed.trim();
        if label.is_empty() {
            return false;
        }
        self.edit_section_settings(section, |s| s.display_name = label.to_string());
        true
    }

    /// One ordering gesture, validated inside the fresh-storage edit funnel.
    pub fn reorder_section(&self, source: String, gap: SectionGap) {
        self.record_edit_if_changed(|diff, base| diff.reorder_section(base, &source, &gap));
    }

    /// Cancellation refreshes stale discovery/storage without writing anything.
    pub fn cancel_section_reorder(&self) {
        self.record_edit_if_changed(|_, _| false);
    }

    /// Record `edit`'s [`LayoutDiff::edit_rect`]/[`LayoutDiff::edit_rect_options`] calls on rect `id` as one edit; `edit` returns what they return, false once the diff no longer shows the rect. A maximized chart that can't take the edit closes instead of pretending it applied; one that took it has its snapshot follow, which the overlay shows while the layout doesn't hold the chart (ahead of the sweep, or its runs hidden).
    pub fn edit_rect(&self, id: &str, edit: impl FnOnce(&mut LayoutDiff, &LayoutConfig) -> bool) {
        let applied = self.record_element_edit(&format!("rect {id}"), edit);
        if !self.maximized.peek().as_ref().is_some_and(|m| m.id == id) {
            return;
        }
        if !applied {
            crate::route::focus_chart(None);
            return;
        }
        // An edit can take the chart out of the layout (a sources edit, when a Specific source was what kept it there): the saved diff then resolves it as a chart link ahead of the sweep does.
        let fresh = self.fresh_rect(id);
        if fresh.is_some() {
            set_if_changed(self.maximized, fresh);
        }
    }

    /// The freshest picture of rect `id`: the loaded layout's, else the saved diff's local resolve without one (ahead of the metrics sweep). Peeks: callers re-resolve on their own triggers (an edit, a `?chart=` change), never per layout write.
    pub fn fresh_rect(&self, id: &str) -> Option<RectConfig> {
        self.layout_config
            .peek()
            .as_ref()
            .and_then(|layout| layout.find_rect(id).cloned())
            .or_else(|| {
                let diff = self.peek_diff();
                local_bases(id)
                    .iter()
                    .find_map(|base| diff.apply(base).find_rect(id).cloned())
            })
    }

    /// Record a user-added chart in `section`. Like every rect intent, adds
    /// are explicit — nothing infers them from whole-section payloads.
    pub fn add_rect(&self, section: &str, rect: RectConfig) {
        self.record_edit(|diff, base| diff.add_rect(base, section, &rect));
    }

    /// The saved layout diff, or empty if missing/corrupt — read-only helper for the cascade resolutions below and the chart-link local resolve (edits go through `record_edit`, which re-reads storage itself).
    pub fn peek_diff(&self) -> LayoutDiff {
        let project_id = self.project_id.peek().clone();
        match LayoutDiff::load_strict(&project_id) {
            LoadResult::Loaded(diff) => diff,
            _ => LayoutDiff::default(),
        }
    }

    /// The chart-defaults level a defaults editor opens on, as storage holds it: `section`'s, over the project's, or the project's over the library defaults for `None`.
    pub fn chart_defaults_baseline(&self, section: Option<&str>) -> OptionsBaseline {
        let diff = self.peek_diff();
        let project =
            OptionsBaseline::new(RectOptions::default(), diff.project_chart_defaults.clone());
        match (section, self.base_layout.peek().as_ref()) {
            (Some(name), Some(base)) => {
                OptionsBaseline::new(project.opened, diff.section_chart_defaults(base, name))
            }
            _ => project,
        }
    }

    /// Edit the project's chart-defaults patch (the coarsest cascade level) as storage holds it.
    pub fn edit_project_chart_defaults(&self, edit: impl FnOnce(&mut serde_json::Value)) {
        self.record_edit(|diff, _base| edit(&mut diff.project_chart_defaults));
    }

    /// Clear the pin an override chip shows, so its field re-inherits.
    pub fn clear_option_pin(&self, pin: &OptionOverride) {
        self.record_edit_if_changed(|diff, base| {
            diff.set_option_pin(base, &pin.target, &pin.field, &serde_json::Value::Null)
        });
    }

    /// Put back pins the override chips cleared, as they were stored, in one edit; earliest last, so a pin cleared twice gets its first value. Targets gone from the layout get nothing.
    pub fn restore_overrides(&self, pins: &[OptionOverride]) {
        if pins.is_empty() {
            return;
        }
        self.record_edit(|diff, base| {
            for pin in pins.iter().rev() {
                diff.set_option_pin(base, &pin.target, &pin.field, &pin.value);
            }
        });
    }

    /// The options level a chart editor opens on, as storage holds it: rect `id`'s own options patch over what it inherits from its section and the project.
    pub fn rect_options_baseline(&self, id: &str) -> OptionsBaseline {
        let diff = self.peek_diff();
        // Ahead of the metrics sweep, against the layouts a chart link's overlay resolves with.
        let inherited = match self.base_layout.peek().as_ref() {
            Some(base) => diff.inherited_options_for_rect(base, id),
            None => local_bases(id)
                .iter()
                .find_map(|base| diff.inherited_options_for_rect(base, id)),
        }
        .unwrap_or_default();
        let own = diff
            .rect_patch(id)
            .get("options")
            .cloned()
            .unwrap_or_default();
        OptionsBaseline::new(inherited, own)
    }

    pub fn delete_rect(&self, id: &str) {
        self.record_edit(|diff, base| diff.delete_rect(base, id));
    }

    /// Reset the project to pure auto-generation: clear the saved diff and
    /// both layout signals together, and bump the generation so the loader
    /// regenerates.
    pub fn reset_layout(&self) {
        let project_id = self.project_id.peek().clone();
        LayoutDiff::clear(&project_id);
        // The user discarded every customization, so an open editor's next write must not bring its values back.
        let mut panel = self.options_panel;
        panel.set(None);
        let mut layout = self.layout_config;
        layout.set(None);
        let mut base = self.base_layout;
        base.set(None);
        let mut generation = self.layout_generation;
        *generation.write() += 1;
    }
}

#[cfg(test)]
mod display_run_tests {
    use super::*;

    fn run(project_id: &str, run_id: &str, run_name: &str) -> RunInfo {
        RunInfo {
            project_id: project_id.to_string(),
            run_id: run_id.to_string(),
            run_name: run_name.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn a_run_list_change_deselects_runs_that_left_and_selects_new_ones() {
        let list = |ids: &[&str]| ids.iter().map(|id| run("p", id, id)).collect::<Vec<_>>();
        // a is hidden and stays so, b leaves, d is new.
        let selected = HashSet::from(["b", "c"].map(String::from));
        assert_eq!(
            run_list_change(&list(&["c", "b", "a"]), &list(&["d", "c", "a"]), selected),
            (list(&["b"]), HashSet::from(["d", "c"].map(String::from)))
        );
    }

    #[test]
    fn display_cache_updates_metadata_without_duplicate_identities() {
        let mut cache = vec![run("p", "r", "old")];
        merge_display_runs(&mut cache, &[run("p", "r", "new")]);

        assert_eq!(cache.len(), 1);
        assert_eq!(cache[0].run_name, "new");
    }

    #[test]
    fn display_cache_is_bounded_and_keeps_newest_observations() {
        let seen = (0..=DISPLAY_RUN_CACHE_CAP)
            .map(|i| run("p", &format!("r{i}"), "run"))
            .collect::<Vec<_>>();
        let mut cache = Vec::new();
        merge_display_runs(&mut cache, &seen);

        assert_eq!(cache.len(), DISPLAY_RUN_CACHE_CAP);
        assert!(cache.iter().any(|run| run.run_id == "r0"));
        assert!(!cache
            .iter()
            .any(|run| run.run_id == format!("r{DISPLAY_RUN_CACHE_CAP}")));
    }
}

/// Fingerprint of `map`'s values for a set of ids (order-insensitive;
/// missing ids count as 0), mixed with `seed` — the one hash behind the
/// panels' "refetch when one of MY runs' counters moved" keys.
pub fn versions_key<'a>(
    seed: u64,
    ids: impl IntoIterator<Item = &'a str>,
    map: &std::collections::HashMap<String, u64>,
) -> u64 {
    let mut ids: Vec<&str> = ids.into_iter().collect();
    ids.sort_unstable();
    ids.dedup();
    let mut h: u64 = seed ^ ids.len() as u64;
    for id in ids {
        for b in id.bytes() {
            h = h.wrapping_mul(31).wrapping_add(b as u64);
        }
        h = h
            .wrapping_mul(0x100000001b3)
            .wrapping_add(map.get(id).copied().unwrap_or(0));
    }
    h
}

/// The one freshness comparison behind the chart, gallery and text caches: a stamp covers what the client knows while `stamp >= known` (the answer holds every row its stamp counts; a version above it may count rows the answer predates). With either side unknown only both unknown match: a client that knows no version can't vouch for an entry from an earlier visit, and a version the answer never stamped is unvouched for.
pub fn stamp_covers(stamp: Option<u64>, known: Option<u64>) -> bool {
    match (stamp, known) {
        (Some(stamp), Some(known)) => stamp >= known,
        (stamp, known) => stamp == known,
    }
}

/// `known` restricted to `runs`.
pub fn versions_of<'a>(
    known: &std::collections::HashMap<String, u64>,
    runs: impl IntoIterator<Item = &'a str>,
) -> std::collections::HashMap<String, u64> {
    runs.into_iter()
        .filter_map(|run| known.get(run).map(|version| (run.to_string(), *version)))
        .collect()
}

#[cfg(test)]
mod stamp_covers_tests {
    use super::*;

    #[test]
    fn a_stamp_covers_knowledge_at_or_below_it() {
        assert!(stamp_covers(Some(5), Some(5)));
        assert!(stamp_covers(Some(5), Some(3)));
        assert!(stamp_covers(Some(5), Some(0)));
    }

    #[test]
    fn knowledge_above_the_stamp_never_serves() {
        assert!(!stamp_covers(Some(5), Some(6)));
        assert!(!stamp_covers(Some(0), Some(1)));
    }

    #[test]
    fn unknown_sides_match_only_each_other() {
        assert!(stamp_covers(None, None));
        assert!(!stamp_covers(Some(5), None));
        assert!(!stamp_covers(None, Some(5)));
        assert!(!stamp_covers(None, Some(0)));
    }
}

/// Floor between push-driven refetches of one panel. Version bumps arrive
/// per ingest flush (~2s per live run) but a warm refresh still costs the
/// server real work (incremental read + smoothing/bucketing recompute), and
/// the pre-push dashboard refreshed at 5s — don't exceed that.
const MIN_REFRESH_MS: f64 = 5_000.0;

fn refresh_floor_wait_ms(now_ms: f64, last_ms: f64) -> Option<u64> {
    let since = now_ms - last_ms;
    (since < MIN_REFRESH_MS).then(|| (MIN_REFRESH_MS - since).max(50.0) as u64)
}

#[cfg(test)]
mod refresh_floor_tests {
    use super::*;

    #[test]
    fn refresh_floor_is_immediate_then_preserves_the_five_second_gap() {
        let now = 100.0;
        assert_eq!(refresh_floor_wait_ms(now, now - MIN_REFRESH_MS), None);
        assert_eq!(refresh_floor_wait_ms(now + 2_000.0, now), Some(3_000));
        assert_eq!(refresh_floor_wait_ms(now + MIN_REFRESH_MS, now), None);
    }
}

/// Clear a shared `loading` flag a dropped fetch left set: stuck true it strands the spinner and freezes the version bridge. Fetch bodies call it first; a render that mounts no leaf calls it because no leaf body will.
pub fn heal_loading(loading: Signal<bool>) {
    set_if_changed(loading, false);
}

/// Cancel-safe fetch keying: `version` reaches the returned signal only
/// while `allowed` holds and no fetch is in flight, catching up after — so
/// a pushed bump can't cancel a slow query, and an offscreen panel's
/// resource doesn't restart per event. Propagations are also floored to
/// MIN_REFRESH_MS apart; a bump landing inside the floor schedules ONE
/// trailing propagation for when the floor expires, because the bump it
/// batches into may never come — a finishing run's FINAL flush is often
/// exactly the one that lands inside the floor, and waiting for "the next
/// bump" would leave the chart missing its last points until reload.
/// Callers subscribe their resource to the RETURNED signal, flip `loading`
/// around the network call, and heal it at body start (a restart can drop
/// the old body with the flag true).
pub fn use_version_bridge(
    version: Memo<u64>,
    loading: Signal<bool>,
    allowed: Memo<bool>,
) -> Signal<u64> {
    let mut refresh = use_signal(|| *version.peek());
    let mut last_propagated_ms =
        use_signal(|| crate::state::trash::monotonic_now_ms() - MIN_REFRESH_MS);
    // Bumped by the trailing timer purely to re-run the effect; the effect re-reads the real state, so late/duplicate timers are no-ops.
    let mut trail_gen = use_signal(|| 0u64);
    let mut trail_pending = use_signal(|| false);
    use_effect(move || {
        let cur = *version.read();
        let busy = *loading.read();
        let allowed = *allowed.read();
        let _ = *trail_gen.read();
        if allowed && !busy && cur != *refresh.peek() {
            let now = crate::state::trash::monotonic_now_ms();
            let last = *last_propagated_ms.peek();
            if let Some(wait) = refresh_floor_wait_ms(now, last) {
                if !*trail_pending.peek() {
                    trail_pending.set(true);
                    spawn(async move {
                        gloo_timers::future::sleep(std::time::Duration::from_millis(wait)).await;
                        trail_pending.set(false);
                        *trail_gen.write() += 1;
                    });
                }
            } else {
                trail_pending.set(false);
                last_propagated_ms.set(now);
                refresh.set(cur);
            }
        }
    });
    refresh
}

/// Find a RunInfo by run_id (UUID).
pub fn find_run<'a>(runs: &'a [RunInfo], run_id: &str) -> Option<&'a RunInfo> {
    runs.iter().find(|r| r.run_id == run_id)
}

/// Whether a run may still log: running, or stuck (alive, though its main metrics stalled).
pub fn is_live(run: &RunInfo) -> bool {
    matches!(run.status(), RunStatus::Running | RunStatus::Stuck)
}

/// Rewrite a ChartSeries label from the server by replacing its owning run's run_id with the run's name.
pub fn rewrite_label_with_run_name(label: &str, run: &RunInfo) -> String {
    match label.strip_prefix(run.run_id.as_str()) {
        Some(rest) if rest.is_empty() || rest.starts_with('/') => format!("{}{rest}", run.run_name),
        _ => label.to_string(),
    }
}

#[cfg(test)]
mod display_precedence_tests {
    use super::*;

    fn named(run_name: &str) -> RunInfo {
        RunInfo {
            project_id: "p".to_string(),
            run_id: "r".to_string(),
            run_name: run_name.to_string(),
            ordinal: 1,
            created_at_ms: 0,
            status: 0,
            last_ingested_at_ms: None,
            terminated_at_ms: None,
        }
    }

    #[test]
    fn chart_labels_use_the_explicit_run_identity() {
        let mut short = named("Short");
        short.run_id = "team".to_string();
        let mut nested = named("Nested");
        nested.run_id = "team/run".to_string();
        let runs = vec![short, nested];
        let run = find_run(&runs, "team/run").unwrap();

        assert_eq!(
            rewrite_label_with_run_name("team/run/loss", run),
            "Nested/loss"
        );
        assert_eq!(rewrite_label_with_run_name("team/run", run), "Nested");
        assert_eq!(rewrite_label_with_run_name("team", run), "team");
    }

    #[test]
    fn fresher_display_sources_outrank_staler_ones_for_the_same_identity() {
        let active = named("from-list");
        let explicit = named("from-explicit");
        let direct = named("from-direct");
        let cached = named("from-cache");

        let names = |runs: Vec<RunInfo>| {
            runs.into_iter()
                .map(|run| run.run_name)
                .collect::<Vec<String>>()
        };

        assert_eq!(
            names(merge_display_sources(
                std::slice::from_ref(&active),
                [&explicit],
                Some(&direct),
                std::slice::from_ref(&cached),
            )),
            vec!["from-list"]
        );
        assert_eq!(
            names(merge_display_sources(
                &[],
                [&explicit],
                Some(&direct),
                std::slice::from_ref(&cached),
            )),
            vec!["from-explicit"]
        );
        // The regression this ordering fixes: a run remembered into the FIFO
        // as it left the active list must not shadow the fresh point lookup
        // backing its own direct-run page.
        assert_eq!(
            names(merge_display_sources(
                &[],
                [],
                Some(&direct),
                std::slice::from_ref(&cached),
            )),
            vec!["from-direct"]
        );
        assert_eq!(
            names(merge_display_sources(&[], [], None, &[cached])),
            vec!["from-cache"]
        );
    }

    #[test]
    fn distinct_identities_from_every_source_all_survive_the_merge() {
        let mut active = named("active");
        active.run_id = "a".to_string();
        let mut explicit = named("explicit");
        explicit.run_id = "e".to_string();
        let mut direct = named("direct");
        direct.run_id = "d".to_string();
        let mut cached = named("cached");
        cached.run_id = "c".to_string();

        let merged = merge_display_sources(&[active], [&explicit], Some(&direct), &[cached]);
        assert_eq!(
            merged
                .iter()
                .map(|run| run.run_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "e", "d", "c"]
        );
    }

    fn loaded(run: RunInfo, state: RunLifecycleState) -> DirectRunLoad {
        let record = RunRecord {
            run: Some(run),
            state: state as i32,
            ..Default::default()
        };
        DirectRunLoad::Loaded(DirectRunView::new(record, 0))
    }

    fn with_status(run_name: &str, status: RunStatus) -> RunInfo {
        RunInfo {
            status: status as i32,
            ..named(run_name)
        }
    }

    fn page(direct: &DirectRunLoad, list_row: Option<RunInfo>) -> (String, Option<RunStatus>) {
        resolve_page_run(direct, || list_row, "r")
    }

    #[test]
    fn a_loaded_get_run_record_outranks_the_list_row() {
        let direct = loaded(
            with_status("point", RunStatus::Finished),
            RunLifecycleState::Active,
        );
        assert_eq!(
            page(&direct, Some(with_status("listed", RunStatus::Running))),
            ("point".to_string(), Some(RunStatus::Finished))
        );
    }

    #[test]
    fn a_run_outside_the_active_lifecycle_shows_no_status() {
        for state in [
            RunLifecycleState::Trashed,
            RunLifecycleState::Expired,
            RunLifecycleState::Purging,
            RunLifecycleState::Unknown,
        ] {
            let direct = loaded(with_status("trashed", RunStatus::Running), state);
            assert_eq!(
                page(&direct, None),
                ("trashed".to_string(), None),
                "{state:?}"
            );
        }
    }

    #[test]
    fn the_list_row_stands_in_until_get_run_answers() {
        for direct in [DirectRunLoad::Idle, DirectRunLoad::Loading] {
            assert_eq!(
                page(&direct, Some(with_status("listed", RunStatus::Stuck))),
                ("listed".to_string(), Some(RunStatus::Stuck)),
                "{direct:?}"
            );
        }
        assert_eq!(page(&DirectRunLoad::Loading, None), ("r".to_string(), None));
    }

    #[test]
    fn a_settled_miss_leaves_the_id() {
        for direct in [
            DirectRunLoad::NotFound,
            DirectRunLoad::Error("x".to_string()),
        ] {
            assert_eq!(
                page(&direct, Some(named("listed"))),
                ("r".to_string(), None),
                "{direct:?}"
            );
        }
    }
}
