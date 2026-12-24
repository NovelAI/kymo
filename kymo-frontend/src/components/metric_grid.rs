use dioxus::prelude::*;
use dioxus::web::WebEventExt;

use crate::components::section::Section;
use crate::components::section_drag::SectionDrag;
use crate::components::uplot_chart::use_clear_grid_hover;
use crate::state::DashboardState;

#[component]
pub fn MetricGrid() -> Element {
    let mut state = use_context::<DashboardState>();
    let drag = SectionDrag::provide();
    let mut list = use_signal(|| None::<web_sys::Element>);
    let layout = state.layout_config.read();
    let needle = state.panel_needle();
    let visible: Vec<_> = layout
        .iter()
        .flat_map(|config| &config.sections)
        .filter(|section| section.matches_filter(&needle))
        .collect();
    // A section that comes, goes or moves (a rename re-sorts them) moves the charts after it.
    let shown_sections: Vec<String> = visible.iter().map(|section| section.name.clone()).collect();
    use_clear_grid_hover(shown_sections);
    use_effect(move || state.grid_mounted.set(true));
    use_drop(move || state.grid_mounted.set(false));

    match layout.as_ref() {
        None => rsx! {
            div { class: "empty-state", "Loading metrics..." }
        },
        Some(config) => rsx! {
            div {
                class: "metric-sections",
                onmounted: move |event: MountedEvent| list.set(event.data().try_as_web_event()),
                ondragenter: move |event: DragEvent| drag.over(&event, list.peek().as_ref()),
                ondragover: move |event: DragEvent| drag.over(&event, list.peek().as_ref()),
                ondragleave: move |event: DragEvent| drag.leave(&event, list.peek().as_ref()),
                ondrop: move |event: DragEvent| drag.drop(state, &event),
                if config.sections.is_empty() {
                    // Discovery is scoped to the shown runs, so with none shown on the project page an empty layout means "show a run", not "this project has no charts"; a run page always has its run. Read here, so a grid with sections doesn't rerender at every selection change.
                    if state.current_run.read().is_none() && state.selected_runs.read().is_empty() {
                        div { class: "empty-state", "Show a run in the sidebar to see its charts." }
                    } else {
                        div { class: "empty-state", "No sections. Add one to get started." }
                    }
                } else if visible.is_empty() {
                    div { class: "empty-state", "No panels match the filter." }
                }
                for section in visible {
                    Section {
                        key: "{section.name}",
                        config: section.clone(),
                        filter: needle.clone(),
                    }
                }
            }
        },
    }
}
