use dioxus::prelude::dioxus_router::routable::ToRouteSegments;
use dioxus::prelude::*;
use wasm_bindgen::JsCast;

use crate::components::dashboard_layout::DashboardLayout;
use crate::pages::project_page::ProjectPage;
use crate::pages::projects_page::ProjectsPage;
use crate::pages::run_page::RunPage;
use crate::pages::settings_error::SettingsErrorPage;
use crate::pages::trash_page::TrashPage;

/// The dashboard's sole query parameter. Dioxus decodes a query before it
/// splits named arguments, so a full-query field is required for valid chart
/// ids containing `&` or a literal percent escape.
#[derive(Clone, Debug, PartialEq)]
pub struct ChartQuery(Option<String>);

impl From<Option<String>> for ChartQuery {
    fn from(value: Option<String>) -> Self {
        Self(value)
    }
}

impl From<&str> for ChartQuery {
    fn from(query: &str) -> Self {
        Self(query.strip_prefix("chart=").map(ToOwned::to_owned))
    }
}

impl std::fmt::Display for ChartQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use dioxus::prelude::dioxus_router::exports::percent_encoding::{
            utf8_percent_encode, AsciiSet, CONTROLS,
        };

        const CHART_VALUE: &AsciiSet = &CONTROLS.add(b'%').add(b'&').add(b'=');
        if let Some(value) = &self.0 {
            write!(f, "chart={}", utf8_percent_encode(value, CHART_VALUE))?;
        }
        Ok(())
    }
}

/// A project or run id as one URL path segment. The router derive calls `to_string`, then applies path escaping that leaves `/`, `\` and `%` alone. Its parser splits on `/` and percent-decodes each segment once, and browsers treat path `\` as `/`. Escaping `%` here preserves literal percent sequences; escaping `/` and `\` preserves segment boundaries and prevents a leading separator from naming another host. `FromStr` takes the derive's decoded text. Components use the raw `.0`: with `to_string` private and no `Display`, the escaped form cannot reach a `String` prop or rsx text.
///
/// Empty, `.` and `..` ids cannot round-trip as path segments; run creation refuses them. Hosted nginx decodes a path before serving it, so it answers 400 to a reload whose id climbs above the root (project `../x`).
#[derive(Clone, Debug, PartialEq)]
pub struct PathId(pub String);

impl PathId {
    /// Borrowed when there is nothing to escape, as for nearly every id: the sidebar formats one link per run.
    fn to_string(&self) -> std::borrow::Cow<'_, str> {
        if self.0.contains(['%', '/', '\\']) {
            self.0
                .replace('%', "%25")
                .replace('/', "%2F")
                .replace('\\', "%5C")
                .into()
        } else {
            self.0.as_str().into()
        }
    }
}

impl std::str::FromStr for PathId {
    type Err = std::convert::Infallible;

    fn from_str(segment: &str) -> Result<Self, Self::Err> {
        Ok(Self(segment.to_owned()))
    }
}

/// The segments of an address no other route takes. The router rewrites an address on load when its route formats differently, so these are escaped like `PathId`s: `..%2Fr1` written as `../r1` would open a run. The parser drops one trailing `/`, as on every route.
#[derive(Clone, Debug, PartialEq)]
pub struct UnknownPath(Vec<PathId>);

/// The router reads a catch-all into any `FromIterator<String>`.
impl FromIterator<String> for UnknownPath {
    fn from_iter<I: IntoIterator<Item = String>>(segments: I) -> Self {
        Self(segments.into_iter().map(PathId).collect())
    }
}

impl ToRouteSegments for UnknownPath {
    fn display_route_segments(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let segments: Vec<_> = self.0.iter().map(PathId::to_string).collect();
        segments.display_route_segments(f)
    }
}

#[derive(Routable, Clone, PartialEq, Debug)]
pub enum Route {
    #[route("/")]
    ProjectsPage {},

    // `trash` is reserved at project admission, so this global route can stay
    // short without ambiguity.
    #[route("/trash")]
    TrashPage {},

    // Sits outside DashboardLayout so it can render even when DashboardLayout
    // would itself fail (corrupt saved layout for that project).
    #[route("/trash/settings-error/:project_id")]
    SettingsErrorPage { project_id: PathId },

    #[nest("/:project_id")]
    #[layout(DashboardLayout)]
    #[route("/?:..chart")]
    ProjectPage {
        project_id: PathId,
        chart: ChartQuery,
    },
    #[route("/:run_id?:..chart")]
    RunPage {
        project_id: PathId,
        run_id: PathId,
        chart: ChartQuery,
    },
    #[end_layout]
    #[end_nest]
    #[route("/:..segments")]
    NotFound { segments: UnknownPath },
}

impl Route {
    /// The focused-chart `?chart=` param of the current page, if any.
    pub fn chart_param(&self) -> Option<String> {
        match self {
            Route::ProjectPage { chart, .. } | Route::RunPage { chart, .. } => chart.0.clone(),
            _ => None,
        }
    }

    /// The same page with the `?chart=` param set or cleared; identity on routes that have no chart param.
    pub fn with_chart(&self, chart: Option<String>) -> Route {
        let mut route = self.clone();
        if let Route::ProjectPage { chart: query, .. } | Route::RunPage { chart: query, .. } =
            &mut route
        {
            *query = chart.into();
        }
        route
    }
}

/// The `[scroll x, scroll y]` array Dioxus keeps as the current history entry's `history.state`; `None` on an entry the browser made itself (an edited `#fragment`). A third element marks an entry that `focus_chart` pushed, and stays with that entry however the user comes back to it. Dioxus reads only the first two, and writes a fresh pair, which drops the mark, on a load, on `replace`, and when another page is pushed from the entry.
fn entry_state() -> Option<(web_sys::History, js_sys::Array)> {
    let history = web_sys::window()?.history().ok()?;
    let state = history.state().ok()?.dyn_into().ok()?;
    Some((history, state))
}

/// Marks the current entry as one `focus_chart` pushed. WebKit allows 100 history writes in 10 s; each ←/→ on a marked entry costs two, the rewrite and this one.
fn mark_entry() {
    if let Some((history, state)) = entry_state() {
        state.set(2, true.into());
        let _ = history.replace_state(&state, "");
    }
}

/// Whether the current entry is marked. Clears only the page's copy of the mark, so a second dismissal before the pop's `popstate` cannot pop another page; the stored one stays for Forward.
fn take_mark() -> bool {
    let Some((_, state)) = entry_state() else {
        return false;
    };
    let marked = state.get(2).is_truthy();
    state.set(2, false.into());
    marked
}

/// Focus or unfocus a chart by rewriting the current URL's `?chart=` param — the maximize overlay's source of truth (synced by ProjectDashboard) and a shareable link to the focused chart.
/// Focusing pushes and ←/→ rewrites that entry in place, so one Back dismisses the overlay. Dismissing pops the same entry (see `take_mark`), landing on the page the chart was opened from with no duplicate left for Back; a direct chart link, or a chart carried to another page, is rewritten in place instead.
pub fn focus_chart(chart: Option<String>) {
    let current: Route = router().current();
    let target = current.with_chart(chart);
    if target == current {
        return;
    }
    if current.chart_param().is_none() {
        navigator().push(target);
        mark_entry();
        return;
    }
    let pushed = take_mark();
    if pushed && target.chart_param().is_none() {
        navigator().go_back();
    } else {
        navigator().replace(target);
        if pushed {
            mark_entry();
        }
    }
}

#[component]
fn NotFound(segments: UnknownPath) -> Element {
    rsx! {
        document::Title { "Page not found — kymo" }
        main { class: "not-found",
            div { class: "not-found-inner",
                h1 { "404" }
                p { "Page not found" }
                Link { to: Route::ProjectsPage {}, "Back to projects" }
            }
        }
    }
}

#[cfg(test)]
mod route_tests {
    use std::str::FromStr;

    use super::{PathId, Route};

    #[test]
    fn trash_route_reserves_the_trash_project_id() {
        assert_eq!(Route::from_str("/trash").unwrap(), Route::TrashPage {});
        assert_eq!(
            Route::from_str("/a-project").unwrap(),
            Route::ProjectPage {
                project_id: PathId("a-project".to_string()),
                chart: None.into(),
            }
        );
    }

    #[test]
    fn settings_error_project_keeps_its_run_routes() {
        assert_eq!(
            Route::from_str("/settings-error/a-run").unwrap(),
            Route::RunPage {
                project_id: PathId("settings-error".to_string()),
                run_id: PathId("a-run".to_string()),
                chart: None.into(),
            }
        );
        assert_eq!(
            Route::from_str("/trash/settings-error/a-project").unwrap(),
            Route::SettingsErrorPage {
                project_id: PathId("a-project".to_string()),
            }
        );
    }

    // Fails if the patched router macro (see Cargo.toml) stops applying.
    #[test]
    fn unfocused_routes_have_no_bare_query_mark() {
        let project = Route::ProjectPage {
            project_id: PathId("p".to_string()),
            chart: None.into(),
        };
        let run = Route::RunPage {
            project_id: PathId("p".to_string()),
            run_id: PathId("r".to_string()),
            chart: None.into(),
        };
        for (route, url) in [(project, "/p/"), (run, "/p/r")] {
            assert_eq!(route.to_string(), url);
            assert_eq!(Route::from_str(url).unwrap(), route);
            // Older links end in a bare `?` and must open the same page.
            assert_eq!(Route::from_str(&format!("{url}?")).unwrap(), route);
        }
    }

    #[test]
    fn ids_format_as_one_path_segment_and_read_back() {
        // Ids that need escaping format as one segment and read back. The rest format as a `String` segment does, so a link the dashboard wrote for one loads without being rewritten.
        for (id, segment) in [
            ("team/alpha", "team%2Falpha"),
            ("/lead", "%2Flead"),
            (r"a\b", "a%5Cb"),
            (r"\lead", "%5Clead"),
            ("trial%20a", "trial%2520a"),
            ("a%2Fb/c%", "a%252Fb%2Fc%25"),
            ("%2e", "%252e"),
            ("a?b", "a%3Fb"),
            ("a#b", "a%23b"),
            ("centrifuge jit", "centrifuge%20jit"),
            ("caf\u{e9} x", "caf%C3%A9%20x"),
            ("a b+c&d=e", "a%20b+c&d=e"),
            ("wandb_run-1.2~x", "wandb_run-1.2~x"),
        ] {
            let id = PathId(id.to_owned());
            let route = Route::RunPage {
                project_id: id.clone(),
                run_id: id,
                chart: None.into(),
            };
            let url = format!("/{segment}/{segment}");
            assert_eq!(route.to_string(), url);
            assert_eq!(Route::from_str(&url).unwrap(), route, "{url}");
        }
        // Other spellings of the same ids read alike: `kymo.run_url()` escapes more characters, and a typed link may use lowercase hex.
        assert_eq!(
            Route::from_str("/a%20b%2Bc%26d%3De/r%2f1").unwrap(),
            Route::RunPage {
                project_id: PathId("a b+c&d=e".to_owned()),
                run_id: PathId("r/1".to_owned()),
                chart: None.into(),
            }
        );
    }

    #[test]
    fn an_unknown_address_is_written_back_as_it_was() {
        for url in [
            "/plain%20proj/x/..%2Fr1",
            "/p/r/a%5Cb",
            "/p/r/trial%2520a",
            "/p/r/caf%C3%A9",
        ] {
            let route = Route::from_str(url).unwrap();
            assert!(matches!(route, Route::NotFound { .. }), "{url}: {route:?}");
            assert_eq!(route.to_string(), url);
        }
    }

    #[test]
    fn with_chart_sets_and_clears_the_chart_of_a_dashboard_page() {
        for path in ["/p/", "/p/r"] {
            let page = Route::from_str(path).unwrap();
            let focused = page.with_chart(Some("loss".to_owned()));
            assert_eq!(focused.to_string(), format!("{path}?chart=loss"));
            assert_eq!(focused.with_chart(None), page);
        }
        let trash = Route::TrashPage {};
        assert_eq!(trash.with_chart(Some("loss".to_owned())), trash);
    }

    #[test]
    fn focused_chart_query_roundtrips_every_valid_identifier_shape() {
        for value in [
            "loss&aux",
            "rate%26raw",
            "a=b",
            "café",
            "space #?+tab\t",
            "",
        ] {
            for route in [
                Route::ProjectPage {
                    project_id: PathId("project".to_string()),
                    chart: Some(value.to_string()).into(),
                },
                Route::RunPage {
                    project_id: PathId("project".to_string()),
                    run_id: PathId("run".to_string()),
                    chart: Some(value.to_string()).into(),
                },
            ] {
                let encoded = route.to_string();
                let decoded = Route::from_str(&encoded).unwrap();
                assert_eq!(decoded.chart_param().as_deref(), Some(value), "{encoded}");
            }
        }

        assert_eq!(
            Route::from_str("/project?chart=loss%26aux")
                .unwrap()
                .chart_param()
                .as_deref(),
            Some("loss&aux")
        );
        assert!(Route::ProjectPage {
            project_id: PathId("project".to_string()),
            chart: Some("loss&aux".to_string()).into(),
        }
        .to_string()
        .contains("loss%26aux"));
        assert!(Route::RunPage {
            project_id: PathId("project".to_string()),
            run_id: PathId("run".to_string()),
            chart: Some("rate%26raw".to_string()).into(),
        }
        .to_string()
        .contains("rate%2526raw"));
    }
}
